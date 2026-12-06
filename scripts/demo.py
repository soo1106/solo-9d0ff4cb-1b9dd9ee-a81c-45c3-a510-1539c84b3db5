#!/usr/bin/env python3
"""端到端演示脚本（仅用标准库）。

演示顺序：
1. 健康检查 + 初始状态（过滤器 not_ready）；
2. 不建过滤器直接查询 → 全量扫描兜底，协调端精确匹配；
3. 触发两个分片的同版布隆过滤器“延迟构建”，构建期间并发查询 → 仍走全量；
4. 构建完成后再查 → bloom 先筛再回传，命中结果与全量一致；
5. 途中换版（v1 → v2）：旧查询按固定版本查完，新查询锁定 v2；
6. 模拟 v2 过滤器构建失败 → 自动降级全量，数据不漏。

用法：
  python scripts/demo.py                         # 默认对接本地 compose 端口
  COORDINATOR_URL=http://localhost:8020 ...     # 可用环境变量覆盖
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request

REGISTRY_URL = os.environ.get("REGISTRY_URL", "http://localhost:8000")
COORDINATOR_URL = os.environ.get("COORDINATOR_URL", "http://localhost:8020")
SHARDS = [
    ("dc-1", os.environ.get("SHARD1_URL", "http://localhost:8010")),
    ("dc-2", os.environ.get("SHARD2_URL", "http://localhost:8012")),
]


def call(method: str, url: str, body=None, expect=(200, 201, 202)):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            payload = json.loads(resp.read().decode())
            code = resp.status
    except urllib.error.HTTPError as e:
        payload = json.loads(e.read().decode())
        code = e.code
    tag = "OK " if code in expect else "ERR"
    print(f"[{tag}] {method} {url} -> {code}")
    return code, payload


def banner(title: str):
    print("\n" + "=" * 72)
    print(f"  {title}")
    print("=" * 72)


def show_query(data: dict):
    print(
        f"  query_id={data['query_id']} 版本={data['version']} 状态={data['status']}\n"
        f"  命中行数={len(data['matched_rows'])} 分片回传总行数={data['total_rows_returned']} "
        f"扫描总行数={data['total_rows_scanned']}"
    )
    for s in data["shards"]:
        print(
            f"    - {s['shard_id']}: mode={s['mode']} bloom={s['bloom_state']} "
            f"scanned={s['rows_scanned']} returned={s['rows_returned']}"
            + (f" error={s['error']}" if s.get("error") else "")
        )
    for note in data["notes"]:
        print(f"    note: {note}")
    for row in data["matched_rows"][:3]:
        print(f"    命中示例: {row['shard_id']} {row['client_ip']} {row['image_digest'][:26]}…")
    if len(data["matched_rows"]) > 3:
        print(f"    … 其余 {len(data['matched_rows']) - 3} 行略")


def main() -> int:
    banner("步骤 1/6 健康检查与初始状态")
    code, health = call("GET", f"{COORDINATOR_URL}/health")
    if code != 200:
        print("协调端不可达，请先 docker compose up -d --build")
        return 1
    print(json.dumps(health, ensure_ascii=False, indent=2))
    _, current = call("GET", f"{REGISTRY_URL}/current-version")
    version = current["current_version"]
    _, manifest = call("GET", f"{REGISTRY_URL}/manifests/{version}")
    print(f"  当前清单版本: {version}，摘要数: {manifest['digest_count']}")
    for sid, url in SHARDS:
        call("GET", f"{url}/bloom/filters/{version}", expect=(200,))

    banner("步骤 2/6 过滤器未就绪：协调端查询自动走全量扫描")
    _, full_query = call("POST", f"{COORDINATOR_URL}/queries", {})
    show_query(full_query)
    full_hits = {(r["shard_id"], r["timestamp"], r["image_digest"]) for r in full_query["matched_rows"]}

    banner("步骤 3/6 触发延迟构建，构建期间并发查询（应仍为 full）")
    for sid, url in SHARDS:
        code, state = call(
            "POST",
            f"{url}/bloom/filters",
            {"version": version, "image_digests": manifest["image_digests"]},
        )
        print(f"  {sid} 构建已触发: {state['state']}（延迟由 BLOOM_BUILD_DELAY 控制）")

    race_result = {}

    def _race():
        race_result.update(call("POST", f"{COORDINATOR_URL}/queries", {})[1])

    t = threading.Thread(target=_race)
    t.start()
    time.sleep(1)
    for sid, url in SHARDS:
        _, state = call("GET", f"{url}/bloom/filters/{version}")
        print(f"  构建中 {sid}: {state['state']}")
    t.join()
    show_query(race_result)

    banner("步骤 4/6 等待过滤器就绪后查询：bloom 先筛再回传")
    for _ in range(100):
        states = [call("GET", f"{url}/bloom/filters/{version}")[1]["state"] for _, url in SHARDS]
        if all(s == "ready" for s in states):
            break
        time.sleep(1)
    for sid, url in SHARDS:
        _, state = call("GET", f"{url}/bloom/filters/{version}")
        print(f"  {sid}: {state['state']} bits={state['num_bits']} hashes={state['num_hashes']}")
    _, bloom_query = call("POST", f"{COORDINATOR_URL}/queries", {})
    show_query(bloom_query)
    bloom_hits = {(r["shard_id"], r["timestamp"], r["image_digest"]) for r in bloom_query["matched_rows"]}
    assert bloom_hits == full_hits, "布隆模式与全量模式命中结果不一致！"
    print("  断言通过：bloom 模式与全量模式精确命中完全一致")

    banner("步骤 5/6 途中换版：v1 查询固定原版，新查询锁定 v2")
    call("POST", f"{REGISTRY_URL}/manifests/v2/activate", {}, expect=(200,))
    _, new_current = call("GET", f"{REGISTRY_URL}/current-version")
    print(f"  注册表当前版本已切换为: {new_current['current_version']}")
    _, pinned = call("POST", f"{COORDINATOR_URL}/queries", {"version": "v1"})
    print(f"  显式 v1 查询仍按 v1 执行: {pinned['version']}，摘要数 {pinned['digest_count']}")
    _, v2query = call("POST", f"{COORDINATOR_URL}/queries", {})
    print(f"  不带版本的新查询锁定当前版: {v2query['version']}")
    show_query(v2query)

    banner("步骤 6/6 模拟 v2 过滤器构建失败：自动降级全量，不漏数据")
    _, v2manifest = call("GET", f"{REGISTRY_URL}/manifests/v2")
    sid, url = SHARDS[0]
    call(
        "POST",
        f"{url}/bloom/filters",
        {
            "version": "v2",
            "image_digests": v2manifest["image_digests"],
            "simulate_failure": True,
        },
    )
    for _ in range(30):
        _, state = call("GET", f"{url}/bloom/filters/v2")
        if state["state"] == "failed":
            print(f"  {sid} 过滤器状态: failed（{state['error']}）")
            break
        time.sleep(1)
    _, failed_query = call("POST", f"{COORDINATOR_URL}/queries", {"version": "v2"})
    show_query(failed_query)
    assert all(r["image_digest"] in set(v2manifest["image_digests"]) for r in failed_query["matched_rows"])
    print("  断言通过：失败降级后所有命中仍精确属于 v2 清单")

    banner("演示完成")
    print(f"  协调端任务可回查: GET {COORDINATOR_URL}/queries/{bloom_query['query_id']}")
    print(f"  OpenAPI 文档: {COORDINATOR_URL}/docs")
    return 0


if __name__ == "__main__":
    sys.exit(main())

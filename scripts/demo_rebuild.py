#!/usr/bin/env python3
"""补建布隆过滤器 + 分片重启前后的查询演示（仅用标准库，走原 HTTP API）。

场景：
1. 参考结果：直接让分片全量查询（use_bloom=false），本地按清单精确匹配；
2. 错配补建：用 v1 版本号提交 v2 的摘要集合，过滤器就绪后查询 —— 分片必须
   识别“集合与本次清单不一致”改走全量，命中与参考完全一致（不漏客户端）；
3. 正确补交：仍用 v1 版本号提交正确的 v1 摘要集合 —— 必须受理（202），
   不能 409；就绪后查询走 bloom，命中与参考一致；
4. 重启前后：重启 dc-1 分片，已保存且可核实的正确过滤器恢复 ready，
   查询仍走 bloom，命中与参考一致；
5. 同版错配构建仍在运行时补交正确清单：正确构建先完成，错配构建晚完成
   也不能覆盖正确过滤器。

用法（Docker Compose）：
  docker compose up -d --build
  python3 scripts/demo_rebuild.py

用法（无 Docker、本地进程，见 scripts/run_local.sh）：
  BLOOM_BUILD_DELAY=0 ./scripts/run_local.sh start
  SHARD2_URL=http://localhost:8011 \
    RESTART_CMD_DC1="$PWD/scripts/run_local.sh restart dc-1" \
    python3 scripts/demo_rebuild.py
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

REGISTRY_URL = os.environ.get("REGISTRY_URL", "http://localhost:8000")
COORDINATOR_URL = os.environ.get("COORDINATOR_URL", "http://localhost:8020")
SHARDS = [
    ("dc-1", os.environ.get("SHARD1_URL", "http://localhost:8010")),
    ("dc-2", os.environ.get("SHARD2_URL", "http://localhost:8012")),
]
RESTART_CMD_DC1 = os.environ.get("RESTART_CMD_DC1", "docker compose restart shard-dc1")
VERSION = os.environ.get("DEMO_VERSION", "v1")


def call(method: str, url: str, body=None, expect=(200, 201, 202)):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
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


def wait_filter(shard_url: str, version: str, state: str, timeout: float = 60) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        _, last = call("GET", f"{shard_url}/bloom/filters/{version}", expect=(200,))
        if last["state"] == state:
            return last
        time.sleep(0.5)
    raise AssertionError(f"{shard_url} {version} 未进入 {state}: {last}")


def wait_health(url: str, timeout: float = 90) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"{url}/health", timeout=3) as resp:
                if resp.status == 200:
                    print(f"[OK ] GET {url}/health -> 200")
                    return
        except urllib.error.URLError:
            pass
        time.sleep(1)
    raise AssertionError(f"{url} 健康检查超时")


def query(version: str) -> dict:
    _, data = call("POST", f"{COORDINATOR_URL}/queries", {"version": version})
    return data


def hits_of(data: dict) -> set:
    return {(r["shard_id"], r["timestamp"], r["image_digest"]) for r in data["matched_rows"]}


def reference_hits(manifest: dict) -> set:
    """直接向分片发起“关闭 bloom 的全量查询”，本地按清单精确匹配。"""
    digests = set(manifest["image_digests"])
    ref = set()
    for shard_id, url in SHARDS:
        _, data = call(
            "POST",
            f"{url}/query",
            {"version": manifest["version"], "image_digests": manifest["image_digests"], "use_bloom": False},
        )
        for row in data["rows"]:
            if row["image_digest"] in digests:
                ref.add((shard_id, row["timestamp"], row["image_digest"]))
        print(
            f"  参考 {shard_id}: mode={data['mode']} scanned={data['rows_scanned']} "
            f"returned={data['rows_returned']}"
        )
    return ref


def reference_fingerprint(manifest: dict) -> str | None:
    """按与分片相同的规范方式计算清单的摘要集合指纹（去重排序后按 JSON 序列化再 sha256）。"""
    import hashlib

    canonical = json.dumps(sorted(set(manifest["image_digests"])), separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def show(data: dict) -> None:
    by_id = {s["shard_id"]: s for s in data["shards"]}
    for sid, _ in SHARDS:
        s = by_id[sid]
        print(
            f"  {sid}: mode={s['mode']} bloom={s['bloom_state']} verified={s['bloom_verified']} "
            f"returned={s['rows_returned']}"
            + (f" error={s['error']}" if s.get("error") else "")
        )
    print(f"  命中行数={len(data['matched_rows'])} 回传总行数={data['total_rows_returned']}")


def main() -> int:
    banner("准备：健康检查、注册表清单、参考命中集合")
    wait_health(COORDINATOR_URL)
    _, manifest = call("GET", f"{REGISTRY_URL}/manifests/{VERSION}")
    other_version = "v2" if VERSION == "v1" else "v1"
    _, other = call("GET", f"{REGISTRY_URL}/manifests/{other_version}")
    reference = reference_hits(manifest)
    print(f"  版本 {VERSION} 摘要数={manifest['digest_count']}，参考命中={len(reference)}")
    print(f"  错配试验用版本 {other_version} 的摘要集合（{other['digest_count']} 个）")

    _, dc1_url = SHARDS[0]

    banner("步骤 1/5 错配补建：v1 版本号 + v2 摘要集合 → 查询不得漏客户端")
    r = call(
        "POST",
        f"{dc1_url}/bloom/filters",
        {"version": VERSION, "image_digests": other["image_digests"], "build_delay": 0},
    )
    if r[0] == 409:
        # 已有一份与本次错配集合相同的 ready 过滤器（重复演示同一场景）：
        # 直接复用它做查询演示即可。
        print("  dc-1 已有该错配集合的 ready 过滤器，复用")
    state = wait_filter(dc1_url, VERSION, "ready")
    print(
        f"  错配过滤器 ready: verified={state['verified']} "
        f"fingerprint={state['digest_fingerprint'][:16]}…"
    )
    data = query(VERSION)
    show(data)
    assert {s["shard_id"]: s for s in data["shards"]}["dc-1"]["mode"] == "full", "错配过滤器不得用于筛选"
    assert hits_of(data) == reference, "错配过滤器导致漏行"
    print("  断言通过：dc-1 识别集合不一致走全量，命中与参考完全一致")

    banner("步骤 2/5 补交正确清单：应受理（202），不得 409")
    r = call(
        "POST",
        f"{dc1_url}/bloom/filters",
        {"version": VERSION, "image_digests": manifest["image_digests"], "build_delay": 0},
    )
    # 关键断言：当前槽位是另一份集合的 ready 过滤器，补交正确清单必须受理，不能 409
    assert r[0] == 202, f"正确清单补建被拒绝: {r[0]} {r[1]}"
    state = wait_filter(dc1_url, VERSION, "ready")
    # 确认 ready 的是正确集合（指纹与 v1 清单一致）
    expected = reference_fingerprint(manifest)
    if expected:
        assert state["digest_fingerprint"] == expected, "补建后指纹仍不是正确清单"
    print(
        f"  正确过滤器 ready: verified={state['verified']} "
        f"fingerprint={state['digest_fingerprint'][:16]}…"
    )
    data = query(VERSION)
    show(data)
    assert {s["shard_id"]: s for s in data["shards"]}["dc-1"]["mode"] == "bloom"
    assert hits_of(data) == reference, "bloom 模式与参考不一致"
    print("  断言通过：正确补建后走 bloom，命中与参考完全一致")

    banner("步骤 3/5 重启 dc-1：已保存且可核实的正确过滤器应恢复 ready")
    print(f"  重启命令: {RESTART_CMD_DC1}")
    subprocess.run(RESTART_CMD_DC1, shell=True, check=True)
    wait_health(dc1_url)
    state = wait_filter(dc1_url, VERSION, "ready")
    assert state["verified"] is True, "重启后正确过滤器未被核实为 ready"
    print(
        f"  重启后过滤器: state={state['state']} verified={state['verified']} "
        f"fingerprint={state['digest_fingerprint'][:16]}…"
    )
    data = query(VERSION)
    show(data)
    assert {s["shard_id"]: s for s in data["shards"]}["dc-1"]["mode"] == "bloom"
    assert hits_of(data) == reference, "重启后查询结果与参考不一致"
    print("  断言通过：重启前后查询命中完全一致")

    banner("步骤 4/5 同版错配构建仍在运行时补交正确清单")
    # 先在 dc-2 上制造一个慢的错配构建（v1 版本号 + v2 集合），随后立即补交正确集合。
    _, dc2_url = SHARDS[1]
    r = call(
        "POST",
        f"{dc2_url}/bloom/filters",
        {"version": VERSION, "image_digests": other["image_digests"], "build_delay": 30},
    )
    slow_accepted = r[0] == 202
    if slow_accepted:
        print(f"  慢错配构建已受理: {r[1]['state']}")
    else:
        # 重复运行且 dc-2 已有同一错配集合的 ready 过滤器：无法演示并发构建
        print(f"  错配集合已存在（{r[0]}），本轮跳过“构建中补建”的并发演示")
    r = call(
        "POST",
        f"{dc2_url}/bloom/filters",
        {"version": VERSION, "image_digests": manifest["image_digests"], "build_delay": 0},
    )
    # 正确清单补建必须被受理（202）；若已有同一正确集合的 ready 过滤器则为 409（幂等）
    assert r[0] in (202, 409), f"正确清单补建被拒绝: {r[0]} {r[1]}"
    if r[0] == 409:
        print("  已有同一正确集合的 ready 过滤器，跳过并发构建等待")
    state = wait_filter(dc2_url, VERSION, "ready", timeout=20)
    print(
        f"  正确构建先完成: verified={state['verified']} "
        f"fingerprint={state['digest_fingerprint'][:16]}…"
    )
    # 等慢错配构建完成，确认它没有覆盖正确过滤器
    if slow_accepted:
        time.sleep(32)
    _, state = call("GET", f"{dc2_url}/bloom/filters/{VERSION}", expect=(200,))
    assert state["verified"] is True
    print(
        f"  晚完成的错配构建后仍为: verified={state['verified']} "
        f"fingerprint={state['digest_fingerprint'][:16]}…（未被覆盖）"
    )
    data = query(VERSION)
    show(data)
    assert {s["shard_id"]: s for s in data["shards"]}["dc-2"]["mode"] == "bloom"
    assert hits_of(data) == reference, "错配晚完成后查询结果与参考不一致"
    print("  断言通过：晚完成的错配构建未覆盖正确过滤器")

    banner("步骤 5/5 完成")
    print(f"  协调端任务回查: GET {COORDINATOR_URL}/queries")
    print(f"  OpenAPI 文档: {COORDINATOR_URL}/docs")
    return 0


if __name__ == "__main__":
    sys.exit(main())

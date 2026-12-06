"""端到端集成测试：版本固定、布隆先筛、全量兜底、精确匹配、换版、构建失败。"""
import asyncio
import importlib.util
import json
import os
import sys
import time
from pathlib import Path

import httpx
from fastapi import BackgroundTasks

from app.bloom import BloomFilter
from app.schemas import BloomBuildRequest
from tests.conftest import areq, req, run

REGISTRY = "http://registry:8000"
DC1 = "http://shard-dc1:8010"
DC2 = "http://shard-dc2:8011"
COORD = "http://coordinator:8020"


def _manifest(stack, version="v1"):
    r = req(stack, REGISTRY, "GET", f"/manifests/{version}")
    assert r.status_code == 200
    return r.json()


def test_registry_current_version_is_v1(stack):
    r = req(stack, REGISTRY, "GET", "/current-version")
    assert r.status_code == 200
    assert r.json()["current_version"] == "v1"


def test_manifest_immutable_and_unknown_404(stack):
    body = {"version": "v1", "image_digests": ["sha256:x"]}
    r = req(stack, REGISTRY, "POST", "/manifests", body)
    assert r.status_code == 409
    r = req(stack, REGISTRY, "GET", "/manifests/nope")
    assert r.status_code == 404


def test_full_scan_when_bloom_not_ready(stack):
    # 从未建过滤器：必须全量扫描且不漏
    r = req(stack, COORD, "POST", "/queries", {})
    assert r.status_code == 201
    data = r.json()
    assert data["version"] == "v1"
    assert data["status"] == "completed"
    for shard in data["shards"]:
        assert shard["mode"] == "full"
        assert shard["bloom_state"] == "not_ready"
        assert shard["rows_scanned"] == 1500
        assert shard["rows_returned"] == 1500
    # 协调端精确匹配后的命中行全部属于原清单
    digests = set(data["image_digests"])
    assert data["matched_rows"]
    assert all(row["image_digest"] in digests for row in data["matched_rows"])


def test_bloom_mode_after_build_and_identical_hits(stack):
    manifest = _manifest(stack, "v1")

    # 触发两个分片构建布隆，等待 ready
    for base in (DC1, DC2):
        r = req(
            stack,
            base,
            "POST",
            "/bloom/filters",
            {"version": "v1", "image_digests": manifest["image_digests"]},
        )
        assert r.status_code == 202
        assert r.json()["state"] == "building"

    async def _wait_ready():
        for base in (DC1, DC2):
            for _ in range(50):
                r = await areq(stack, base, "GET", "/bloom/filters/v1")
                if r.json()["state"] == "ready":
                    break
                await asyncio.sleep(0.05)
            assert r.json()["state"] == "ready"

    run(stack, _wait_ready())

    r = req(stack, COORD, "POST", "/queries", {})
    bloom_result = r.json()
    for shard in bloom_result["shards"]:
        assert shard["mode"] == "bloom"
        assert shard["bloom_state"] == "ready"
        assert shard["rows_scanned"] == 1500
        # 先筛后回传：回传行数显著小于全量
        assert shard["rows_returned"] < 1500
        assert shard["bloom_candidates"] == shard["rows_returned"]

    # 与全量模式的精确匹配结果必须完全一致（布隆不漏判 + 协调端精确匹配）
    r_full = req(stack, COORD, "POST", "/queries", {"version": "v1"})
    full_rows = sorted(
        (row["shard_id"], row["timestamp"], row["image_digest"])
        for row in r_full.json()["matched_rows"]
    )
    bloom_rows = sorted(
        (row["shard_id"], row["timestamp"], row["image_digest"])
        for row in bloom_result["matched_rows"]
    )
    assert full_rows == bloom_rows


def test_version_pinned_when_registry_switches_midway(stack):
    # 先做一次查询固定 v1
    r1 = req(stack, COORD, "POST", "/queries", {})
    assert r1.json()["version"] == "v1"
    v1_digests = set(r1.json()["image_digests"])

    # 途中换版：注册表当前版本切到 v2
    r = req(stack, REGISTRY, "POST", "/manifests/v2/activate", None)
    assert r.status_code == 200 and r.json()["current_version"] == "v2"

    # 不带版本的新查询锁定当前 v2；显式指定 v1 的查询仍按 v1 查完
    r2 = req(stack, COORD, "POST", "/queries", {})
    assert r2.json()["version"] == "v2"
    r3 = req(stack, COORD, "POST", "/queries", {"version": "v1"})
    assert r3.json()["version"] == "v1"
    assert set(r3.json()["image_digests"]) == v1_digests

    # v2 与 v1 存在差异，证明两个版本确实不同
    v2_digests = set(r2.json()["image_digests"])
    assert v1_digests != v2_digests


def test_build_failure_falls_back_to_full_scan(stack):
    manifest = _manifest(stack, "v2")
    r = req(
        stack,
        DC1,
        "POST",
        "/bloom/filters",
        {
            "version": "v2",
            "image_digests": manifest["image_digests"],
            "simulate_failure": True,
        },
    )
    assert r.status_code == 202

    async def _wait_failed():
        for _ in range(50):
            r = await areq(stack, DC1, "GET", "/bloom/filters/v2")
            if r.json()["state"] == "failed":
                return r.json()
            await asyncio.sleep(0.05)
        raise AssertionError("过滤器未进入 failed 状态")

    state = run(stack, _wait_failed())
    assert "模拟" in state["error"]

    # 协调端查询：dc-1 构建失败走全量，dc-2 未就绪也走全量，整体不丢数据
    r = req(stack, COORD, "POST", "/queries", {"version": "v2"})
    data = r.json()
    assert data["status"] == "completed"
    by_id = {s["shard_id"]: s for s in data["shards"]}
    assert by_id["dc-1"]["mode"] == "full" and by_id["dc-1"]["bloom_state"] == "failed"
    assert by_id["dc-2"]["mode"] == "full"
    assert all(row["image_digest"] in set(manifest["image_digests"]) for row in data["matched_rows"])


def test_coordinator_health_and_query_persistence(stack):
    r = req(stack, COORD, "GET", "/health")
    assert r.status_code == 200
    health = r.json()
    assert health["registry"]["reachable"] is True
    assert {s["shard_id"] for s in health["shards"]} == {"dc-1", "dc-2"}
    assert all(s["reachable"] for s in health["shards"])

    r = req(stack, COORD, "POST", "/queries", {})
    qid = r.json()["query_id"]
    r = req(stack, COORD, "GET", f"/queries/{qid}")
    assert r.status_code == 200 and r.json()["query_id"] == qid
    r = req(stack, COORD, "GET", "/queries")
    assert any(item["query_id"] == qid for item in r.json())


# ---------------------------------------------------------------------------
# 回归：补建布隆过滤器时的“版本号 + 另一版镜像摘要”错配
# ---------------------------------------------------------------------------

def _fresh_shard(stack, shard_id, module_name):
    root = Path(__file__).resolve().parents[1]
    env = {
        "SHARD_ID": shard_id,
        "SHARD_LOG_PATH": str(stack["data_dir"] / "logs" / f"{shard_id}.log.jsonl"),
        "BLOOM_DIR": str(stack["data_dir"] / "bloom"),
        "BLOOM_BUILD_DELAY": "0",
    }
    old = {k: os.environ.get(k) for k in env}
    os.environ.update(env)
    spec = importlib.util.spec_from_file_location(
        module_name, root / "app" / "shard.py", submodule_search_locations=[]
    )
    module = importlib.util.module_from_spec(spec)
    module.__package__ = "app"
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    return module


def _wait_state(stack, base, version, state, timeout=8.0):
    async def _poll():
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            r = await areq(stack, base, "GET", f"/bloom/filters/{version}")
            last = r.json()
            if last["state"] == state:
                return last
            await asyncio.sleep(0.05)
        raise AssertionError(f"{base} {version} 未进入 {state} 状态: {last}")

    return run(stack, _poll())


def _call_state(stack, base, version):
    r = req(stack, base, "GET", f"/bloom/filters/{version}")
    assert r.status_code == 200
    return r.status_code, r.json()


def test_same_digest_set_reordered_ready_resubmit_is_409(stack):
    """已就绪且集合一致的重复提交（换序）应 409，而不是被当成另一份集合受理。"""
    v1 = req(stack, REGISTRY, "GET", "/manifests/v1").json()
    # 先确保 dc-1 的 v1 是正确且已验证的过滤器（自包含，不依赖测试顺序）
    r = req(
        stack,
        DC1,
        "POST",
        "/bloom/filters",
        {"version": "v1", "image_digests": v1["image_digests"], "build_delay": 0},
    )
    assert r.status_code in (202, 409), r.text
    state = _wait_state(stack, DC1, "v1", "ready")
    assert state["verified"] is True

    reordered = list(reversed(v1["image_digests"])) + [v1["image_digests"][0]]
    r = req(
        stack,
        DC1,
        "POST",
        "/bloom/filters",
        {"version": "v1", "image_digests": reordered, "build_delay": 0},
    )
    assert r.status_code == 409, r.text
    assert state["digest_fingerprint"] == BloomFilter.digest_set_fingerprint(
        v1["image_digests"]
    )
    # 槽位仍保持原正确过滤器
    _, state = _call_state(stack, DC1, "v1")
    assert state["state"] == "ready"
    assert state["verified"] is True


def _reference_hits(stack, version):
    """不经布隆、逐行精确匹配得到的参考命中三元组。"""
    manifest = req(stack, REGISTRY, "GET", f"/manifests/{version}").json()
    digests = set(manifest["image_digests"])
    hits = set()
    for shard_id in ("dc-1", "dc-2"):
        path = stack["data_dir"] / "logs" / f"{shard_id}.log.jsonl"
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            if row["image_digest"] in digests:
                hits.add((shard_id, row["timestamp"], row["image_digest"]))
    return hits


def _result_hits(data):
    return {(r["shard_id"], r["timestamp"], r["image_digest"]) for r in data["matched_rows"]}


def test_mismatched_version_and_digests_do_not_hide_clients_and_correct_resubmit_accepted(stack):
    """用 v1 版本号补建 v2 的摘要集合：过滤器必须能与本次清单核对，
    不得先筛漏行；随后补交正确 v1 清单必须受理（202），不能 409。"""
    v1 = req(stack, REGISTRY, "GET", "/manifests/v1").json()
    v2 = req(stack, REGISTRY, "GET", "/manifests/v2").json()

    # dc-1 上先用 v1 版本号提交 v2 摘要集合（错配），等它 ready。
    r = req(
        stack,
        DC1,
        "POST",
        "/bloom/filters",
        {"version": "v1", "image_digests": v2["image_digests"], "build_delay": 0},
    )
    assert r.status_code == 202, r.text
    state = _wait_state(stack, DC1, "v1", "ready")
    assert state["verified"] is True
    assert state["digest_fingerprint"] == BloomFilter.digest_set_fingerprint(
        v2["image_digests"]
    )

    # 协调端按 v1 查询：dc-1 必须识别集合不一致、改走全量，回传全部行。
    r = req(stack, COORD, "POST", "/queries", {"version": "v1"})
    data = r.json()
    by_id = {s["shard_id"]: s for s in data["shards"]}
    assert by_id["dc-1"]["mode"] == "full"
    assert by_id["dc-1"]["rows_returned"] == 1500
    assert _result_hits(data) == _reference_hits(stack, "v1")

    # 补交正确 v1 清单：应受理而非 409
    r = req(
        stack,
        DC1,
        "POST",
        "/bloom/filters",
        {"version": "v1", "image_digests": v1["image_digests"], "build_delay": 0},
    )
    assert r.status_code == 202, r.text
    state = _wait_state(stack, DC1, "v1", "ready")
    assert state["digest_fingerprint"] == BloomFilter.digest_set_fingerprint(
        v1["image_digests"]
    )

    # 正确过滤器就绪后再查：dc-1 走 bloom，命中与全量参考一致
    r = req(stack, COORD, "POST", "/queries", {"version": "v1"})
    data = r.json()
    by_id = {s["shard_id"]: s for s in data["shards"]}
    assert by_id["dc-1"]["mode"] == "bloom"
    assert by_id["dc-1"]["bloom_verified"] is True
    assert _result_hits(data) == _reference_hits(stack, "v1")


def test_reordered_and_duplicated_digests_are_same_set(stack):
    """同一摘要集合换序或加重复项，应被视为同一集合，可命中 bloom 路径。"""
    v2 = req(stack, REGISTRY, "GET", "/manifests/v2").json()
    reordered = list(reversed(v2["image_digests"])) + v2["image_digests"][:5]
    r = req(
        stack,
        DC2,
        "POST",
        "/bloom/filters",
        {"version": "v2", "image_digests": reordered, "build_delay": 0},
    )
    assert r.status_code == 202, r.text
    state = _wait_state(stack, DC2, "v2", "ready")
    assert state["item_count"] == len(set(v2["image_digests"]))
    assert state["digest_fingerprint"] == BloomFilter.digest_set_fingerprint(
        v2["image_digests"]
    )

    # 协调端仍用注册表里的原序原清单查询：dc-2 应走 bloom，结果与参考一致。
    r = req(stack, COORD, "POST", "/queries", {"version": "v2"})
    data = r.json()
    by_id = {s["shard_id"]: s for s in data["shards"]}
    assert by_id["dc-2"]["mode"] == "bloom"
    assert by_id["dc-2"]["bloom_verified"] is True
    assert _result_hits(data) == _reference_hits(stack, "v2")


def test_restart_after_replaced_failure_does_not_restore_stale_filter(stack):
    """同版错配过滤器被正确补建替换后，若补建失败，重启也不能恢复旧错配过滤器。"""
    v1 = req(stack, REGISTRY, "GET", "/manifests/v1").json()
    v2 = req(stack, REGISTRY, "GET", "/manifests/v2").json()
    bloom_dir = stack["data_dir"] / "bloom"
    path = bloom_dir / "dc-2-stale.bloom"

    # 模拟“错配过滤器已落盘、已被替换但补建失败”的残留文件
    bf = BloomFilter.build(v2["image_digests"], error_rate=0.01, salt=b"stale")
    bf.save(
        path,
        meta={
            "version": "stale",
            "digest_fingerprint": BloomFilter.digest_set_fingerprint(v2["image_digests"]),
            "item_count": len(v2["image_digests"]),
        },
    )

    fresh = _fresh_shard(stack, "dc-2", "shard_dc2_stale")

    async def _scenario():
        async with fresh.app.router.lifespan_context(fresh.app):
            assert fresh._filters["stale"].state == "ready"
            # 补建正确 v1 集合但模拟失败：清除该槽位落盘文件并进入 failed
            bt = BackgroundTasks()
            await _build_endpoint(fresh)(
                BloomBuildRequest(
                    version="stale",
                    image_digests=v1["image_digests"],
                    simulate_failure=True,
                    build_delay=0,
                ),
                bt,
            )
            await bt()
            assert fresh._filters["stale"].state == "failed"
            assert not path.exists()
            assert not (bloom_dir / "dc-2-stale.bloom.meta.json").exists()
        # 再次“重启”：磁盘已无残留，不得恢复成 ready
        fresh2 = _fresh_shard(stack, "dc-2", "shard_dc2_stale2")
        async with fresh2.app.router.lifespan_context(fresh2.app):
            assert "stale" not in fresh2._filters
            assert (fresh2._filters.get("stale") is None)

    run(stack, _scenario())


def _build_endpoint(shard_mod):
    return next(
        route.endpoint
        for route in shard_mod.app.router.routes
        if getattr(route, "path", None) == "/bloom/filters"
    )


def test_correct_resubmit_accepted_while_mismatched_build_running_and_late_old_build_discarded(stack):
    """同版错配构建仍在运行时受理正确补建；错配构建晚完成不能覆盖正确过滤器。"""
    shard = stack["shards"]["dc-1"]
    v1 = req(stack, REGISTRY, "GET", "/manifests/v1").json()
    v2 = req(stack, REGISTRY, "GET", "/manifests/v2").json()
    ep = _build_endpoint(shard)

    async def _submit(payload):
        bt = BackgroundTasks()
        state = await ep(BloomBuildRequest(**payload), bt)
        return state, bt

    async def _scenario():
        # 先受理错配构建（慢），不让它立刻执行
        wrong_state, wrong_bt = await _submit(
            {"version": "v1", "image_digests": v2["image_digests"], "build_delay": 0.4}
        )
        assert wrong_state.state == "building"

        # 错配构建仍在 building 时补交正确清单：必须受理（不抛 409）
        correct_state, correct_bt = await _submit(
            {"version": "v1", "image_digests": v1["image_digests"], "build_delay": 0.1}
        )
        assert correct_state.state == "building"

        # 正确构建先完成，错配构建后完成；后者不得覆盖前者
        await asyncio.gather(correct_bt(), wrong_bt())

        entry = shard._filters["v1"]
        assert entry.state == "ready"
        assert entry.verified is True
        assert entry.fingerprint == BloomFilter.digest_set_fingerprint(v1["image_digests"])

    run(stack, _scenario())

    # 槽位保持正确过滤器，查询命中与全量参考一致
    r = req(stack, COORD, "POST", "/queries", {"version": "v1"})
    data = r.json()
    by_id = {s["shard_id"]: s for s in data["shards"]}
    assert by_id["dc-1"]["mode"] == "bloom"
    assert _result_hits(data) == _reference_hits(stack, "v1")


def test_legacy_disk_filter_without_fingerprint_is_not_trusted(stack):
    """旧盘过滤器无法核实对应清单：重启恢复时不得当作 ready，查询必须走全量。"""
    v1 = req(stack, REGISTRY, "GET", "/manifests/v1").json()
    bloom_dir = stack["data_dir"] / "bloom"
    path = bloom_dir / "dc-1-legacy.bloom"
    bf = BloomFilter.build(v1["image_digests"], error_rate=0.01, salt=b"legacy")
    # 模拟旧版落盘：sidecar 只有位图参数与 item_count，没有摘要集合指纹
    bf.save(path, meta={"item_count": len(v1["image_digests"])})
    meta_path = bloom_dir / "dc-1-legacy.bloom.meta.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    meta.pop("digest_fingerprint", None)
    meta_path.write_text(json.dumps(meta), encoding="utf-8")

    # 重新加载一个分片模块（模拟分片重启），lifespan 会扫描磁盘恢复过滤器
    fresh = _fresh_shard(stack, "dc-1", "shard_dc1_legacy")

    async def _check():
        async with fresh.app.router.lifespan_context(fresh.app):
            assert "legacy" not in fresh._filters  # 无法核实的旧文件不注册为 ready
            transport = httpx.ASGITransport(app=fresh.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://fresh") as c:
                state = (await c.get("/bloom/filters/legacy")).json()
                assert state["state"] == "not_ready"
                assert state["verified"] is False
                q = (
                    await c.post(
                        "/query",
                        json={"version": "legacy", "image_digests": v1["image_digests"]},
                    )
                ).json()
                assert q["mode"] == "full"
                assert q["bloom_state"] == "not_ready"
                assert q["rows_returned"] == q["rows_scanned"] == 1500

    run(stack, _check())
    path.unlink(missing_ok=True)
    meta_path.unlink(missing_ok=True)


def test_verified_filter_survives_restart(stack):
    """已保存且可核实的正确过滤器，分片重启后仍恢复 ready 并可先筛。"""
    v1 = req(stack, REGISTRY, "GET", "/manifests/v1").json()
    # 先确保 dc-1 的 v1 是正确且已验证的过滤器（自包含，不依赖测试顺序）
    r = req(
        stack,
        DC1,
        "POST",
        "/bloom/filters",
        {"version": "v1", "image_digests": v1["image_digests"], "build_delay": 0},
    )
    assert r.status_code in (202, 409), r.text
    state = _wait_state(stack, DC1, "v1", "ready")
    assert state["verified"] is True
    assert state["digest_fingerprint"] == BloomFilter.digest_set_fingerprint(
        v1["image_digests"]
    )

    fresh = _fresh_shard(stack, "dc-1", "shard_dc1_restarted")

    async def _after_restart():
        async with fresh.app.router.lifespan_context(fresh.app):
            transport = httpx.ASGITransport(app=fresh.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://fresh") as c:
                state = (await c.get("/bloom/filters/v1")).json()
                assert state["state"] == "ready"
                assert state["verified"] is True
                assert state["digest_fingerprint"] == BloomFilter.digest_set_fingerprint(
                    v1["image_digests"]
                )
                q = (
                    await c.post(
                        "/query",
                        json={"version": "v1", "image_digests": v1["image_digests"]},
                    )
                ).json()
                assert q["mode"] == "bloom"
                assert q["bloom_verified"] is True
                # 布隆不漏判：该版本的所有日志命中都应在候选里
                expected = {
                    row["timestamp"]
                    for row in (
                        json.loads(line)
                        for line in (stack["data_dir"] / "logs" / "dc-1.log.jsonl")
                        .read_text(encoding="utf-8")
                        .splitlines()
                        if line.strip()
                    )
                    if row["image_digest"] in set(v1["image_digests"])
                }
                assert {row["timestamp"] for row in q["rows"]} >= expected

    run(stack, _after_restart())

"""端到端集成测试：版本固定、布隆先筛、全量兜底、精确匹配、换版、构建失败。"""
import asyncio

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

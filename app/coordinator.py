"""查询协调端（FastAPI）。

职责：
1. 查询开始时从清单注册表固定版本（拿到该版本完整摘要清单），
   途中注册表换版不影响本次查询；
2. 并发向各日志分片分发同一版本/同一摘要集合；
3. 分片同版布隆就绪则先筛再回传，未就绪或构建失败时分片全量回传；
4. 协调端按原清单对分片回传行做精确匹配（消除布隆误判带来的假阳性）；
5. 返回命中日志与每个分片实际回传的行数。
"""
from __future__ import annotations

import asyncio
import os
import uuid

import httpx
from fastapi import FastAPI, HTTPException

from .schemas import (
    CoordinatedQueryRequest,
    CoordinatedQueryResponse,
    ManifestInfo,
    ShardHealth,
    ShardQueryRequest,
    ShardResult,
    ShardQueryResponse,
)

REGISTRY_URL = os.environ.get("REGISTRY_URL", "http://localhost:8000")
SHARD_URLS = [
    u.strip()
    for u in os.environ.get("SHARD_URLS", "http://localhost:8010,http://localhost:8011").split(",")
    if u.strip()
]
SHARD_IDS = [
    s.strip() or f"shard-{i}"
    for i, s in enumerate(
        os.environ.get(
            "SHARD_IDS",
            ",".join(f"dc-{i + 1}" for i in range(len(SHARD_URLS))),
        ).split(",")
    )
]
HTTP_TIMEOUT = float(os.environ.get("COORDINATOR_TIMEOUT", "15"))

# 测试用：覆盖默认 httpx transport（ASGI in-process 调用）
_override_transport: httpx.AsyncBaseTransport | None = None
# 进程内任务存储：POST 后可在同一进程内 GET 回查（重启清空）
_jobs: dict[str, dict] = {}


def create_app() -> FastAPI:
    app = FastAPI(title="镜像下线查询协调端", version="1.0.0")

    @app.get("/health")
    async def health():
        async with _client() as client:
            reg_ok, reg_detail = True, "ok"
            try:
                r = await client.get(f"{REGISTRY_URL}/health")
                r.raise_for_status()
                reg_detail = r.json().get("current_version")
            except Exception as exc:
                reg_ok, reg_detail = False, str(exc)
            shard_checks = await asyncio.gather(
                *(_check_shard(client, sid, url) for sid, url in zip(SHARD_IDS, SHARD_URLS))
            )
        return {
            "service": "coordinator",
            "status": "ok",
            "registry": {"url": REGISTRY_URL, "reachable": reg_ok, "current_version": reg_detail},
            "shards": [s.model_dump() for s in shard_checks],
        }

    @app.post("/queries", response_model=CoordinatedQueryResponse, status_code=201)
    async def create_query(body: CoordinatedQueryRequest):
        query_id = str(uuid.uuid4())
        async with _client() as client:
            # ---- 步骤 1：查询开始时固定清单版本 ----
            try:
                if body.version:
                    resp = await client.get(f"{REGISTRY_URL}/manifests/{body.version}")
                else:
                    resp = await client.get(f"{REGISTRY_URL}/manifests/current")
                resp.raise_for_status()
            except httpx.HTTPStatusError as exc:
                raise HTTPException(
                    status_code=404 if exc.response.status_code == 404 else 502,
                    detail=f"获取清单失败: {exc.response.text}",
                )
            except httpx.HTTPError as exc:
                raise HTTPException(status_code=502, detail=f"清单注册表不可达: {exc}")

            manifest = ManifestInfo.model_validate(resp.json())
            digest_set = set(manifest.image_digests)
            notes = [f"查询 {query_id} 已固定清单版本 {manifest.version}，途中换版不影响本次查询"]

            # ---- 步骤 2：并发扇出到所有分片 ----
            results = await asyncio.gather(
                *(
                    _query_shard(client, sid, url, manifest.version, manifest.image_digests)
                    for sid, url in zip(SHARD_IDS, SHARD_URLS)
                )
            )

        # ---- 步骤 3：协调端按原清单精确匹配，剔除布隆误判 ----
        matched_rows: list[dict] = []
        total_returned = 0
        total_scanned = 0
        failed = 0
        for result in results:
            total_returned += result.rows_returned
            total_scanned += result.rows_scanned
            if result.error:
                failed += 1
                notes.append(f"分片 {result.shard_id} 调用失败: {result.error}")
                continue
            exact = [r for r in result.rows if r.image_digest in digest_set]
            for row in exact:
                matched_rows.append(
                    {"shard_id": result.shard_id, **row.model_dump()}
                )
            false_positives = len(result.rows) - len(exact)
            if result.mode == "bloom" and false_positives:
                notes.append(
                    f"分片 {result.shard_id} 布隆候选 {result.rows_returned} 行，"
                    f"精确匹配剔除 {false_positives} 行误判"
                )
            if result.mode == "bloom" and not result.bloom_verified:
                # 正常情况下分片只在过滤器可核实时走 bloom；这里再兜一层，
                # 防止有旧版分片误报 bloom 导致结果不可信。
                notes.append(
                    f"分片 {result.shard_id} 布隆过滤器不可核实，结果已按原清单精确匹配兜底"
                )
            if result.mode == "full":
                notes.append(
                    f"分片 {result.shard_id} 布隆过滤器状态={result.bloom_state}，"
                    f"本次走全量扫描保证不漏"
                )

        status = "completed"
        if failed == len(results):
            status = "failed"
        elif failed:
            status = "partial"

        response = CoordinatedQueryResponse(
            query_id=query_id,
            version=manifest.version,
            digest_count=manifest.digest_count,
            image_digests=manifest.image_digests,
            status=status,
            total_rows_returned=total_returned,
            total_rows_scanned=total_scanned,
            shards=results,
            matched_rows=matched_rows,
            notes=notes,
        )
        _jobs[query_id] = response.model_dump()
        return response

    @app.get("/queries/{query_id}", response_model=CoordinatedQueryResponse)
    def get_query(query_id: str):
        job = _jobs.get(query_id)
        if job is None:
            raise HTTPException(status_code=404, detail="查询不存在（协调端为内存存储，重启后清空）")
        return job

    @app.get("/queries", response_model=list[dict])
    def list_queries():
        return [
            {"query_id": qid, "version": payload["version"], "status": payload["status"]}
            for qid, payload in sorted(_jobs.items())
        ]

    return app


def _client() -> httpx.AsyncClient:
    kwargs = {"timeout": HTTP_TIMEOUT}
    if _override_transport is not None:
        kwargs["transport"] = _override_transport
    return httpx.AsyncClient(**kwargs)


async def _check_shard(client: httpx.AsyncClient, shard_id: str, url: str) -> ShardHealth:
    try:
        r = await client.get(f"{url}/health")
        r.raise_for_status()
        return ShardHealth(
            shard_id=shard_id,
            base_url=url,
            reachable=True,
            rows_loaded=r.json().get("rows_loaded"),
        )
    except Exception as exc:
        return ShardHealth(shard_id=shard_id, base_url=url, reachable=False, detail=str(exc))


async def _query_shard(
    client: httpx.AsyncClient,
    shard_id: str,
    url: str,
    version: str,
    digests: list[str],
) -> ShardResult:
    request = ShardQueryRequest(version=version, image_digests=digests, use_bloom=True)
    try:
        r = await client.post(f"{url}/query", json=request.model_dump())
        r.raise_for_status()
        data = ShardQueryResponse.model_validate(r.json())
        return ShardResult(
            shard_id=shard_id,
            mode=data.mode,
            bloom_state=data.bloom_state,
            bloom_verified=data.bloom_verified,
            rows_scanned=data.rows_scanned,
            rows_returned=data.rows_returned,
            bloom_candidates=data.bloom_candidates,
            rows=data.rows,
        )
    except Exception as exc:
        return ShardResult(
            shard_id=shard_id,
            mode="full",
            bloom_state="not_ready",
            rows_scanned=0,
            rows_returned=0,
            bloom_candidates=0,
            rows=[],
            error=str(exc),
        )


app = create_app()

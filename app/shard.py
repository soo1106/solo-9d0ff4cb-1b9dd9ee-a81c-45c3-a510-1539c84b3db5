"""日志分片服务（每个机房一个实例）。

职责：
- 加载本地拉取日志分片（JSON Lines）；
- 按清单版本构建同版布隆过滤器，支持延迟/失败构建的演示开关；
- 查询时：过滤器 ready 则先布隆筛再回传；未就绪/构建中/失败则全量扫描，
  保证“滤器未就绪或构建失败也要查全”；
- 返回命中行及本分片实际回传行数、扫描行数等统计。
"""
from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import BackgroundTasks, FastAPI, HTTPException

from .bloom import BloomFilter
from .schemas import (
    BloomBuildRequest,
    BloomState,
    LogRow,
    ShardQueryRequest,
    ShardQueryResponse,
)

SHARD_ID = os.environ.get("SHARD_ID", "shard")
LOG_PATH = Path(os.environ.get("SHARD_LOG_PATH", f"/data/logs/{SHARD_ID}.log.jsonl"))
BLOOM_DIR = Path(os.environ.get("BLOOM_DIR", "/data/bloom"))
DEFAULT_BUILD_DELAY = float(os.environ.get("BLOOM_BUILD_DELAY", "5"))


class _FilterEntry:
    def __init__(self):
        self.state: str = "not_ready"
        self.filter: BloomFilter | None = None
        self.error: str | None = None
        self.item_count: int | None = None
        self.persistent_path: str | None = None
        self.simulate_failure: bool = False


# version -> _FilterEntry
_filters: dict[str, _FilterEntry] = {}
_lock = asyncio.Lock()
_rows: list[dict] = []


def _bloom_path(version: str) -> Path:
    return BLOOM_DIR / f"{SHARD_ID}-{version}.bloom"


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _rows
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    BLOOM_DIR.mkdir(parents=True, exist_ok=True)
    with open(LOG_PATH, "r", encoding="utf-8") as f:
        _rows = [json.loads(line) for line in f if line.strip()]
    # 恢复已持久化的过滤器（构建于上次运行期间）
    for meta_file in BLOOM_DIR.glob(f"{SHARD_ID}-*.bloom.meta.json"):
        version = meta_file.name[len(SHARD_ID) + 1 : -len(".bloom.meta.json")]
        bit_file = meta_file.with_name(meta_file.name[: -len(".meta.json")])
        try:
            bf = BloomFilter.load(bit_file)
            entry = _FilterEntry()
            entry.state = "ready"
            entry.filter = bf
            entry.persistent_path = str(bit_file)
            entry.item_count = int(json.loads(meta_file.read_text(encoding="utf-8")).get("item_count", 0))
            _filters[version] = entry
        except Exception as exc:  # 损坏的过滤器文件不阻断启动，退回 not_ready 可重建
            print(f"[shard {SHARD_ID}] 恢复 {version} 过滤器失败: {exc}")
    yield


def create_app() -> FastAPI:
    app = FastAPI(title=f"日志分片 {SHARD_ID}", version="1.0.0", lifespan=lifespan)

    @app.get("/health")
    def health():
        return {
            "service": "shard",
            "shard_id": SHARD_ID,
            "status": "ok",
            "rows_loaded": len(_rows),
            "log_path": str(LOG_PATH),
        }

    @app.post("/bloom/filters", response_model=BloomState, status_code=202)
    async def build_bloom(body: BloomBuildRequest, background_tasks: BackgroundTasks):
        async with _lock:
            entry = _filters.get(body.version)
            if entry is not None:
                if entry.state in ("ready", "building"):
                    raise HTTPException(
                        status_code=409,
                        detail=f"版本 {body.version} 过滤器已 {entry.state}，不重复构建",
                    )
                entry.state = "building"
                entry.error = None
                entry.simulate_failure = body.simulate_failure
            else:
                entry = _FilterEntry()
                entry.state = "building"
                entry.simulate_failure = body.simulate_failure
                _filters[body.version] = entry
            items = list(dict.fromkeys(body.image_digests))
            delay = DEFAULT_BUILD_DELAY
            background_tasks.add_task(_do_build, body.version, items, body.error_rate, delay)
            return _snapshot(body.version, entry)

    @app.get("/bloom/filters/{version}", response_model=BloomState)
    async def get_bloom(version: str):
        entry = _filters.get(version)
        if entry is None:
            return BloomState(state="not_ready", version=version)
        return _snapshot(version, entry)

    @app.get("/bloom/filters", response_model=dict[str, BloomState])
    async def list_bloom():
        return {version: _snapshot(version, entry) for version, entry in sorted(_filters.items())}

    @app.post("/query", response_model=ShardQueryResponse)
    async def query(body: ShardQueryRequest):
        entry = _filters.get(body.version)
        bloom_state = entry.state if entry is not None else "not_ready"
        use_bloom = (
            body.use_bloom and entry is not None and entry.state == "ready"
        )

        targets = set(body.image_digests)
        returned: list[LogRow] = []
        candidates = 0

        if use_bloom:
            bf = entry.filter
            for row in _rows:
                digest = row["image_digest"]
                if not bf.contains(digest):
                    continue
                candidates += 1
                # 分片回传候选行；精确匹配由协调端按原清单完成
                returned.append(LogRow(**row))
            mode = "bloom"
        else:
            # not_ready / building / failed / 显式关闭：全量扫描，确保不漏
            mode = "full"
            candidates = len(_rows)
            for row in _rows:
                returned.append(LogRow(**row))

        return ShardQueryResponse(
            shard_id=SHARD_ID,
            version=body.version,
            mode=mode,
            bloom_state=bloom_state,
            rows_scanned=len(_rows),
            rows_returned=len(returned),
            bloom_candidates=candidates,
            rows=returned,
        )

    return app


def _snapshot(version: str, entry: _FilterEntry) -> BloomState:
    return BloomState(
        state=entry.state,
        version=version,
        error=entry.error,
        num_bits=entry.filter.num_bits if entry.filter else None,
        num_hashes=entry.filter.num_hashes if entry.filter else None,
        item_count=entry.item_count,
        persistent_path=entry.persistent_path,
    )


async def _do_build(version: str, items: list[str], error_rate: float, delay: float):
    entry = _filters[version]
    try:
        if delay > 0:
            await asyncio.sleep(delay)  # 演示“延迟构建”：期间查询自动走全量
        if entry.simulate_failure:
            raise RuntimeError("模拟布隆过滤器构建失败")
        bf = BloomFilter.build(items, error_rate=error_rate, salt=version.encode())
        path = _bloom_path(version)
        bf.save(path)
        # sidecar 补记 item_count，供重启恢复
        meta_path = Path(str(path) + ".meta.json")
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        meta["item_count"] = len(items)
        meta_path.write_text(json.dumps(meta), encoding="utf-8")
        async with _lock:
            entry.filter = bf
            entry.item_count = len(items)
            entry.persistent_path = str(path)
            entry.state = "ready"
            entry.error = None
    except Exception as exc:  # 构建失败：清理半成品，状态 failed，查询自动全量
        async with _lock:
            entry.state = "failed"
            entry.error = str(exc)
            entry.filter = None
        for p in (
            _bloom_path(version),
            Path(str(_bloom_path(version)) + ".meta.json"),
        ):
            try:
                p.unlink(missing_ok=True)
            except OSError:
                pass


app = create_app()

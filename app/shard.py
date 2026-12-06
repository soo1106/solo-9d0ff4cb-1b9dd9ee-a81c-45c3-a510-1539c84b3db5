"""日志分片服务（每个机房一个实例）。

职责：
- 加载本地拉取日志分片（JSON Lines）；
- 按清单版本构建同版布隆过滤器（sidecar 记录摘要集合指纹），支持延迟/失败构建演示；
- 查询时：过滤器 ready 且摘要集合指纹与本次清单一致才先布隆筛再回传；未就绪/
  构建中/失败/旧盘不可核实/集合不一致则全量扫描，保证不漏；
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
    """某清单版本对应的过滤器槽位。

    - fingerprint：构建时所用摘要集合的规范指纹（旧盘文件没有，故不可核实）；
    - build_id：每次受理构建生成新值，用来丢弃“迟到的旧构建”结果，
      避免错配任务晚完成覆盖掉随后补建的正确过滤器；
    - building_fingerprint：本次 building 所用集合的指纹，用于识别同集合重复提交；
    - verified 只在 fingerprint 可从 sidecar 读取时为 True。
    """

    def __init__(self):
        self.state: str = "not_ready"
        self.filter: BloomFilter | None = None
        self.error: str | None = None
        self.item_count: int | None = None
        self.persistent_path: str | None = None
        self.fingerprint: str | None = None
        self.building_fingerprint: str | None = None
        self.build_id: int = 0

    @property
    def verified(self) -> bool:
        return self.filter is not None and self.fingerprint is not None


# version -> _FilterEntry
_filters: dict[str, _FilterEntry] = {}
_lock = asyncio.Lock()
_next_build_id = 0
_rows: list[dict] = []


def _bloom_path(version: str) -> Path:
    return BLOOM_DIR / f"{SHARD_ID}-{version}.bloom"


def _meta_path(path: Path) -> Path:
    return Path(str(path) + ".meta.json")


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
            bf, meta = BloomFilter.load_with_meta(bit_file)
            fingerprint = meta.get("digest_fingerprint")
            if not fingerprint:
                # 旧盘文件：只有版本号，无法核实它对应哪份摘要清单。
                # 不当作 ready，宁可全量也不能因错配清单而漏客户端；保留文件供人核对。
                print(
                    f"[shard {SHARD_ID}] 旧过滤器 {version} 无摘要集合指纹，"
                    "不启用（查询走全量），可重新提交该版清单补建"
                )
                continue
            entry = _FilterEntry()
            entry.state = "ready"
            entry.filter = bf
            entry.persistent_path = str(bit_file)
            entry.fingerprint = str(fingerprint)
            entry.item_count = int(meta.get("item_count", 0))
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
        global _next_build_id
        fingerprint = BloomFilter.digest_set_fingerprint(body.image_digests)
        items = sorted({d for d in body.image_digests})  # 换序/重复视为同一集合
        async with _lock:
            entry = _filters.get(body.version)
            if entry is not None:
                if entry.state == "ready" and entry.fingerprint == fingerprint:
                    raise HTTPException(
                        status_code=409,
                        detail=f"版本 {body.version} 已有与本次清单一致的已就绪过滤器，不重复构建",
                    )
                if entry.state == "building":
                    # 同版同集合仍在构建：幂等返回；同版另一份集合在构建：受理补建，
                    # 由 build_id 保证晚完成的错配构建不能覆盖正确结果。
                    if entry.building_fingerprint == fingerprint:
                        return _snapshot(body.version, entry)
                # 其余情况（failed / 旧盘不可核实 / 同版另一集合的错配过滤器）一律受理补建
            else:
                entry = _FilterEntry()
                _filters[body.version] = entry
            _next_build_id += 1
            build_id = _next_build_id
            entry.state = "building"
            entry.error = None
            entry.filter = None
            entry.fingerprint = None
            entry.persistent_path = None
            entry.item_count = None
            entry.build_id = build_id
            entry.building_fingerprint = fingerprint
            delay = DEFAULT_BUILD_DELAY if body.build_delay is None else body.build_delay
            background_tasks.add_task(
                _do_build,
                body.version,
                fingerprint,
                items,
                body.error_rate,
                delay,
                build_id,
                body.simulate_failure,
            )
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
        bloom_verified = entry is not None and entry.verified
        bloom_fingerprint = entry.fingerprint if entry is not None else None
        # 只有“已就绪 + 可核实 + 摘要集合与本次清单一致”才先筛再回传；
        # 换序或重复不影响集合指纹。其余一律全量，宁可多传也不能漏。
        use_bloom = (
            body.use_bloom
            and entry is not None
            and entry.state == "ready"
            and entry.filter is not None
            and entry.fingerprint is not None
            and entry.fingerprint == BloomFilter.digest_set_fingerprint(body.image_digests)
        )
        if (
            body.use_bloom
            and entry is not None
            and entry.state == "ready"
            and not use_bloom
        ):
            print(
                f"[shard {SHARD_ID}] 版本 {body.version} 过滤器摘要集合与本次清单不一致，"
                "本次走全量"
            )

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
            # not_ready / building / failed / 指纹不可核实 / 清单不匹配：全量扫描，
            # 回传全部分片行，由协调端按原清单精确匹配，确保不漏
            mode = "full"
            candidates = len(_rows)
            for row in _rows:
                returned.append(LogRow(**row))

        return ShardQueryResponse(
            shard_id=SHARD_ID,
            version=body.version,
            mode=mode,
            bloom_state=bloom_state,
            bloom_verified=bloom_verified,
            bloom_fingerprint=bloom_fingerprint,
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
        digest_fingerprint=entry.fingerprint,
        verified=entry.verified,
    )


async def _do_build(
    version: str,
    fingerprint: str,
    items: list[str],
    error_rate: float,
    delay: float,
    build_id: int,
    simulate_failure: bool,
):
    entry = _filters[version]
    try:
        if delay > 0:
            await asyncio.sleep(delay)  # 演示“延迟构建”：期间查询自动走全量
        if simulate_failure:
            raise RuntimeError("模拟布隆过滤器构建失败")
        bf = BloomFilter.build(items, error_rate=error_rate, salt=version.encode())
        path = _bloom_path(version)
        async with _lock:
            if entry.build_id != build_id:
                # 该槽位已被更新的构建占用：本次是迟到的错配/旧构建，
                # 不落盘、不覆盖现行过滤器（旧构建可能在正确构建之后才完成）。
                print(
                    f"[shard {SHARD_ID}] 丢弃过期构建 version={version} "
                    f"build_id={build_id}（当前 build_id={entry.build_id}）"
                )
                return
            # 先删掉本槽位的旧文件再落盘，失败时不会留下半成品或旧错配过滤器
            for stale in (path, _meta_path(path)):
                try:
                    stale.unlink(missing_ok=True)
                except OSError:
                    pass
            # 确认仍是当前构建后才原子落盘，避免两个并发构建互相覆盖文件
            bf.save(
                path,
                meta={
                    "version": version,
                    "digest_fingerprint": fingerprint,
                    "item_count": len(items),
                },
            )
            entry.filter = bf
            entry.item_count = len(items)
            entry.fingerprint = fingerprint
            entry.persistent_path = str(path)
            entry.state = "ready"
            entry.error = None
            entry.building_fingerprint = None
    except Exception as exc:  # 构建失败：清理半成品，状态 failed，查询自动全量
        async with _lock:
            if entry.build_id != build_id:
                print(
                    f"[shard {SHARD_ID}] 丢弃过期构建失败 version={version} "
                    f"build_id={build_id}（当前 build_id={entry.build_id}）"
                )
                return
            entry.state = "failed"
            entry.error = str(exc)
            entry.filter = None
            entry.fingerprint = None
            entry.building_fingerprint = None
            # 仅现行构建失败才清掉该槽位落盘文件（上一段已用 build_id 排除过期构建），
            # 防止重启后把已被替换的旧过滤器恢复成 ready。
            for stale in (_bloom_path(version), _meta_path(_bloom_path(version))):
                try:
                    stale.unlink(missing_ok=True)
                except OSError:
                    pass


app = create_app()

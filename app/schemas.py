"""服务间共享的请求/响应模型。"""
from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field


# ---------------- 清单注册表 ----------------

class ManifestSubmit(BaseModel):
    version: str = Field(..., pattern=r"^[A-Za-z0-9._-]{1,64}$", description="清单版本号")
    image_digests: list[str] = Field(..., min_length=1, description="待下线镜像摘要清单")
    activate: bool = Field(True, description="提交后是否立即置为当前版本")


class ManifestInfo(BaseModel):
    version: str
    image_digests: list[str]
    digest_count: int


class CurrentVersion(BaseModel):
    current_version: str


# ---------------- 日志分片 ----------------

class BloomBuildRequest(BaseModel):
    version: str = Field(..., pattern=r"^[A-Za-z0-9._-]{1,64}$", description="清单版本号")
    image_digests: list[str]
    error_rate: float = 0.01
    simulate_failure: bool = False
    build_delay: Optional[float] = Field(
        None,
        ge=0,
        description="本次构建的延迟秒数；缺省用服务端 BLOOM_BUILD_DELAY（演示/测试用）",
    )


class BloomState(BaseModel):
    state: Literal["not_ready", "building", "ready", "failed"]
    version: Optional[str] = None
    error: Optional[str] = None
    num_bits: Optional[int] = None
    num_hashes: Optional[int] = None
    item_count: Optional[int] = None
    persistent_path: Optional[str] = None
    digest_fingerprint: Optional[str] = Field(
        None,
        description="构建该过滤器所用摘要集合的规范指纹（去重排序后哈希；换序/重复不改变）",
    )
    verified: bool = Field(
        False,
        description="过滤器是否已绑定到可核实的摘要集合（旧盘文件无指纹时恒为 False）",
    )


class ShardQueryRequest(BaseModel):
    version: str
    image_digests: list[str]
    use_bloom: bool = True


class LogRow(BaseModel):
    timestamp: str
    client_ip: str
    image_digest: str
    image_ref: str
    status: str
    bytes_sent: int


class ShardQueryResponse(BaseModel):
    shard_id: str
    version: str
    mode: Literal["bloom", "full"]
    bloom_state: Literal["not_ready", "building", "ready", "failed"]
    bloom_verified: bool = False
    bloom_fingerprint: Optional[str] = None
    rows_scanned: int
    rows_returned: int
    bloom_candidates: int
    rows: list[LogRow]


# ---------------- 协调端 ----------------

class CoordinatedQueryRequest(BaseModel):
    version: Optional[str] = Field(
        None,
        description="固定清单版本；缺省时在查询开始时锁定注册表当前版本",
    )


class ShardResult(BaseModel):
    shard_id: str
    mode: Literal["bloom", "full"]
    bloom_state: str
    bloom_verified: bool = False
    rows_scanned: int
    rows_returned: int
    bloom_candidates: int
    rows: list[LogRow]
    error: Optional[str] = None


class CoordinatedQueryResponse(BaseModel):
    query_id: str
    version: str
    digest_count: int
    image_digests: list[str]
    status: Literal["completed", "partial", "failed"]
    total_rows_returned: int
    total_rows_scanned: int
    shards: list[ShardResult]
    matched_rows: list[dict]
    notes: list[str] = []


class ShardHealth(BaseModel):
    shard_id: str
    base_url: str
    reachable: bool
    rows_loaded: Optional[int] = None
    detail: Optional[str] = None

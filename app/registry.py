"""清单注册表服务。

职责：
- 保存每个版本的待下线镜像摘要清单（不可变，重复提交冲突报错）；
- 维护“当前版本”指针，供协调端在查询开始时固定版本；
- 支持途中换版（activate 新版本），已开始的查询仍按原版本执行。
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException

from .schemas import CurrentVersion, ManifestInfo, ManifestSubmit

DATA_DIR = Path(os.environ.get("REGISTRY_DATA_DIR", "/data/registry"))
POINTER_FILE = "CURRENT"


def _manifest_path(version: str) -> Path:
    # version 已由 pydantic 限制字符集，杜绝路径穿越
    return DATA_DIR / f"manifest-{version}.json"


@asynccontextmanager
async def lifespan(app: FastAPI):
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    yield


def create_app() -> FastAPI:
    app = FastAPI(title="镜像清单注册表", version="1.0.0", lifespan=lifespan)

    @app.get("/health")
    def health():
        current = None
        p = DATA_DIR / POINTER_FILE
        if p.exists():
            current = p.read_text(encoding="utf-8").strip()
        return {
            "service": "registry",
            "status": "ok",
            "data_dir": str(DATA_DIR),
            "current_version": current,
        }

    @app.post("/manifests", response_model=ManifestInfo, status_code=201)
    def submit_manifest(body: ManifestSubmit):
        path = _manifest_path(body.version)
        if path.exists():
            raise HTTPException(status_code=409, detail=f"版本 {body.version} 已存在，清单不可变")
        digests = list(dict.fromkeys(body.image_digests))  # 去重保序
        info = ManifestInfo(
            version=body.version,
            image_digests=digests,
            digest_count=len(digests),
        )
        # 先写临时文件再原子改名，避免读到半成品
        tmp = path.with_suffix(".tmp")
        tmp.write_text(info.model_dump_json(indent=2), encoding="utf-8")
        os.replace(tmp, path)
        if body.activate:
            ptr = DATA_DIR / POINTER_FILE
            ptr_tmp = ptr.with_suffix(".tmp")
            ptr_tmp.write_text(body.version, encoding="utf-8")
            os.replace(ptr_tmp, ptr)
        return info

    @app.get("/manifests", response_model=list[ManifestInfo])
    def list_manifests():
        result = []
        for p in sorted(DATA_DIR.glob("manifest-*.json")):
            result.append(ManifestInfo.model_validate_json(p.read_text(encoding="utf-8")))
        return result

    @app.get("/manifests/current", response_model=ManifestInfo)
    def get_current_manifest():
        ptr = DATA_DIR / POINTER_FILE
        if not ptr.exists():
            raise HTTPException(status_code=404, detail="尚无当前清单版本")
        version = ptr.read_text(encoding="utf-8").strip()
        return get_manifest(version)

    @app.get("/manifests/{version}", response_model=ManifestInfo)
    def get_manifest(version: str):
        path = _manifest_path(version)
        if not path.exists():
            raise HTTPException(status_code=404, detail=f"清单版本 {version} 不存在")
        return ManifestInfo.model_validate_json(path.read_text(encoding="utf-8"))

    @app.post("/manifests/{version}/activate", response_model=CurrentVersion)
    def activate_manifest(version: str):
        path = _manifest_path(version)
        if not path.exists():
            raise HTTPException(status_code=404, detail=f"清单版本 {version} 不存在")
        ptr = DATA_DIR / POINTER_FILE
        ptr_tmp = ptr.with_suffix(".tmp")
        ptr_tmp.write_text(version, encoding="utf-8")
        os.replace(ptr_tmp, ptr)
        return CurrentVersion(current_version=version)

    @app.get("/current-version", response_model=CurrentVersion)
    def current_version():
        ptr = DATA_DIR / POINTER_FILE
        if not ptr.exists():
            raise HTTPException(status_code=404, detail="尚无当前清单版本")
        return CurrentVersion(current_version=ptr.read_text(encoding="utf-8").strip())

    return app


app = create_app()

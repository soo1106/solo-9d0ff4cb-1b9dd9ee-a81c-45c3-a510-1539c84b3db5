"""三服务 in-process 测试栈。

用 httpx ASGITransport + 路由 transport 把容器间 HTTP 调用搬进同一进程：
- registry/shard/coordinator 各自独立 ASGI app；
- 两个分片用独立模块对象加载，隔离各自的全局状态与环境变量；
- 临时目录隔离数据，不依赖 Docker；
- 同步测试通过 asyncio.run + run_with_stack 在单次事件循环内跑完，
  分片的 BackgroundTasks（延迟建过滤器）也在同一循环里完成。
"""
import asyncio
import contextlib
import importlib.util
import os
import sys
import types
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts.generate_data import generate as generate_data  # noqa: E402


class RoutingTransport(httpx.AsyncBaseTransport):
    """按 base URL 把请求分发到对应 ASGITransport。"""

    def __init__(self, routes: dict[str, httpx.ASGITransport]):
        self._routes = routes

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        base = f"{request.url.scheme}://{request.url.host}:{request.url.port}"
        transport = self._routes.get(base)
        if transport is None:
            return httpx.Response(502, content=b"unknown route")
        return await transport.handle_async_request(request)


def _load_shard_module(name: str, env: dict) -> types.ModuleType:
    for k, v in env.items():
        os.environ[k] = v
    spec = importlib.util.spec_from_file_location(
        name, ROOT / "app" / "shard.py", submodule_search_locations=[]
    )
    module = importlib.util.module_from_spec(spec)
    # 包上下文设为 app，保证相对导入 .bloom / .schemas 可用
    module.__package__ = "app"
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="session")
def stack(tmp_path_factory):
    data_dir = tmp_path_factory.mktemp("demo-data")
    generate_data(data_dir)

    os.environ["REGISTRY_DATA_DIR"] = str(data_dir / "registry")
    from app import registry as registry_mod
    from app import coordinator as coordinator_mod

    shard1 = _load_shard_module(
        "shard_dc1",
        {
            "SHARD_ID": "dc-1",
            "SHARD_LOG_PATH": str(data_dir / "logs" / "dc-1.log.jsonl"),
            "BLOOM_DIR": str(data_dir / "bloom"),
            "BLOOM_BUILD_DELAY": "0.3",
        },
    )
    shard2 = _load_shard_module(
        "shard_dc2",
        {
            "SHARD_ID": "dc-2",
            "SHARD_LOG_PATH": str(data_dir / "logs" / "dc-2.log.jsonl"),
            "BLOOM_DIR": str(data_dir / "bloom"),
            "BLOOM_BUILD_DELAY": "0.3",
        },
    )

    routes = {
        "http://registry:8000": httpx.ASGITransport(app=registry_mod.app),
        "http://shard-dc1:8010": httpx.ASGITransport(app=shard1.app),
        "http://shard-dc2:8011": httpx.ASGITransport(app=shard2.app),
    }
    routing = RoutingTransport(routes)

    coordinator_mod.REGISTRY_URL = "http://registry:8000"
    coordinator_mod.SHARD_URLS = ["http://shard-dc1:8010", "http://shard-dc2:8011"]
    coordinator_mod.SHARD_IDS = ["dc-1", "dc-2"]
    coordinator_mod._override_transport = routing
    routes["http://coordinator:8020"] = httpx.ASGITransport(app=coordinator_mod.app)

    @contextlib.asynccontextmanager
    async def lifespan_stack():
        async with registry_mod.app.router.lifespan_context(registry_mod.app):
            async with shard1.app.router.lifespan_context(shard1.app):
                async with shard2.app.router.lifespan_context(shard2.app):
                    async with coordinator_mod.app.router.lifespan_context(coordinator_mod.app):
                        yield

    return {
        "routes": routes,
        "routing": routing,
        "data_dir": data_dir,
        "registry_mod": registry_mod,
        "coordinator_mod": coordinator_mod,
        "shards": {"dc-1": shard1, "dc-2": shard2},
        "lifespan_stack": lifespan_stack,
    }


def run(stack, coro):
    """在完整服务 lifespan 上下文内运行一个协程。"""

    async def _runner():
        async with stack["lifespan_stack"]():
            return await coro

    return asyncio.run(_runner())


async def areq(stack, base: str, method: str, path: str, json_body=None) -> httpx.Response:
    transport = stack["routing"] if base.startswith("http://") else None
    async with httpx.AsyncClient(transport=transport) as client:
        return await client.request(method, base + path, json=json_body)


def req(stack, base, method, path, json_body=None):
    return run(stack, areq(stack, base, method, path, json_body))

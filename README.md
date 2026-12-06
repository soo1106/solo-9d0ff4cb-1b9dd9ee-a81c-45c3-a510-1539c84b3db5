# 镜像下线客户端拉取查询系统

镜像下线前，发布工程师需要从各机房的镜像拉取日志中找出**仍在拉取待下线镜像的客户端**。
本系统用 FastAPI 实现一个查询协调端，两个机房的日志分片各由一个本地分片服务提供。

## 架构

```
                         ┌──────────────────────────┐
                         │  registry 清单注册表:8000 │  版本化清单 + 当前版本指针
                         └──────────────┬───────────┘
                                        │ 查询开始时固定版本（拉取整份摘要）
┌──────────────┐    并发扇出     ┌──────┴───────────────────────┐
│ coordinator  │ ──────────────▶ │ shard-dc1:8010 / shard-dc2:8011 │
│ 协调端 :8020 │ ◀────────────── │ 各持一份日志分片 + 同版布隆过滤器 │
└──────────────┘   候选行+统计   └────────────────────────────────┘
        │
        └── 按原清单精确匹配，剔除布隆误判，输出命中日志与各分片实际回传行数
```

关键语义（与需求逐条对应）：

1. **提交待下线镜像摘要清单**：`POST /manifests`，清单按版本不可变存储，重复提交返回 409。
2. **查询开始时固定版本**：协调端在查询开始瞬间从注册表取当前版本（或用请求里显式指定的版本），
   拿到该版本完整摘要后再扇出；**途中换版不影响本次查询**，已开始的查询始终按原版查完。
3. **同版布隆过滤器先筛再回传**：分片按 `(分片, 清单版本)` 维度构建布隆过滤器，并把
   构建所用摘要集合的**规范指纹**（去重、排序后哈希，换序/重复视为同一集合）写入 sidecar。
   只有 ready **且指纹与本次清单集合一致**时才先筛回传；`not_ready / building / failed /
   指纹不可核实 / 集合与本次清单不一致` 一律**全量扫描回传，保证不漏**。
4. **协调端精确匹配**：分片（尤其 bloom 模式可能有误判候选）回传后，协调端用原清单集合做
   精确匹配，最终命中行 100% 属于原清单，并记录剔除的误判行数。
5. **返回命中日志和各分片实际回传行数**：每个分片返回 `rows_scanned / rows_returned / mode / bloom_state`。
6. **过滤器延迟/失败可演示**：构建是后台任务，延迟由 `BLOOM_BUILD_DELAY` 控制，
   `simulate_failure: true` 可模拟构建失败。
7. **补建与错配安全**：同一版本号下，只有“已就绪且集合一致”的重复提交才返回 409。
   `failed`、旧盘不可核实、正在构建另一份集合、或已有另一份集合的过滤器时，提交正确清单
   一律受理（202）。每次构建带 `build_id`，后受理的构建为准，**先受理但晚完成的错配构建
   不会覆盖正确过滤器**。
8. **重启恢复**：只有 sidecar 带摘要集合指纹（且位图校验和匹配）的过滤器才在重启后恢复 ready；
   旧盘文件没有指纹，不予采信，查询走全量，可重新提交该版清单补建。构建失败会清掉该槽位
   落盘文件，避免重启后恢复成错配/半成品过滤器。

## 目录

```
app/
  bloom.py        零依赖位数组布隆过滤器（双哈希、自动定参、原子落盘/恢复）
  schemas.py      Pydantic 请求/响应模型
  registry.py     清单注册表服务
  shard.py        日志分片服务（布隆构建、全量兜底、查询）
  coordinator.py  查询协调端（版本固定、并发扇出、精确匹配）
scripts/
  generate_data.py 确定性造数：v1/v2 两版清单 + 两机房各 1500 行日志
  demo.py         端到端演示（6 个场景，仅用标准库）
  demo_rebuild.py 补建布隆过滤器 + 重启前后查询演示（5 个场景，仅用标准库）
  run_local.sh    无 Docker 时的本地启停脚本（支持 restart dc-1|dc-2 模拟分片重启）
tests/            19 项测试（布隆单测 + 三服务 in-process 集成测试 + 补建/重启回归）
docker-compose.yml
Dockerfile        三服务共用镜像，command 区分入口
```

## 用 Docker Compose 启动

```bash
docker compose up -d --build
docker compose ps          # data-init 完成后四个服务健康
# 演示脚本默认连 compose 暴露的宿主机端口
python3 scripts/demo.py
# 补建过滤器 / 分片重启前后查询演示（重启用 compose restart shard-dc1）
python3 scripts/demo_rebuild.py
# 交互式文档
open http://localhost:8020/docs
```

> 说明：`demo_rebuild.py` 默认用 `docker compose restart shard-dc1` 做重启演示；
> 无 Docker 时可用 `RESTART_CMD_DC1="$PWD/scripts/run_local.sh restart dc-1"` 覆盖。
> 若需清空历史过滤器重新演示，先执行 `docker compose down -v`（`demo-data` 卷会保留
> `/data/bloom`，`data-init` 只重建清单与日志）。

端口：registry `8000`、shard-dc1 `8010`、shard-dc2 `8012`（容器内 8011）、coordinator `8020`。

无 Docker 时（本机自测方式）：

```bash
BLOOM_BUILD_DELAY=3 ./scripts/run_local.sh start
SHARD2_URL=http://localhost:8011 python3 scripts/demo.py
SHARD2_URL=http://localhost:8011 RESTART_CMD_DC1="$PWD/scripts/run_local.sh restart dc-1" \
  python3 scripts/demo_rebuild.py
./scripts/run_local.sh stop
```

## 演示“过滤器延迟构建”的 API 用法

### 1. 过滤器未就绪时查询 —— 自动全量，不漏数据

```bash
curl -s -X POST http://localhost:8020/queries \
  -H 'Content-Type: application/json' -d '{}' | jq '{version, total_rows_returned, shards: [.shards[]|{shard_id,mode,bloom_state,rows_returned}]}'
# => 两个分片 mode=full, bloom_state=not_ready，各回传 1500 行
```

### 2. 触发延迟构建（后台任务，BLOOM_BUILD_DELAY 秒内状态为 building）

```bash
DIGESTS=$(curl -s http://localhost:8000/manifests/current | jq '.image_digests')
for port in 8010 8012; do
  curl -s -X POST http://localhost:$port/bloom/filters \
    -H 'Content-Type: application/json' \
    -d "{\"version\":\"v1\",\"image_digests\":$DIGESTS}"
done
# 构建期间立即查询 => 分片 bloom_state=building，仍自动走 full
curl http://localhost:8010/bloom/filters/v1     # 轮询直到 state=ready
```

### 3. ready 后再查 —— bloom 先筛，回传量大幅下降，命中结果与全量一致

```bash
curl -s -X POST http://localhost:8020/queries -H 'Content-Type: application/json' -d '{}' | jq '.'
# 实测：回传 3000 行 -> 1261 行；协调端剔除 7 行布隆误判后，命中 1254 行，与全量模式完全一致
```

### 4. 途中换版，查询按固定版本执行

```bash
curl -s -X POST http://localhost:8000/manifests/v2/activate -d ''
curl -s -X POST http://localhost:8020/queries -H 'Content-Type: application/json' -d '{}' | jq '.version'          # => v2
curl -s -X POST http://localhost:8020/queries -H 'Content-Type: application/json' -d '{"version":"v1"}' | jq '.version'  # => v1 原版查完
```

### 5. 补建错配清单后的更正 —— 旧过滤器不得误筛，正确清单必须受理

```bash
# 错配：用 v1 版本号提交 v2 的摘要
curl -s -X POST http://localhost:8010/bloom/filters -H 'Content-Type: application/json' \
  -d "{\"version\":\"v1\",\"image_digests\":$(curl -s http://localhost:8000/manifests/v2 | jq '.image_digests')}"
curl http://localhost:8010/bloom/filters/v1   # ready，digest_fingerprint 是 v2 的集合
curl -s -X POST http://localhost:8020/queries -H 'Content-Type: application/json' -d '{"version":"v1"}' \
  | jq '.shards[] | {shard_id,mode,bloom_state,rows_returned}'
# => dc-1 识别集合不一致改为 full，命中数与全量参考一致（不会漏掉仍在拉 v1 镜像的客户端）
# 更正：提交正确 v1 清单（202，不 409）
curl -s -X POST http://localhost:8010/bloom/filters -H 'Content-Type: application/json' \
  -d "{\"version\":\"v1\",\"image_digests\":$(curl -s http://localhost:8000/manifests/v1 | jq '.image_digests')}"
# 就绪后再查 => dc-1 走 bloom，命中与全量参考完全一致
```

### 6. 模拟构建失败 —— 状态 failed，查询自动降级全量

```bash
curl -s -X POST http://localhost:8010/bloom/filters -H 'Content-Type: application/json' \
  -d "{\"version\":\"v2\",\"image_digests\":$DIGESTS,\"simulate_failure\":true}"
curl http://localhost:8010/bloom/filters/v2     # => state=failed, error 含失败原因
```

## API 一览

| 服务 | 方法/路径 | 说明 |
| --- | --- | --- |
| registry | `POST /manifests` | 提交版本化清单（不可变，409 冲突） |
| registry | `GET /manifests/current`、`GET /manifests/{version}` | 取清单 |
| registry | `POST /manifests/{version}/activate` | 切换当前版本 |
| registry | `GET /current-version` | 当前版本指针 |
| shard | `POST /bloom/filters` | 后台构建某版本过滤器（支持 `simulate_failure`、`build_delay`；集合一致的已就绪重复提交 409，其余受理 202） |
| shard | `GET /bloom/filters/{version}` | 构建状态：not_ready/building/ready/failed，含 `digest_fingerprint`、`verified` |
| shard | `POST /query` | 分片查询：ready 且摘要集合指纹与本次清单一致走 bloom，否则全量 |
| coordinator | `POST /queries` | 发起协调查询（可带 `version` 固定版本） |
| coordinator | `GET /queries/{id}`、`GET /queries` | 任务回查（内存存储） |
| 全部 | `GET /health`、`GET /docs` | 健康检查 / OpenAPI |

## 自测

```bash
pip install -r requirements.txt
pytest                      # 19 项：布隆正确性/持久化 + 全链路集成 + 补建/重启回归
python3 scripts/demo.py     # 真实 HTTP 端到端演示（需先起服务）
python3 scripts/demo_rebuild.py  # 补建 + 分片重启前后查询（需先起服务）
```

## 设计说明与余项

- 布隆过滤器零第三方依赖（sha256 双哈希），按 n/p 自动计算位数与哈希数；位图 + 元数据
  原子落盘（含位图校验和与摘要集合指纹），分片重启只在可核实时恢复 ready；损坏或旧盘
  不可核实的文件不阻断启动，退回 not_ready / 全量，可重新提交清单补建。
- 分片仍以 `(分片, 版本号)` 管理过滤器槽位：同版另一份集合的补建会替换槽位，旧落盘文件在
  新构建失败时清除；协调端每次查询仍按固定清单做精确匹配，是最终兜底。
- 协调端任务记录为进程内内存存储，重启清空；生产可换 Redis/数据库。
- 当前全量模式分片回传全部分片行由协调端精确匹配，数据量大时可下沉为分片侧精确匹配后只回传命中行
  （保留 bloom 误判统计字段即可），本次按“协调端按原清单精确匹配”的要求实现。
- 鉴权、TLS、分页/限流未纳入本演示范围。

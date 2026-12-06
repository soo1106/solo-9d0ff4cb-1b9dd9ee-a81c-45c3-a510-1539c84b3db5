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
3. **同版布隆过滤器先筛再回传**：分片按 `(分片, 清单版本)` 维度构建布隆过滤器。
   ready 时只把布隆候选行回传；`not_ready / building / failed` 一律**全量扫描回传，保证不漏**。
4. **协调端精确匹配**：分片（尤其 bloom 模式可能有误判候选）回传后，协调端用原清单集合做
   精确匹配，最终命中行 100% 属于原清单，并记录剔除的误判行数。
5. **返回命中日志和各分片实际回传行数**：每个分片返回 `rows_scanned / rows_returned / mode / bloom_state`。
6. **过滤器延迟/失败可演示**：构建是后台任务，延迟由 `BLOOM_BUILD_DELAY` 控制，
   `simulate_failure: true` 可模拟构建失败。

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
  run_local.sh    无 Docker 时的本地启停脚本
tests/            12 项测试（布隆单测 + 三服务 in-process 集成测试）
docker-compose.yml
Dockerfile        三服务共用镜像，command 区分入口
```

## 用 Docker Compose 启动

```bash
docker compose up -d --build
docker compose ps          # data-init 完成后四个服务健康
# 演示脚本默认连 compose 暴露的宿主机端口
python3 scripts/demo.py
# 交互式文档
open http://localhost:8020/docs
```

端口：registry `8000`、shard-dc1 `8010`、shard-dc2 `8012`（容器内 8011）、coordinator `8020`。

无 Docker 时（本机自测方式）：

```bash
BLOOM_BUILD_DELAY=3 ./scripts/run_local.sh start
SHARD2_URL=http://localhost:8011 python3 scripts/demo.py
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

### 5. 模拟构建失败 —— 状态 failed，查询自动降级全量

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
| shard | `POST /bloom/filters` | 后台构建某版本过滤器（支持 `simulate_failure`） |
| shard | `GET /bloom/filters/{version}` | 构建状态：not_ready/building/ready/failed |
| shard | `POST /query` | 分片查询，ready 走 bloom，否则全量 |
| coordinator | `POST /queries` | 发起协调查询（可带 `version` 固定版本） |
| coordinator | `GET /queries/{id}`、`GET /queries` | 任务回查（内存存储） |
| 全部 | `GET /health`、`GET /docs` | 健康检查 / OpenAPI |

## 自测

```bash
pip install -r requirements.txt
pytest                      # 12 项：布隆正确性/持久化 + 全链路集成
python3 scripts/demo.py     # 真实 HTTP 端到端演示（需先起服务）
```

## 设计说明与余项

- 布隆过滤器零第三方依赖（sha256 双哈希），按 n/p 自动计算位数与哈希数；位图 + 元数据
  原子落盘，分片重启自动恢复 ready；损坏文件不阻断启动，退回 not_ready 可重建。
- 协调端任务记录为进程内内存存储，重启清空；生产可换 Redis/数据库。
- 当前全量模式分片回传全部分片行由协调端精确匹配，数据量大时可下沉为分片侧精确匹配后只回传命中行
  （保留 bloom 误判统计字段即可），本次按“协调端按原清单精确匹配”的要求实现。
- 鉴权、TLS、分页/限流未纳入本演示范围。

#!/usr/bin/env python3
"""生成演示数据：两版待下线清单 + 两个机房的拉取日志分片。

输出（默认 /data）：
  registry/manifest-v1.json、manifest-v2.json、CURRENT（初始指向 v1）
  logs/dc-1.log.jsonl、logs/dc-2.log.jsonl

确定性：固定随机种子，重复运行生成同样的数据（先清空再写）。
"""
from __future__ import annotations

import argparse
import json
import os
import random
from datetime import datetime, timedelta
from pathlib import Path

SEED = 20261206
V1_SIZE = 40
V2_SIZE = 40
V2_OVERLAP = 15          # v2 与 v1 重叠的摘要数，便于演示换版
NOISE_POOL = 120         # 不在任何清单里的“噪音”摘要
ROWS_PER_SHARD = 1500
HIT_RATIO = 0.6          # 日志中命中清单摘要的比例（v1/v2 各半）
START_TIME = datetime(2026, 12, 1, 0, 0, 0)

CLIENTS = [f"10.{a}.{b}.{c}" for a in range(1, 5) for b in range(0, 4) for c in range(2, 10)]
STATUSES = ["200", "200", "200", "200", "304", "403", "429"]


def _digest(rng: random.Random, n: int) -> list[str]:
    seen = set()
    out = []
    while len(out) < n:
        d = "sha256:" + "".join(rng.choice("0123456789abcdef") for _ in range(64))
        if d not in seen:
            seen.add(d)
            out.append(d)
    return out


def generate(data_dir: Path) -> None:
    rng = random.Random(SEED)
    registry_dir = data_dir / "registry"
    logs_dir = data_dir / "logs"
    registry_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)

    v1 = _digest(rng, V1_SIZE)
    v2_overlap = rng.sample(v1, V2_OVERLAP)
    v2_new = [d for d in _digest(rng, V2_SIZE)]
    v2 = v2_overlap + v2_new[: V2_SIZE - V2_OVERLAP]
    noise = [d for d in _digest(rng, NOISE_POOL) if d not in set(v1) | set(v2)]

    for version, digests in (("v1", v1), ("v2", v2)):
        path = registry_dir / f"manifest-{version}.json"
        tmp = path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(
                {"version": version, "image_digests": digests, "digest_count": len(digests)},
                indent=2,
            ),
            encoding="utf-8",
        )
        os.replace(tmp, path)
    pointer = registry_dir / "CURRENT"
    pointer_tmp = pointer.with_suffix(".tmp")
    pointer_tmp.write_text("v1", encoding="utf-8")
    os.replace(pointer_tmp, pointer)

    pool_v1, pool_v2, pool_noise = list(v1), list(v2), list(noise)
    for shard_no, shard in enumerate(("dc-1", "dc-2"), start=1):
        lines = []
        ts = START_TIME + timedelta(hours=shard_no)
        for i in range(ROWS_PER_SHARD):
            roll = rng.random()
            if roll < HIT_RATIO / 2:
                digest = rng.choice(pool_v1)
            elif roll < HIT_RATIO:
                digest = rng.choice(pool_v2)
            else:
                digest = rng.choice(pool_noise)
            ts += timedelta(seconds=rng.randint(5, 90))
            row = {
                "timestamp": ts.isoformat(),
                "client_ip": rng.choice(CLIENTS),
                "image_digest": digest,
                "image_ref": f"registry.local/offline/{rng.randint(1, 200)}:{rng.choice(['v1', 'v2', 'latest'])}",
                "status": rng.choice(STATUSES),
                "bytes_sent": rng.randint(1_000_000, 500_000_000),
            }
            lines.append(json.dumps(row, ensure_ascii=False))
        path = logs_dir / f"{shard}.log.jsonl"
        tmp = path.with_suffix(".tmp")
        tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
        os.replace(tmp, path)

    print(
        json.dumps(
            {
                "data_dir": str(data_dir),
                "manifests": {
                    "v1": len(v1),
                    "v2": len(v2),
                    "v2_overlap_with_v1": V2_OVERLAP,
                },
                "noise_digests": len(noise),
                "shards": {s: ROWS_PER_SHARD for s in ("dc-1", "dc-2")},
            },
            ensure_ascii=False,
            indent=2,
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="生成镜像下线演示数据")
    parser.add_argument("--data-dir", default=os.environ.get("DEMO_DATA_DIR", "/data"))
    args = parser.parse_args()
    generate(Path(args.data_dir))


if __name__ == "__main__":
    main()

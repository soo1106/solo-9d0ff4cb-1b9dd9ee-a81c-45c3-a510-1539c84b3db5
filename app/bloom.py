"""位数组布隆过滤器。

- 双哈希（double hashing）派生 k 个哈希位，底层哈希为 sha256，无第三方依赖；
- 支持按期望元素量 n 与误判率 p 自动计算位数 m 和哈希数 k；
- 支持原子落盘/加载，分片重启后可直接恢复 ready 状态；
- 只可能有误判（false positive），不会漏判（false negative）。
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path


@dataclass
class BloomFilter:
    num_bits: int
    num_hashes: int
    bits: bytearray
    salt: bytes = b""

    @classmethod
    def build(cls, items, error_rate: float = 0.01, salt: bytes = b"") -> "BloomFilter":
        n = len(items)
        if n == 0:
            # 空清单也给一个合法过滤器，contains 恒为 False
            num_bits, num_hashes = 64, 3
        else:
            p = min(max(error_rate, 1e-6), 0.5)
            num_bits = max(8, math.ceil(-n * math.log(p) / (math.log(2) ** 2)))
            num_hashes = max(1, round((num_bits / n) * math.log(2)))
        bf = cls(
            num_bits=num_bits,
            num_hashes=num_hashes,
            bits=bytearray((num_bits + 7) // 8),
            salt=salt,
        )
        for item in items:
            bf.add(item)
        return bf

    def _positions(self, item: bytes):
        h1 = int.from_bytes(
            hashlib.sha256(self.salt + b"\x01" + item).digest()[:8], "big"
        )
        # 强制为奇数，降低双哈希序列提前循环的概率
        h2 = (
            int.from_bytes(
                hashlib.sha256(self.salt + b"\x02" + item).digest()[:8], "big"
            )
            | 1
        )
        for i in range(self.num_hashes):
            yield (h1 + i * h2) % self.num_bits

    def add(self, item) -> None:
        if isinstance(item, str):
            item = item.encode("utf-8")
        for pos in self._positions(item):
            self.bits[pos >> 3] |= 1 << (pos & 7)

    def contains(self, item) -> bool:
        if isinstance(item, str):
            item = item.encode("utf-8")
        return all(
            (self.bits[pos >> 3] >> (pos & 7)) & 1 for pos in self._positions(item)
        )

    # ---- 持久化（位图 + 元数据 sidecar，临时文件写完后原子 rename）----

    def save(self, path: str | os.PathLike) -> None:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        meta = {
            "num_bits": self.num_bits,
            "num_hashes": self.num_hashes,
            "salt": self.salt.hex(),
        }
        tmp_bit = tempfile.NamedTemporaryFile(
            dir=path.parent, prefix=path.name + ".", suffix=".tmp", delete=False
        )
        tmp_meta = None
        try:
            tmp_bit.write(bytes(self.bits))
            tmp_bit.flush()
            os.fsync(tmp_bit.fileno())
            tmp_bit.close()
            meta_path = Path(str(path) + ".meta.json")
            tmp_meta = tempfile.NamedTemporaryFile(
                dir=path.parent,
                prefix=meta_path.name + ".",
                suffix=".tmp",
                delete=False,
                mode="w",
            )
            json.dump(meta, tmp_meta)
            tmp_meta.flush()
            os.fsync(tmp_meta.fileno())
            tmp_meta.close()
            os.replace(tmp_bit.name, path)
            os.replace(tmp_meta.name, meta_path)
        except BaseException:
            for p in (getattr(tmp_bit, "name", None), getattr(tmp_meta, "name", None)):
                if p and os.path.exists(p):
                    os.unlink(p)
            raise

    @classmethod
    def load(cls, path: str | os.PathLike) -> "BloomFilter":
        path = Path(path)
        with open(str(path) + ".meta.json", "r", encoding="utf-8") as f:
            meta = json.load(f)
        with open(path, "rb") as f:
            data = f.read()
        return cls.from_bytes(
            data,
            num_bits=int(meta["num_bits"]),
            num_hashes=int(meta["num_hashes"]),
            salt=bytes.fromhex(meta.get("salt", "")),
        )

    @classmethod
    def from_bytes(cls, data: bytes, num_bits: int, num_hashes: int, salt: bytes = b""):
        expected = (num_bits + 7) // 8
        if len(data) != expected:
            raise ValueError(
                f"bloom 位图长度不符: 期望 {expected} 字节, 实际 {len(data)}"
            )
        return cls(num_bits=num_bits, num_hashes=num_hashes, bits=bytearray(data), salt=salt)

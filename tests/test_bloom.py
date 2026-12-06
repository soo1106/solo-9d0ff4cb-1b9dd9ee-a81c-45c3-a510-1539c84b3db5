"""布隆过滤器单元测试。"""
import pytest

from app.bloom import BloomFilter


def test_no_false_negatives():
    items = {f"sha256:{i:064d}" for i in range(500)}
    bf = BloomFilter.build(items, error_rate=0.01)
    for item in items:
        assert bf.contains(item)


def test_false_positive_rate_bounded():
    items = {f"sha256:{i:064d}" for i in range(1000)}
    bf = BloomFilter.build(items, error_rate=0.01)
    probes = [f"sha256:9{x:063d}" for x in range(2000)]
    fp = sum(bf.contains(p) for p in probes)
    # 1% 目标，留足统计余量
    assert fp / len(probes) < 0.05


def test_empty_filter_rejects_everything():
    bf = BloomFilter.build([], error_rate=0.01)
    assert not bf.contains("sha256:anything")
    assert bf.num_hashes >= 1


def test_persistence_roundtrip(tmp_path):
    items = {f"sha256:{i:064d}" for i in range(100)}
    bf = BloomFilter.build(items, error_rate=0.02, salt=b"v1")
    path = tmp_path / "v1.bloom"
    bf.save(path)
    assert path.exists()
    assert (tmp_path / "v1.bloom.meta.json").exists()
    restored = BloomFilter.load(path)
    assert restored.num_bits == bf.num_bits
    assert restored.num_hashes == bf.num_hashes
    for item in items:
        assert restored.contains(item)


def test_load_rejects_corrupt_length(tmp_path):
    items = ["sha256:" + "a" * 64]
    bf = BloomFilter.build(items, error_rate=0.01)
    path = tmp_path / "x.bloom"
    bf.save(path)
    import json

    meta_path = tmp_path / "x.bloom.meta.json"
    meta = json.loads(meta_path.read_text())
    meta["num_bits"] = meta["num_bits"] + 64  # 元数据与位图长度不一致
    meta_path.write_text(json.dumps(meta))
    with pytest.raises(ValueError):
        BloomFilter.load(path)

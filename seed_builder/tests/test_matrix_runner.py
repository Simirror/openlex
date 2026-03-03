# tests/test_matrix_runner.py
"""
matrix_runner 的单元测试：
  - _pos_from_str 词性解析（包含 / 分隔）
  - _load_manual_json 从本地文件加载
  - _exec_script_generated 离线数字策略
  - _exec_manual_curation 文件缺失时进 DLQ
  - run_matrix StrictQuotaError 熔断
  - run_matrix buffer_pool 累计（非严格）
"""
import json
import textwrap
from pathlib import Path

import pytest

from seed_builder.matrix_runner import (
    BucketResult,
    MatrixRunResult,
    StrictQuotaError,
    _load_manual_json,
    _pos_from_str,
    run_matrix,
)
from seed_builder.quota_loader import BucketConfig, BucketStrategy, DomainConfig, QuotaMatrix
from seed_builder.schemas import POSEnum


# ---------------------------------------------------------------------------
# _pos_from_str
# ---------------------------------------------------------------------------
class TestPosFromStr:
    def test_simple_tag(self):
        assert _pos_from_str("NOUN") == POSEnum.NOUN

    def test_slash_separated_takes_first(self):
        assert _pos_from_str("ADP/CCONJ") == POSEnum.ADP

    def test_unknown_tag_returns_none(self):
        assert _pos_from_str("UNKNOWN_XYZ") is None


# ---------------------------------------------------------------------------
# _load_manual_json
# ---------------------------------------------------------------------------
def _make_bucket(name="test", quota=3, pos="NOUN",
                 strategy=BucketStrategy.MANUAL_CURATION,
                 fallback_file="/unused") -> BucketConfig:
    return BucketConfig(
        name=name, quota=quota, pos=pos,
        strategy=strategy, fallback_file=fallback_file,
    )


class TestLoadManualJson:
    def test_loads_json_array(self, tmp_path):
        data = [{"id": "Q1"}, {"id": "Q2"}]
        f = tmp_path / "test.json"
        f.write_text(json.dumps(data), encoding="utf-8")
        bucket = _make_bucket(fallback_file=str(f))
        concepts = _load_manual_json(f, bucket)
        assert len(concepts) == 2
        assert concepts[0].id == "Q1"

    def test_loads_jsonl(self, tmp_path):
        lines = '{"id": "Q3"}\n{"id": "Q4"}\n'
        f = tmp_path / "test.jsonl"
        f.write_text(lines, encoding="utf-8")
        bucket = _make_bucket(fallback_file=str(f))
        concepts = _load_manual_json(f, bucket)
        assert len(concepts) == 2

    def test_invalid_rows_skipped(self, tmp_path):
        """id 格式非法的条目静默跳过"""
        data = [{"id": "Q5"}, {"id": "not-valid"}]
        f = tmp_path / "test.json"
        f.write_text(json.dumps(data), encoding="utf-8")
        bucket = _make_bucket(fallback_file=str(f))
        concepts = _load_manual_json(f, bucket)
        assert len(concepts) == 1

    def test_pos_fallback_applied(self, tmp_path):
        """JSON 没有 universal_pos 时用 bucket.pos 兜底"""
        data = [{"id": "Q10"}]
        f = tmp_path / "test.json"
        f.write_text(json.dumps(data), encoding="utf-8")
        bucket = _make_bucket(pos="VERB", fallback_file=str(f))
        concepts = _load_manual_json(f, bucket)
        assert concepts[0].universal_pos == POSEnum.VERB


# ---------------------------------------------------------------------------
# 辅助：快速构造 QuotaMatrix
# ---------------------------------------------------------------------------
def _quick_matrix(buckets: list[BucketConfig], total_target: int | None = None) -> QuotaMatrix:
    t = total_target if total_target is not None else sum(b.quota for b in buckets)
    domain = DomainConfig(buckets=buckets)
    return QuotaMatrix(version="test", total_target=t, domains={"test": domain})


# ---------------------------------------------------------------------------
# run_matrix: script_generated 策略（完全离线）
# ---------------------------------------------------------------------------
class TestRunMatrixScriptGenerated:
    @pytest.mark.asyncio
    async def test_script_generated_fills_quota(self):
        bucket = BucketConfig(
            name="numbers", quota=10, pos="NUM",
            strategy=BucketStrategy.SCRIPT_GENERATED,
        )
        matrix = _quick_matrix([bucket])
        result = await run_matrix(matrix)
        assert result.total_produced >= 10
        assert result.bucket_results[0].shortfall == 0

    @pytest.mark.asyncio
    async def test_result_success_rate(self):
        bucket = BucketConfig(
            name="numbers", quota=10, pos="NUM",
            strategy=BucketStrategy.SCRIPT_GENERATED,
        )
        matrix = _quick_matrix([bucket])
        result = await run_matrix(matrix)
        assert result.success_rate == pytest.approx(1.0, abs=0.1)


# ---------------------------------------------------------------------------
# run_matrix: manual_curation 文件缺失 → DLQ，非严格模式
# ---------------------------------------------------------------------------
class TestRunMatrixManualMissing:
    @pytest.mark.asyncio
    async def test_missing_file_goes_to_dlq(self, tmp_path):
        bucket = BucketConfig(
            name="pronouns", quota=5, pos="PRON",
            strategy=BucketStrategy.MANUAL_CURATION,
            fallback_file=str(tmp_path / "nonexistent.json"),
            strict_quota=False,
        )
        matrix = _quick_matrix([bucket])
        result = await run_matrix(matrix)
        assert result.total_failed >= 1
        assert result.bucket_results[0].shortfall == 5
        assert result.buffer_pool == 5

    @pytest.mark.asyncio
    async def test_missing_file_strict_raises(self, tmp_path):
        bucket = BucketConfig(
            name="pronouns", quota=5, pos="PRON",
            strategy=BucketStrategy.MANUAL_CURATION,
            fallback_file=str(tmp_path / "nonexistent.json"),
            strict_quota=True,
        )
        matrix = _quick_matrix([bucket])
        with pytest.raises(StrictQuotaError):
            await run_matrix(matrix)


# ---------------------------------------------------------------------------
# run_matrix: manual_curation 正常加载
# ---------------------------------------------------------------------------
class TestRunMatrixManualOk:
    @pytest.mark.asyncio
    async def test_loads_from_file(self, tmp_path):
        data = [{"id": f"Q{i}"} for i in range(1, 6)]
        f = tmp_path / "seeds.json"
        f.write_text(json.dumps(data), encoding="utf-8")
        bucket = BucketConfig(
            name="manual_test", quota=5, pos="NOUN",
            strategy=BucketStrategy.MANUAL_CURATION,
            fallback_file=str(f),
        )
        matrix = _quick_matrix([bucket])
        result = await run_matrix(matrix)
        assert result.total_produced == 5
        assert result.buffer_pool == 0
        assert result.total_failed == 0


# ---------------------------------------------------------------------------
# MatrixRunResult 属性
# ---------------------------------------------------------------------------
class TestMatrixRunResult:
    def test_success_rate_zero_not_crash(self):
        r = MatrixRunResult(total_target=0, total_produced=0,
                            total_failed=0, buffer_pool=0)
        assert r.success_rate == 0.0

    def test_success_rate_full(self):
        r = MatrixRunResult(total_target=100, total_produced=100,
                            total_failed=0, buffer_pool=0)
        assert r.success_rate == 1.0

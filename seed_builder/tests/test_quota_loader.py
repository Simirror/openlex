# tests/test_quota_loader.py
"""
QuotaMatrix YAML 加载器的单元测试：
  - 正常加载验证
  - 总配额不符时抛出 ValueError
  - BucketStrategy 枚举覆盖
  - manual_curation 缺少 fallback_file 时抛出
  - resolve_fallback_path 替换 ${WORKSPACE_ROOT}
"""
import os
import textwrap
from pathlib import Path

import pytest
import yaml

from seed_builder.quota_loader import (
    BucketStrategy,
    QuotaMatrix,
    load_quota_matrix,
)

# ---------------------------------------------------------------------------
# 工具：临时写 YAML 文件
# ---------------------------------------------------------------------------
def _write_yaml(tmp_path: Path, content: str) -> Path:
    f = tmp_path / "matrix.yaml"
    f.write_text(textwrap.dedent(content), encoding="utf-8")
    return f


MINIMAL_VALID_YAML = """\
    version: "test-1"
    total_target: 10
    domains:
      core:
        buckets:
          - name: animals
            quota: 10
            pos: NOUN
            strategy: sparql_shallow
            sparql_base: "?concept wdt:P31 wd:Q729"
    """


# ---------------------------------------------------------------------------
# 正常加载
# ---------------------------------------------------------------------------
class TestLoad:
    def test_valid_matrix_loads(self, tmp_path):
        f = _write_yaml(tmp_path, MINIMAL_VALID_YAML)
        matrix = load_quota_matrix(f)
        assert matrix.version == "test-1"
        assert matrix.total_target == 10

    def test_file_not_found_raises(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            load_quota_matrix(tmp_path / "nonexistent.yaml")

    def test_all_buckets_property_flat(self, tmp_path):
        f = _write_yaml(tmp_path, MINIMAL_VALID_YAML)
        matrix = load_quota_matrix(f)
        assert len(matrix.all_buckets) == 1
        assert matrix.all_buckets[0].name == "animals"


# ---------------------------------------------------------------------------
# 总配额校验
# ---------------------------------------------------------------------------
class TestTotalValidation:
    def test_total_mismatch_raises(self, tmp_path):
        yaml_text = """\
            version: "test"
            total_target: 999
            domains:
              core:
                buckets:
                  - name: animals
                    quota: 10
                    pos: NOUN
                    strategy: sparql_shallow
                    sparql_base: "?concept wdt:P31 wd:Q729"
        """
        f = _write_yaml(tmp_path, yaml_text)
        with pytest.raises(Exception, match="配额总计不符|total_target"):
            load_quota_matrix(f)


# ---------------------------------------------------------------------------
# BucketStrategy 枚举
# ---------------------------------------------------------------------------
class TestBucketStrategy:
    @pytest.mark.parametrize("strategy_val,expected", [
        ("sparql_shallow",   BucketStrategy.SPARQL_SHALLOW),
        ("hybrid_curation",  BucketStrategy.HYBRID_CURATION),
        ("manual_curation",  BucketStrategy.MANUAL_CURATION),
        ("script_generated", BucketStrategy.SCRIPT_GENERATED),
        ("lexeme_sparql",    BucketStrategy.LEXEME_SPARQL),
    ])
    def test_strategy_enum_values(self, strategy_val, expected):
        assert BucketStrategy(strategy_val) == expected


# ---------------------------------------------------------------------------
# manual_curation 必须有 fallback_file
# ---------------------------------------------------------------------------
class TestValidatorConstraints:
    def test_manual_curation_without_fallback_raises(self, tmp_path):
        yaml_text = """\
            version: "test"
            total_target: 5
            domains:
              core:
                buckets:
                  - name: pronouns
                    quota: 5
                    pos: PRON
                    strategy: manual_curation
        """
        f = _write_yaml(tmp_path, yaml_text)
        with pytest.raises(Exception, match="fallback_file"):
            load_quota_matrix(f)

    def test_hybrid_curation_without_fallback_raises(self, tmp_path):
        yaml_text = """\
            version: "test"
            total_target: 5
            domains:
              core:
                buckets:
                  - name: verbs
                    quota: 5
                    pos: VERB
                    strategy: hybrid_curation
                    sparql_base: "?concept wdt:P31 wd:Q24905"
        """
        f = _write_yaml(tmp_path, yaml_text)
        with pytest.raises(Exception, match="fallback_file"):
            load_quota_matrix(f)


# ---------------------------------------------------------------------------
# resolve_fallback_path
# ---------------------------------------------------------------------------
class TestResolveFallbackPath:
    def test_env_var_substitution(self, tmp_path, monkeypatch):
        monkeypatch.setenv("WORKSPACE_ROOT", str(tmp_path))
        yaml_text = f"""\
            version: "test"
            total_target: 5
            domains:
              core:
                buckets:
                  - name: pronouns
                    quota: 5
                    pos: PRON
                    strategy: manual_curation
                    fallback_file: "${{WORKSPACE_ROOT}}/manual_seeds/pronouns.json"
        """
        f = _write_yaml(tmp_path, yaml_text)
        matrix = load_quota_matrix(f)
        expected = tmp_path / "manual_seeds" / "pronouns.json"
        assert matrix.all_buckets[0].resolve_fallback_path() == expected

    def test_no_fallback_returns_none(self, tmp_path):
        f = _write_yaml(tmp_path, MINIMAL_VALID_YAML)
        matrix = load_quota_matrix(f)
        assert matrix.all_buckets[0].resolve_fallback_path() is None


# ---------------------------------------------------------------------------
# lexeme_sparql 策略校验
# ---------------------------------------------------------------------------
class TestLexemeStrategy:
    def test_lexeme_sparql_without_sparql_base_raises(self, tmp_path):
        """lexeme_sparql 必须提供 sparql_base（POS 类目 Q-ID）"""
        yaml_text = """\
            version: "test"
            total_target: 5
            domains:
              verbs:
                buckets:
                  - name: verbs
                    quota: 5
                    pos: VERB
                    strategy: lexeme_sparql
        """
        f = _write_yaml(tmp_path, yaml_text)
        with pytest.raises(Exception, match="sparql_base"):
            load_quota_matrix(f)

    def test_lexeme_sparql_with_sparql_base_ok(self, tmp_path):
        """lexeme_sparql + sparql_base 合法"""
        yaml_text = """\
            version: "test"
            total_target: 5
            domains:
              verbs:
                buckets:
                  - name: verbs
                    quota: 5
                    pos: VERB
                    strategy: lexeme_sparql
                    sparql_base: "Q24905"
        """
        f = _write_yaml(tmp_path, yaml_text)
        matrix = load_quota_matrix(f)
        assert matrix.all_buckets[0].strategy == BucketStrategy.LEXEME_SPARQL

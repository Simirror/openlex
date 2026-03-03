# tests/test_wikidata_client.py
"""
build_lexeme_seeds 的单元测试：
  - 正常 (L-ID, lemma) 对 → 成功产出 MasterConceptSeed
  - 非法 ID 格式 → 进入 failed 列表
  - POS 自动映射到 POSEnum
"""
import pytest
from seed_builder.wikidata_client import build_lexeme_seeds
from seed_builder.schemas import POSEnum, SourceEnum, ConceptStatus


class TestBuildLexemeSeeds:
    def test_valid_lexeme_pair(self):
        success, failed = build_lexeme_seeds([("L15", "run")], "VERB")
        assert len(failed) == 0
        assert len(success) == 1
        seed = success[0]
        assert seed.id == "L15"
        assert seed.english_anchor == "run"
        assert seed.universal_pos == POSEnum.VERB
        assert seed.meaning_source == SourceEnum.WIKIDATA
        assert seed.curation_status == ConceptStatus.DRAFT

    def test_adjective_pos_mapping(self):
        success, _ = build_lexeme_seeds([("L100", "bright")], "ADJ")
        assert success[0].universal_pos == POSEnum.ADJ

    def test_multiple_pairs(self):
        pairs = [("L1", "go"), ("L2", "come"), ("L3", "see")]
        success, failed = build_lexeme_seeds(pairs, "VERB")
        assert len(success) == 3
        assert len(failed) == 0

    def test_invalid_lexeme_id_goes_to_failed(self):
        """非 Q/L/LEX_ 格式 ID 应触发 schema 校验失败并写入 failed"""
        success, failed = build_lexeme_seeds([("INVALID-ID!", "run")], "VERB")
        assert len(success) == 0
        assert len(failed) == 1
        assert "INVALID-ID!" in failed[0]["id"]

    def test_unknown_pos_defaults_to_none(self):
        """未知词性字符串不抛出，universal_pos 回退为 None"""
        success, failed = build_lexeme_seeds([("L999", "hmm")], "UNKNOWN_POS")
        assert len(success) == 1
        assert success[0].universal_pos is None

    def test_empty_input(self):
        success, failed = build_lexeme_seeds([], "VERB")
        assert success == []
        assert failed == []

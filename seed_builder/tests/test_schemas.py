# tests/test_schemas.py
"""
MasterConceptSeed 的单元测试：
  - ID 格式约束（Q-Node / LEX_ 占位符）
  - POSEnum 覆盖全部 16 个 UD v2 标签（X 替换 PUNCT）
  - universal_meaning ↔ meaning_source co-null 校验
  - deprecated ↔ replaced_by_id 状态机
"""
import pytest
from pydantic import ValidationError
from seed_builder.schemas import ConceptStatus, MasterConceptSeed, POSEnum, SourceEnum

# ---------------------------------------------------------------------------
# ID 格式
# ---------------------------------------------------------------------------

class TestIdFormat:
    def test_valid_qnode(self):
        c = MasterConceptSeed(id="Q144")
        assert c.id == "Q144"

    def test_valid_lex_id(self):
        c = MasterConceptSeed(id="LEX_NUM_0")
        assert c.id == "LEX_NUM_0"

    def test_valid_lexeme_id(self):
        """Wikidata Lexeme ID L-格式应被接受"""
        c = MasterConceptSeed(id="L15")
        assert c.id == "L15"

    def test_valid_lexeme_sense_id(self):
        """Wikidata Lexeme Sense ID L12-S1 格式应被接受"""
        c = MasterConceptSeed(id="L116-S1")
        assert c.id == "L116-S1"

    def test_invalid_plain_word_raises(self):
        with pytest.raises(ValidationError):
            MasterConceptSeed(id="dog")

    def test_invalid_lowercase_lex_raises(self):
        with pytest.raises(ValidationError):
            MasterConceptSeed(id="LEX_num_0")   # 小写不合法


# ---------------------------------------------------------------------------
# POSEnum 覆盖（schemas.py 实际定义了 16 个：含 X，不含 PUNCT）
# ---------------------------------------------------------------------------
UD_TAGS = [
    "NOUN","VERB","ADJ","ADV","PROPN",
    "ADP","AUX","CCONJ","SCONJ","DET",
    "NUM","PRON","PART","INTJ","SYM","X",
]

class TestPOSEnum:
    @pytest.mark.parametrize("tag", UD_TAGS)
    def test_valid_pos(self, tag):
        c = MasterConceptSeed(id="Q1", universal_pos=tag)
        assert c.universal_pos == POSEnum(tag)

    def test_invalid_pos_raises(self):
        with pytest.raises(ValidationError):
            MasterConceptSeed(id="Q1", universal_pos="NOUN123")

    def test_punct_not_in_enum(self):
        """PUNCT 未被收录（教学场景中标点不作为词汇条目）"""
        with pytest.raises(ValidationError):
            MasterConceptSeed(id="Q1", universal_pos="PUNCT")


# ---------------------------------------------------------------------------
# co-null 校验（universal_meaning ↔ meaning_source）
# ---------------------------------------------------------------------------
class TestCoNull:
    def test_both_none_ok(self):
        c = MasterConceptSeed(id="Q1")
        assert c.universal_meaning is None and c.meaning_source is None

    def test_both_set_ok(self):
        c = MasterConceptSeed(
            id="Q1",
            universal_meaning="大象",
            meaning_source=SourceEnum.WIKIDATA,
        )
        assert c.universal_meaning == "大象"

    def test_meaning_without_source_raises(self):
        with pytest.raises(ValidationError, match="空值悖论"):
            MasterConceptSeed(id="Q1", universal_meaning="大象")

    def test_source_without_meaning_raises(self):
        with pytest.raises(ValidationError, match="空值悖论"):
            MasterConceptSeed(id="Q1", meaning_source=SourceEnum.MANUAL_CURATION)


# ---------------------------------------------------------------------------
# deprecated 状态机
# ---------------------------------------------------------------------------
class TestDeprecatedStateMachine:
    def test_deprecated_requires_replaced_by(self):
        with pytest.raises(ValidationError, match="replaced_by_id"):
            MasterConceptSeed(id="Q1", curation_status=ConceptStatus.DEPRECATED)

    def test_deprecated_with_replaced_by_ok(self):
        c = MasterConceptSeed(
            id="Q1",
            curation_status=ConceptStatus.DEPRECATED,
            replaced_by_id="Q2",
        )
        assert c.replaced_by_id == "Q2"

    def test_replaced_by_without_deprecated_raises(self):
        with pytest.raises(ValidationError, match="replaced_by_id"):
            MasterConceptSeed(id="Q1", replaced_by_id="Q2")

    def test_draft_with_no_replaced_by_ok(self):
        c = MasterConceptSeed(id="Q1", curation_status=ConceptStatus.DRAFT)
        assert c.replaced_by_id is None

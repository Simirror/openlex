"""
OpenLex v3.2 - Core Pydantic Contracts Unit Tests
架构师防线测试：验证数据清洗漏斗的规则是否如期生效。
"""

import pytest
from pydantic import ValidationError
from openlex_core.models_pydantic import (
    ConceptSchema, WordSchema, SentenceWordLinkSchema, UnresolvedAlignmentSchema
)

def test_concept_schema_valid():
    """测试合法的概念模型"""
    concept = ConceptSchema(
        id="CICON_27",
        concepticon_id=27,
        gloss="DOG",
        universal_pos="NOUN"
    )
    assert concept.id == "CICON_27"

def test_concept_schema_invalid_id():
    """⚠️ 测试非法的概念 ID 格式拦截"""
    with pytest.raises(ValidationError) as exc:
        ConceptSchema(
            id="WRONG_ID_27", # 必须是 CICON_{id}
            concepticon_id=27,
            gloss="DOG",
            universal_pos="NOUN"
        )
    assert "CICON_" in str(exc.value)

def test_word_schema_langcode_normalization():
    """⚠️ 测试语言代码强制归一化拦截"""
    # 1. 合法的 ISO 639-3
    word = WordSchema(
        id=123456789,
        lang_id="eng",
        lemma="dog",
        pos="NOUN",
        source_name="Kaikki"
    )
    assert word.lang_id == "eng"

    # 2. 长度超标拦截 (如 en-US) -> 触发 Pydantic 内置 max_length 校验
    with pytest.raises(ValidationError) as exc_len:
        WordSchema(
            id=123456789,
            lang_id="en-US",
            lemma="dog",
            pos="NOUN",
            source_name="Kaikki"
        )
    assert "at most 3 characters" in str(exc_len.value)

    # 3. 格式错误拦截 (如 ENG大写) -> 触发我们的自定义 validator
    with pytest.raises(ValidationError) as exc_format:
        WordSchema(
            id=123456789,
            lang_id="ENG",
            lemma="dog",
            pos="NOUN",
            source_name="Kaikki"
        )
    assert "ISO 639-3" in str(exc_format.value)

def test_sentence_word_link_span_logic():
    """测试语境精准锚定的切片逻辑"""
    link = SentenceWordLinkSchema(
        sentence_id=1,
        word_id=100,
        span_start=0,
        span_end=5
    )
    assert link.span_end == 5

    with pytest.raises(ValidationError) as exc:
        SentenceWordLinkSchema(
            sentence_id=1,
            word_id=100,
            span_start=5,
            span_end=2 # start 大于 end，逻辑错误
        )
    assert "无效的 Span 范围" in str(exc.value)
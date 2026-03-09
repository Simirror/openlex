"""
OpenLex v3.2 - Pydantic v2 Data Forging Contracts
架构师防线：本文件定义了数据从 MongoDB 进入 PostgreSQL 之前的严苛清洗规则。
"""

import re
from typing import Optional, List, Dict, Any
from pydantic import BaseModel, Field, field_validator, model_validator, ConfigDict

class OpenLexBaseModel(BaseModel):
    model_config = ConfigDict(from_attributes=True, extra="forbid")

class ConceptSchema(OpenLexBaseModel):
    id: str = Field(..., description="概念图谱绝对主键")
    concepticon_id: int = Field(..., gt=0)
    gloss: str = Field(..., min_length=1)
    semantic_field: Optional[str] = None
    ontological_category: Optional[str] = None
    universal_pos: str = Field(..., pattern="^(NOUN|VERB|ADJ|NUM|X)$")
    definition: Optional[str] = None
    curation_status: str = "draft"
    cross_lingual_coverage: Optional[float] = None
    
    @field_validator('id')
    @classmethod
    def validate_cicon_id(cls, v: str) -> str:
        if not re.match(r'^CICON_\d+$', v):
            raise ValueError("概念 ID 必须严格遵循 'CICON_{id}' 格式")
        return v

class WordSchema(OpenLexBaseModel):
    id: int = Field(...)
    lang_id: str = Field(..., min_length=3, max_length=3)
    lemma: str = Field(..., min_length=1)
    pos: str = Field(...)
    
    # 发音与注音字段
    # ipa: IPA 宽式音标（非中文）或汉语注音符号 Bopomofo（中文）
    # romanization: 罗马字转写，中文对应拼音
    ipa: Optional[str] = None
    romanization: Optional[str] = None
    audio_url: Optional[str] = None
    
    # 词源与扩展元数据（JSON，存入 Word.traits）
    traits: Optional[Dict[str, Any]] = None
    
    source_name: str = Field(...)
    source_reference: Optional[str] = None

    @field_validator('lang_id')
    @classmethod
    def validate_iso639_3(cls, v: str) -> str:
        if not v.islower():
            raise ValueError(f"lang_id 必须严格遵循 ISO 639-3 格式（全小写），收到: '{v}'")
        return v

class WordSenseSchema(OpenLexBaseModel):
    id: int = Field(..., description="为满足高并发批量写入，必须前置计算出的主键") # 🚀 新增确定性 ID
    word_id: int = Field(...)
    concept_id: Optional[str] = None
    is_primary: bool = False

# ==========================================
# 🚀 架构师新增：词典血肉 (Definitions & Examples)
# ==========================================
class ConceptDefinitionSchema(OpenLexBaseModel):
    id: int = Field(...)
    word_sense_id: int = Field(...)
    lang_id: str = Field(...)
    definition_text: str = Field(..., min_length=1)
    source_name: str = "Kaikki"
    source_reference: Optional[str] = None

class ExampleSentenceSchema(OpenLexBaseModel):
    id: int = Field(...)
    lang_id: str = Field(...)
    text: str = Field(..., min_length=1)
    translation_text: Optional[str] = None
    source_name: str = "Kaikki"
    source_reference: Optional[str] = None

class SentenceWordLinkSchema(OpenLexBaseModel):
    sentence_id: int = Field(...)
    word_id: int = Field(...)
    span_start: int = Field(..., ge=0)
    span_end: int = Field(..., gt=0)

    @model_validator(mode='after')
    def validate_span_range(self) -> 'SentenceWordLinkSchema':
        if self.span_end <= self.span_start:
            raise ValueError(
                f"无效的 Span 范围: span_end ({self.span_end}) 必须大于 span_start ({self.span_start})"
            )
        return self

class UnresolvedAlignmentSchema(OpenLexBaseModel):
    concept_id: str = Field(...)
    lang_id: str = Field(..., min_length=3, max_length=3)
    failed_word_form: str = Field(...)
    source_reference: Optional[str] = None
    gloss: str = Field(...)
    best_score: Optional[float] = None

# ==========================================
# 🚀 架构师防线：多语言概念对齐映射表校验契约
# ==========================================
class ConcepticonRawMappingSchema(BaseModel):
    concept_id: str = Field(..., description="格式如 CICON_123")
    lang_id: str = Field(..., min_length=3, max_length=3, description="强制 ISO 639-3 格式")
    word_form: str = Field(..., min_length=1, description="翻译的词形")
    priority: int = Field(default=10, description="权重，Concepticon官方为100，Kaikki爬取为10")
    
    model_config = ConfigDict(from_attributes=True)


class WordInflectionSchema(OpenLexBaseModel):
    """
    Kaikki forms[]  WordInflection 

    ud_features: {"tags": ["past", "singular"]}  UD
    source_name: "Kaikki"
    """
    word_id: int = Field(...)
    inflected_form: str = Field(..., min_length=1)
    ud_features: Dict[str, Any] = Field(default_factory=dict)
    source_name: str = "Kaikki"
    source_reference: Optional[str] = None
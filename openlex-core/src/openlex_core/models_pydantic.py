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
    
    # 🚀 架构师新增：发音与注音字段
    ipa: Optional[str] = None
    audio_url: Optional[str] = None
    
    source_name: str = Field(...)
    source_reference: Optional[str] = None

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

class UnresolvedAlignmentSchema(OpenLexBaseModel):
    concept_id: str = Field(...)
    lang_id: str = Field(..., min_length=3, max_length=3)
    failed_word_form: str = Field(...)
    source_reference: Optional[str] = None
    gloss: str = Field(...)
    best_score: Optional[float] = None
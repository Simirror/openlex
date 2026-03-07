"""
OpenLex v3.2 - Pydantic v2 Data Forging Contracts
架构师防线：本文件定义了数据从 MongoDB 进入 PostgreSQL 之前的严苛清洗规则。
"""

import re
from typing import Optional, List, Dict, Any
from pydantic import BaseModel, Field, field_validator, model_validator, ConfigDict

# ==========================================
# 0. 基础配置 (The Base Forge)
# ==========================================
class OpenLexBaseModel(BaseModel):
    """
    所有 OpenLex Pydantic 模型的基类。
    开启 from_attributes 以便后续与 SQLAlchemy 2.0 联动。
    """
    model_config = ConfigDict(from_attributes=True, extra="forbid")


# ==========================================
# 1. 概念层抽象 (Concept & Absolute Truth)
# ==========================================
class ConceptSchema(OpenLexBaseModel):
    id: str = Field(..., description="概念图谱绝对主键")
    concepticon_id: int = Field(..., gt=0)
    gloss: str = Field(..., min_length=1)
    universal_pos: str = Field(..., pattern="^(NOUN|VERB|ADJ|NUM|X)$")
    
    @field_validator('id')
    @classmethod
    def validate_cicon_id(cls, v: str) -> str:
        """⚠️ 架构师铁律：必须严格遵循 CICON_{id} 格式 [cite: 4]"""
        if not re.match(r'^CICON_\d+$', v):
            raise ValueError("概念 ID 必须严格遵循 'CICON_{id}' 格式")
        return v


# ==========================================
# 2. 物理词形与语义 (Physical Words & Senses)
# ==========================================
class WordSchema(OpenLexBaseModel):
    """
    ⚠️ [架构师警告] 物理词形容器！绝对禁止在此处包含 meaning 或 translation [cite: 6, 7]。
    """
    id: int = Field(..., description="SipHash-2-4 生成的 i64 唯一键 [cite: 6]")
    lang_id: str = Field(..., min_length=3, max_length=3, description="ISO 639-3 [cite: 6]")
    lemma: str = Field(..., min_length=1)
    pos: str = Field(..., description="Universal Dependencies tags [cite: 6]")
    
    # 溯源血缘 (Data Lineage)
    source_name: str = Field(..., description="数据来源，如 Kaikki, Tatoeba [cite: 6]")
    source_reference: Optional[str] = Field(None, description="原始词典的 ID，用于后续审计追溯 [cite: 6]")
    
    @field_validator('lang_id')
    @classmethod
    def validate_lang_id(cls, v: str) -> str:
        """确保语言代码为 3 位小写字母 (强制归一化)"""
        if not v.islower() or not v.isalpha():
            raise ValueError("lang_id 必须是小写的 ISO 639-3 代码，例如 'eng'")
        return v

class WordSenseSchema(OpenLexBaseModel):
    """一词多义的裂变节点 [cite: 7]"""
    word_id: int = Field(..., description="关联物理单词 ID [cite: 7]")
    concept_id: Optional[str] = Field(None, description="功能词允许为 None，实词必须关联 CICON [cite: 7]")
    is_primary: bool = False


# ==========================================
# 3. 语境锚定 (Contextual Spans)
# ==========================================
class SentenceWordLinkSchema(OpenLexBaseModel):
    """
    高精度语境关联。为 Wasm 游戏引擎的点击交互提供像素级支持 [cite: 10, 11]。
    """
    sentence_id: int = Field(...)
    word_id: int = Field(...)
    span_start: int = Field(..., ge=0, description="字符级起始索引 [cite: 10, 11]")
    span_end: int = Field(..., gt=0, description="字符级结束索引 [cite: 11]")

    @model_validator(mode='after')
    def check_spans(self) -> 'SentenceWordLinkSchema':
        """验证切片逻辑合法性"""
        if self.span_start >= self.span_end:
            raise ValueError(f"无效的 Span 范围: start({self.span_start}) 必须小于 end({self.span_end})")
        return self


# ==========================================
# 4. 死信队列 (DLQ: Dead Letter Queue)
# ==========================================
class UnresolvedAlignmentSchema(OpenLexBaseModel):
    """
    DLQ 容错舱。凡是对齐失败、主键冲突或置信度低的数据，全部抛入此处 [cite: 5]。
    """
    concept_id: str = Field(...)
    lang_id: str = Field(..., min_length=3, max_length=3)
    failed_word_form: str = Field(..., description="失败的具体词形，防冲突关键 [cite: 5]")
    source_reference: Optional[str] = Field(None, description="数据血缘，必须保留以便人工复核 [cite: 5]")
    gloss: str = Field(...)
    best_score: Optional[float] = Field(None, description="低于阈值 (如 0.6) 的最高得分 [cite: 5, 6]")
# src/schemas.py
import re
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field, model_validator


class POSEnum(str, Enum):
    """完整对齐 UD v2 标准的 16 个词性标签"""
    ADJ   = "ADJ"    # 形容词
    ADP   = "ADP"    # 介词/后置词
    ADV   = "ADV"    # 副词
    AUX   = "AUX"    # 助动词
    CCONJ = "CCONJ"  # 并列连词
    DET   = "DET"    # 限定词
    INTJ  = "INTJ"   # 感叹词
    NOUN  = "NOUN"   # 名词
    NUM   = "NUM"    # 数词
    PART  = "PART"   # 质词/语气词
    PRON  = "PRON"   # 代词
    PROPN = "PROPN"  # 专有名词
    SCONJ = "SCONJ"  # 从属连词
    SYM   = "SYM"    # 符号
    VERB  = "VERB"   # 动词
    X     = "X"      # 其他/未知


class CefrEnum(str, Enum):
    A1 = "A1"
    A2 = "A2"
    B1 = "B1"
    B2 = "B2"
    C1 = "C1"
    C2 = "C2"


class SourceEnum(str, Enum):
    WIKIDATA        = "wikidata"
    MANUAL_CURATION = "manual_curation"
    LLM_INFERRED    = "llm_inferred"


class ConceptStatus(str, Enum):
    DRAFT      = "draft"
    REVIEWED   = "reviewed"
    PUBLISHED  = "published"
    DEPRECATED = "deprecated"


class MasterConceptSeed(BaseModel):
    """造物主输出的绝对真理节点，与 master_concept_forge.dbml 严格对齐"""
    id: str = Field(..., description="Q-Node（如 'Q144'）、Wikidata Lexeme ID（如 'L15'）或 LEX_ 教学 ID（如 'LEX_GREET_01'）")

    # 词性：可为 None，代表 DRAFT 状态下待人工/AI 标注
    universal_pos: Optional[POSEnum] = None

    english_anchor:   Optional[str]         = None
    universal_meaning: Optional[str]        = None
    meaning_source:   Optional[SourceEnum]  = None

    wordnet_id:     Optional[str]      = None
    emoji:          Optional[str]      = None
    color_hex:      Optional[str]      = None
    global_cefr:    Optional[CefrEnum] = None

    # 多语言锚点
    chinese_anchor: Optional[str]      = None   # 中文锚点（普通话简体，来源：Wikidata rdfs:label zh）

    # 废弃重定向指针：仅 DEPRECATED 状态时填入
    replaced_by_id: Optional[str] = None

    curation_status: ConceptStatus = ConceptStatus.DRAFT

    @model_validator(mode='after')
    def validate_business_rules(self) -> 'MasterConceptSeed':
        # 1. ID 格式正则校验（与 SQLite CHECK GLOB 等价）
        if not re.match(r'^(Q\d+|L\d+(-S\d+)?|LEX_[A-Z0-9_]+)$', self.id):
            raise ValueError(f"ID 格式非法，必须是 Q-Node、L-Lexeme 或 LEX_ 格式: {self.id}")

        # 2. 空值悖论防御：释义与溯源必须同生共死
        has_meaning = self.universal_meaning is not None
        has_source  = self.meaning_source is not None
        if has_meaning != has_source:
            raise ValueError(f"空值悖论: universal_meaning 与 meaning_source 必须同时有值或同时为空 (Node: {self.id})")

        # 3. deprecated 状态机联动约束（镜像 DBML CHECK 约束）
        if self.curation_status == ConceptStatus.DEPRECATED and self.replaced_by_id is None:
            raise ValueError(f"DEPRECATED 节点必须提供 replaced_by_id (Node: {self.id})")
        if self.curation_status != ConceptStatus.DEPRECATED and self.replaced_by_id is not None:
            raise ValueError(f"非 DEPRECATED 节点不得设置 replaced_by_id (Node: {self.id})")

        return self
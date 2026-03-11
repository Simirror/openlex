"""
OpenLex v3.2 - SQLAlchemy 2.0 Physical Schema
架构师防线：本文件严格映射 schema_openlex_sdk_v3.3.dbml，定义了 PostgreSQL 数仓的终极表结构。
这是 Wasm 引擎所消费的 SQLite 词库的直接上游。
"""

from typing import Optional, Any
from datetime import datetime
from sqlalchemy import (
    String, Integer, BigInteger, Float, Boolean, JSON, Text, 
    ForeignKey, CheckConstraint, Index, text
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.sql import func

# ==========================================
# 0. Declarative Base
# ==========================================
class Base(DeclarativeBase):
    """SQLAlchemy 2.0 基类，提供 JSON 类型映射的支持"""
    type_annotation_map = {
        dict[str, Any]: JSON
    }

# =====================================================================================
# 🟢 PART 1: The Engine & Rules Layer (游戏引擎与运行时规则配置)
# =====================================================================================
class Language(Base):
    __tablename__ = 'languages'
    
    id: Mapped[str] = mapped_column(String(3), primary_key=True, comment="ISO 639-3 格式, 如 eng, jpn")
    native_name: Mapped[str] = mapped_column(String, nullable=False)
    direction: Mapped[str] = mapped_column(String, server_default="ltr")
    word_boundaries: Mapped[str] = mapped_column(String, nullable=False)
    tts_locale: Mapped[Optional[str]] = mapped_column(String)
    default_theme_hex: Mapped[Optional[str]] = mapped_column(String)
    
    keyboard_matrix: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON)
    mechanics_config: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON)
    grammar_traits: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON)
    
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[Optional[datetime]] = mapped_column(onupdate=func.now())

class LanguageAlphabet(Base):
    __tablename__ = 'language_alphabets'
    
    id: Mapped[str] = mapped_column(String, primary_key=True)
    lang_id: Mapped[str] = mapped_column(ForeignKey('languages.id'), nullable=False)
    char: Mapped[str] = mapped_column(String, nullable=False)
    uppercase: Mapped[Optional[str]] = mapped_column(String)
    is_vowel: Mapped[bool] = mapped_column(Boolean, server_default=text("false"))
    phonetic: Mapped[Optional[str]] = mapped_column(String, comment="IPA 宽式音标，如 /eɪ/")
    audio_url: Mapped[Optional[str]] = mapped_column(String, comment="发音音频 URL；Kaikki 优先，无则 TTS 回退")
    
    __table_args__ = (Index('idx_lang_char', 'lang_id', 'char', unique=True),)

class LanguageEquivalent(Base):
    __tablename__ = 'language_equivalents'
    
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    lang_id: Mapped[str] = mapped_column(ForeignKey('languages.id'), nullable=False)
    from_char: Mapped[str] = mapped_column(String, nullable=False, comment="玩家输入, e.g., 'ss'")
    to_char: Mapped[str] = mapped_column(String, nullable=False, comment="标准答案, e.g., 'ß'")
    
    __table_args__ = (Index('idx_lang_from_char', 'lang_id', 'from_char', unique=True),)

# =====================================================================================
# 🟠 PART 2: Grammar i18n Matrix (语法系统与多语言教学)
# =====================================================================================
class GrammarSkill(Base):
    __tablename__ = 'grammar_skills'
    
    id: Mapped[str] = mapped_column(String, primary_key=True)
    target_lang_id: Mapped[str] = mapped_column(ForeignKey('languages.id'), nullable=False)
    condition_dsl: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, comment="Wasm 引擎解析的前置条件")
    action_dsl: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, comment="Wasm 引擎解析的变形/校验规则")
    cefr_level: Mapped[Optional[str]] = mapped_column(String)
    authority_source: Mapped[Optional[str]] = mapped_column(String)
    
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[Optional[datetime]] = mapped_column(onupdate=func.now())

class GrammarSkillTranslation(Base):
    __tablename__ = 'grammar_skill_translations'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    skill_id: Mapped[str] = mapped_column(ForeignKey('grammar_skills.id'), nullable=False)
    ui_lang_id: Mapped[str] = mapped_column(ForeignKey('languages.id'), nullable=False)
    name: Mapped[str] = mapped_column(String, nullable=False)
    tooltip: Mapped[str] = mapped_column(Text, nullable=False)
    
    __table_args__ = (Index('idx_skill_uilang', 'skill_id', 'ui_lang_id', unique=True),)

class GrammarSkillExample(Base):
    __tablename__ = 'grammar_skill_examples'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    skill_id: Mapped[str] = mapped_column(ForeignKey('grammar_skills.id'), nullable=False)
    word_id: Mapped[Optional[int]] = mapped_column(ForeignKey('words.id'))
    sentence_id: Mapped[Optional[int]] = mapped_column(ForeignKey('example_sentences.id'))
    is_canonical: Mapped[bool] = mapped_column(Boolean, server_default=text("true"))
    display_order: Mapped[int] = mapped_column(Integer, nullable=False)
    
    __table_args__ = (
        CheckConstraint('word_id IS NOT NULL OR sentence_id IS NOT NULL', name='chk_word_or_sentence'),
    )

# =====================================================================================
# 🔵 PART 3: The Concept-Driven Lexicon Layer (概念驱动词网)
# =====================================================================================
class Concept(Base):
    __tablename__ = 'concepts'
    
    id: Mapped[str] = mapped_column(String, primary_key=True, comment="格式: CICON_{id}")
    concepticon_id: Mapped[int] = mapped_column(Integer, unique=True, nullable=False)
    gloss: Mapped[str] = mapped_column(String, nullable=False)
    semantic_field: Mapped[Optional[str]] = mapped_column(String)
    ontological_category: Mapped[Optional[str]] = mapped_column(String)
    universal_pos: Mapped[str] = mapped_column(String, nullable=False, comment="NOUN/VERB/ADJ/NUM/X")
    definition: Mapped[Optional[str]] = mapped_column(Text)
    curation_status: Mapped[str] = mapped_column(String, server_default='draft')
    # 跨语言网络覆盖得分：[0.0, 1.0]，= 已覆盖活跃语言数 / 总活跃语言数
    # 1.0 = 全语言全覆盖（核心通用词汇），0.0 = 仅出现在单一语言
    cross_lingual_coverage: Mapped[Optional[float]] = mapped_column(Float, comment="跨语言覆盖率: covered_langs/total_active_langs")
    
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[Optional[datetime]] = mapped_column(onupdate=func.now())

class ConceptTag(Base):
    __tablename__ = 'concept_tags'
    
    concept_id: Mapped[str] = mapped_column(ForeignKey('concepts.id'), primary_key=True)
    tag_name: Mapped[str] = mapped_column(String, primary_key=True)

class ConcepticonRawMapping(Base):
    __tablename__ = 'concepticon_raw_mappings'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    concept_id: Mapped[str] = mapped_column(ForeignKey('concepts.id'), nullable=False)
    lang_id: Mapped[str] = mapped_column(String, nullable=False)
    word_form: Mapped[str] = mapped_column(String, nullable=False)
    priority: Mapped[int] = mapped_column(Integer, server_default=text("1"))
    
    __table_args__ = (Index('idx_raw_mapping_uniq', 'concept_id', 'lang_id', 'word_form', unique=True),)

class UnresolvedAlignment(Base):
    """死信队列 (DLQ)"""
    __tablename__ = 'unresolved_alignments'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    concept_id: Mapped[str] = mapped_column(String, nullable=False)
    lang_id: Mapped[str] = mapped_column(String, nullable=False)
    failed_word_form: Mapped[str] = mapped_column(String, nullable=False)
    source_reference: Mapped[Optional[str]] = mapped_column(String)
    gloss: Mapped[str] = mapped_column(String, nullable=False)
    best_score: Mapped[Optional[float]] = mapped_column(Float)
    
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    
    __table_args__ = (Index('idx_dlq_concept_lang_form', 'concept_id', 'lang_id', 'failed_word_form', unique=True),)

class Word(Base):
    """⚠️ [架构师警告] 此表仅作为物理词形容器！多义词请勿重复插入，应在 word_senses 表中裂变。"""
    __tablename__ = 'words'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False, comment="SipHash-2-4 generated i64")
    lang_id: Mapped[str] = mapped_column(ForeignKey('languages.id'), nullable=False)
    lemma: Mapped[str] = mapped_column(String, nullable=False)
    pos: Mapped[str] = mapped_column(String, nullable=False, comment="UD tags")
    frequency_rank: Mapped[Optional[int]] = mapped_column(Integer)
    frequency_score: Mapped[Optional[float]] = mapped_column(Float)
    
    ipa: Mapped[Optional[str]] = mapped_column(String)
    romanization: Mapped[Optional[str]] = mapped_column(String)
    audio_url: Mapped[Optional[str]] = mapped_column(String)
    cefr_level: Mapped[Optional[str]] = mapped_column(String)
    
    source_name: Mapped[str] = mapped_column(String, nullable=False)
    source_reference: Mapped[Optional[str]] = mapped_column(String)
    audit_rationale: Mapped[Optional[str]] = mapped_column(String)
    traits: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON)
    
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[Optional[datetime]] = mapped_column(onupdate=func.now())
    
    __table_args__ = (Index('idx_lang_lemma_pos', 'lang_id', 'lemma', 'pos', unique=True),)

class WordSense(Base):
    __tablename__ = 'word_senses'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    word_id: Mapped[int] = mapped_column(ForeignKey('words.id'), nullable=False)
    concept_id: Mapped[Optional[str]] = mapped_column(ForeignKey('concepts.id'))
    is_primary: Mapped[bool] = mapped_column(Boolean, server_default=text("false"))
    sense_frequency_score: Mapped[Optional[float]] = mapped_column(Float)
    
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[Optional[datetime]] = mapped_column(onupdate=func.now())
    
    __table_args__ = (Index('idx_word_concept', 'word_id', 'concept_id', unique=True),)

class ConceptDefinition(Base):
    __tablename__ = 'concept_definitions'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    word_sense_id: Mapped[int] = mapped_column(ForeignKey('word_senses.id'), nullable=False)
    lang_id: Mapped[str] = mapped_column(ForeignKey('languages.id'), nullable=False)
    definition_text: Mapped[str] = mapped_column(Text, nullable=False)
    source_name: Mapped[str] = mapped_column(String, nullable=False)
    source_reference: Mapped[Optional[str]] = mapped_column(String)
    
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[Optional[datetime]] = mapped_column(onupdate=func.now())

class WordInflection(Base):
    __tablename__ = 'word_inflections'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    word_id: Mapped[int] = mapped_column(ForeignKey('words.id'), nullable=False)
    inflected_form: Mapped[str] = mapped_column(String, nullable=False)
    ud_features: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    source_name: Mapped[str] = mapped_column(String, nullable=False)
    source_reference: Mapped[Optional[str]] = mapped_column(String)
    audit_rationale: Mapped[Optional[str]] = mapped_column(String)
    traits: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON)
    
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[Optional[datetime]] = mapped_column(onupdate=func.now())

# =====================================================================================
# 🟣 PART 4: Morphology & Lego System (词素解构与 i18n)
# =====================================================================================
class Morpheme(Base):
    __tablename__ = 'morphemes'
    
    id: Mapped[str] = mapped_column(String, primary_key=True)
    lang_id: Mapped[str] = mapped_column(ForeignKey('languages.id'), nullable=False)
    morpheme_type: Mapped[str] = mapped_column(String, nullable=False)
    text: Mapped[str] = mapped_column(String, nullable=False)
    origin: Mapped[Optional[str]] = mapped_column(String)
    
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[Optional[datetime]] = mapped_column(onupdate=func.now())

class MorphemeTranslation(Base):
    __tablename__ = 'morpheme_translations'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    morpheme_id: Mapped[str] = mapped_column(ForeignKey('morphemes.id'), nullable=False)
    ui_lang_id: Mapped[str] = mapped_column(ForeignKey('languages.id'), nullable=False)
    meaning: Mapped[str] = mapped_column(String, nullable=False)
    
    __table_args__ = (Index('idx_morph_uilang', 'morpheme_id', 'ui_lang_id', unique=True),)

class WordComponent(Base):
    __tablename__ = 'word_components'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    word_id: Mapped[int] = mapped_column(ForeignKey('words.id'), nullable=False)
    morpheme_id: Mapped[str] = mapped_column(ForeignKey('morphemes.id'), nullable=False)
    sequence_order: Mapped[int] = mapped_column(Integer, nullable=False)

# =====================================================================================
# 🟡 PART 5: Context & Networks (语境与关系网)
# =====================================================================================
class ExampleSentence(Base):
    __tablename__ = 'example_sentences'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    lang_id: Mapped[str] = mapped_column(ForeignKey('languages.id'), nullable=False)
    text: Mapped[str] = mapped_column(Text, nullable=False)
    translation_text: Mapped[Optional[str]] = mapped_column(Text)
    audio_url: Mapped[Optional[str]] = mapped_column(String)
    difficulty_level: Mapped[Optional[str]] = mapped_column(String)
    
    source_name: Mapped[str] = mapped_column(String, nullable=False)
    source_reference: Mapped[Optional[str]] = mapped_column(String)
    audit_rationale: Mapped[Optional[str]] = mapped_column(String)
    
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[Optional[datetime]] = mapped_column(onupdate=func.now())

class SentenceWordLink(Base):
    __tablename__ = 'sentence_word_links'
    
    sentence_id: Mapped[int] = mapped_column(ForeignKey('example_sentences.id'), primary_key=True)
    word_id: Mapped[int] = mapped_column(ForeignKey('words.id'), primary_key=True)
    span_start: Mapped[int] = mapped_column(Integer, primary_key=True, comment="单词在句子中的起始字符索引")
    span_end: Mapped[int] = mapped_column(Integer, nullable=False)
    group_id: Mapped[Optional[str]] = mapped_column(String, comment="用于关联被拆分的不连续词汇")

class WordRelation(Base):
    __tablename__ = 'word_relations'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    source_word_id: Mapped[int] = mapped_column(ForeignKey('words.id'), nullable=False)
    target_word_id: Mapped[int] = mapped_column(ForeignKey('words.id'), nullable=False)
    relation_type: Mapped[str] = mapped_column(String, nullable=False)
    weight: Mapped[Optional[float]] = mapped_column(Float)
    
    source_name: Mapped[str] = mapped_column(String, nullable=False)
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[Optional[datetime]] = mapped_column(onupdate=func.now())

# =====================================================================================
# 🛠️ PART 6: Data Governance & Patching (人工干预与数据治理)
# =====================================================================================
class ManualOverride(Base):
    __tablename__ = 'manual_overrides'
    
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    target_table: Mapped[str] = mapped_column(String, nullable=False, comment="被补丁的目标表，如 'words'")
    target_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    patched_data: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, comment="强覆写的键值对")
    audit_rationale: Mapped[str] = mapped_column(String, nullable=False, comment="打补丁的原因与操作人")
    
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    
    __table_args__ = (Index('idx_patch_target', 'target_table', 'target_id', unique=True),)

# 注：PART 7 (Virtual Tables) search_index 由底层 Wasm 的 SQLite 原生管理，不在此映射。
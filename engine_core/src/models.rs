/// OpenLex v3.2 - Wasm 出题引擎 核心模型
/// 
/// 与 schema_openlex_sdk_v3.3.dbml 严格对应的数据结构。
/// 所有字段名与 SQLite 列名一致，便于 serde_json::from_value 直接反序列化。

use serde::{Deserialize, Serialize};

// ─────────────────────────────────────────────────────────────────────────────
// Part 1: Engine & Rules Layer
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Language {
    pub id: String,
    pub native_name: String,
    pub direction: String,
    pub word_boundaries: String,
    pub tts_locale: Option<String>,
    pub keyboard_matrix: Option<serde_json::Value>,
    pub mechanics_config: Option<serde_json::Value>,
    pub grammar_traits: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LanguageAlphabet {
    pub id: String,
    pub lang_id: String,
    pub char: String,
    pub uppercase: Option<String>,
    pub is_vowel: bool,
    pub phonetic: Option<String>,
    pub audio_url: Option<String>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Part 2: Concept-Driven Lexicon
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Concept {
    pub id: String,
    pub concepticon_id: i64,
    pub gloss: String,
    pub semantic_field: Option<String>,
    pub universal_pos: String,
    pub definition: Option<String>,
    pub cross_lingual_coverage: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Word {
    pub id: i64,
    pub lang_id: String,
    pub lemma: String,
    pub pos: String,
    pub frequency_rank: Option<i64>,
    pub frequency_score: Option<f64>,
    pub ipa: Option<String>,
    pub romanization: Option<String>,
    pub audio_url: Option<String>,
    pub cefr_level: Option<String>,
    pub traits: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WordSense {
    pub id: i64,
    pub word_id: i64,
    pub concept_id: Option<String>,
    pub is_primary: bool,
    pub sense_frequency_score: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConceptDefinition {
    pub id: i64,
    pub word_sense_id: i64,
    pub lang_id: String,
    pub definition_text: String,
}

// ─────────────────────────────────────────────────────────────────────────────
// Part 3: Context & Networks
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExampleSentence {
    pub id: i64,
    pub lang_id: String,
    pub text: String,
    pub translation_text: Option<String>,
    pub audio_url: Option<String>,
    pub difficulty_level: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SentenceWordLink {
    pub sentence_id: i64,
    pub word_id: i64,
    pub span_start: i64,
    pub span_end: i64,
    pub group_id: Option<String>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Part 4: Grammar System
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrammarSkill {
    pub id: String,
    pub target_lang_id: String,
    /// 前置条件 DSL（JSON），引擎负责解析
    pub condition_dsl: serde_json::Value,
    /// 变形/校验规则 DSL（JSON），引擎负责解析
    pub action_dsl: serde_json::Value,
    pub cefr_level: Option<String>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Part 5: 出题引擎 API 数据结构
// ─────────────────────────────────────────────────────────────────────────────

/// 出题请求参数（由 Deno KV 注入历史，传入 Wasm 出题器）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuizRequest {
    /// 目标语言
    pub target_lang_id: String,
    /// 界面语言（用于展示释义/提示）
    pub ui_lang_id: String,
    /// CEFR 等级过滤，None = 不限制
    pub cefr_level: Option<String>,
    /// 已出题的 word_id 历史（防重）；由 Deno KV 维护，传入后排除
    pub excluded_word_ids: Vec<i64>,
    /// 期望题型
    pub quiz_type: QuizType,
    /// 期望题目数量
    pub batch_size: usize,
}

/// 题型枚举
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuizType {
    /// 多选题：给出概念释义，选出正确目标语言词汇
    MultipleChoice,
    /// 拼写题：给出音标/释义，拼写目标词汇
    Spelling,
    /// 例句填空：给出带 span 标注的例句，填写缺失词
    Cloze,
    /// 语法变形：给出 grammar_skill DSL 条件，校验变形结果
    Inflection,
}

/// 单道题目
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuizItem {
    pub quiz_type: QuizType,
    pub target_word: Word,
    pub target_concept: Concept,
    /// MultipleChoice 干扰项（其他语言的同概念词汇）
    pub distractors: Vec<Word>,
    /// Cloze 题的例句（含 span 标注）
    pub example_sentence: Option<ExampleSentence>,
    pub sentence_links: Vec<SentenceWordLink>,
    /// 释义（ui_lang_id 对应语言）
    pub definition: Option<String>,
    /// 语法技能（Inflection 题使用）
    pub grammar_skill: Option<GrammarSkill>,
}

/// 出题结果批次
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuizBatch {
    pub items: Vec<QuizItem>,
    pub meta: QuizBatchMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuizBatchMeta {
    pub db_version_id: String,
    pub generated_at: String,
    pub total_available: usize,
}

/// 答案校验请求
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidateRequest {
    pub quiz_type: QuizType,
    pub word_id: i64,
    pub user_answer: String,
    /// 玩家语言等价映射（如 'ss' → 'ß'），由 language_equivalents 表提供
    pub lang_equivalents: Vec<(String, String)>,
}

/// 答案校验结果
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidateResult {
    pub is_correct: bool,
    pub correct_answer: String,
    pub normalized_user_answer: String,
    pub edit_distance: usize,
}

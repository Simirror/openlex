/// OpenLex v3.2 - 出题引擎（无状态纯逻辑）
///
/// 接收 QuizRequest + Db 引用，生成 QuizBatch。
/// 历史防重由 Deno KV 维护并注入 excluded_word_ids，引擎本身完全无状态。

use rand::seq::SliceRandom;
use rand::thread_rng;

use crate::db::Db;
use crate::models::{
    QuizBatch, QuizBatchMeta, QuizItem, QuizRequest, QuizType,
    Word, Concept, ExampleSentence, SentenceWordLink, GrammarSkill,
};

/// 主出题函数
pub fn generate_quiz(db: &Db, req: &QuizRequest) -> Result<QuizBatch, String> {
    let candidates = db
        .sample_words_for_quiz(
            &req.target_lang_id,
            req.cefr_level.as_deref(),
            &req.excluded_word_ids,
            req.batch_size * 3, // 多取以防后续过滤
        )
        .map_err(|e| format!("DB error sampling words: {e}"))?;

    let total_available = candidates.len();
    let mut rng = thread_rng();
    let mut items: Vec<QuizItem> = Vec::with_capacity(req.batch_size);

    for word in candidates.iter().take(req.batch_size) {
        let item = match req.quiz_type {
            QuizType::MultipleChoice => build_multiple_choice(db, word, req)?,
            QuizType::Spelling => build_spelling(db, word, req)?,
            QuizType::Cloze => build_cloze(db, word, req)?,
            QuizType::Inflection => build_inflection(db, word, req)?,
        };
        if let Some(item) = item {
            items.push(item);
        }
    }

    // 打乱题目顺序
    items.shuffle(&mut rng);
    items.truncate(req.batch_size);

    Ok(QuizBatch {
        items,
        meta: QuizBatchMeta {
            db_version_id: db.version_id.clone(),
            generated_at: chrono_now(),
            total_available,
        },
    })
}

// ── 题型构建器 ────────────────────────────────────────────────────────────────

fn build_multiple_choice(
    db: &Db,
    word: &Word,
    req: &QuizRequest,
) -> Result<Option<QuizItem>, String> {
    // 获取主义项 → 对应概念
    let senses = db
        .get_word_senses(word.id)
        .map_err(|e| e.to_string())?;
    let primary_sense = senses.iter().find(|s| s.is_primary).or_else(|| senses.first());
    let concept_id = match primary_sense.and_then(|s| s.concept_id.as_deref()) {
        Some(id) => id.to_string(),
        None => return Ok(None),
    };

    let concept = db
        .get_concept(&concept_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Concept not found: {concept_id}"))?;

    let sense_id = primary_sense.map(|s| s.id).unwrap_or_default();

    // 获取释义（ui 语言）
    let definition = db
        .get_definition_for_sense(sense_id, &req.ui_lang_id)
        .map_err(|e| e.to_string())?
        .map(|d| d.definition_text);

    // 生成干扰项：同概念下其他词汇（复数语言）
    let mut distractors = db
        .get_words_for_concept(&concept_id, &req.target_lang_id, 5)
        .map_err(|e| e.to_string())?
        .into_iter()
        .filter(|w| w.id != word.id)
        .collect::<Vec<_>>();
    distractors.truncate(3);

    Ok(Some(QuizItem {
        quiz_type: QuizType::MultipleChoice,
        target_word: word.clone(),
        target_concept: concept,
        distractors,
        example_sentence: None,
        sentence_links: vec![],
        definition,
        grammar_skill: None,
    }))
}

fn build_spelling(
    db: &Db,
    word: &Word,
    req: &QuizRequest,
) -> Result<Option<QuizItem>, String> {
    let senses = db.get_word_senses(word.id).map_err(|e| e.to_string())?;
    let primary = senses.iter().find(|s| s.is_primary).or_else(|| senses.first());
    let concept_id = match primary.and_then(|s| s.concept_id.as_deref()) {
        Some(id) => id.to_string(),
        None => return Ok(None),
    };
    let concept = db
        .get_concept(&concept_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Concept not found: {concept_id}"))?;

    let sense_id = primary.map(|s| s.id).unwrap_or_default();
    let definition = db
        .get_definition_for_sense(sense_id, &req.ui_lang_id)
        .map_err(|e| e.to_string())?
        .map(|d| d.definition_text);

    Ok(Some(QuizItem {
        quiz_type: QuizType::Spelling,
        target_word: word.clone(),
        target_concept: concept,
        distractors: vec![],
        example_sentence: None,
        sentence_links: vec![],
        definition,
        grammar_skill: None,
    }))
}

fn build_cloze(
    db: &Db,
    word: &Word,
    req: &QuizRequest,
) -> Result<Option<QuizItem>, String> {
    let senses = db.get_word_senses(word.id).map_err(|e| e.to_string())?;
    let primary = senses.iter().find(|s| s.is_primary).or_else(|| senses.first());
    let concept_id = match primary.and_then(|s| s.concept_id.as_deref()) {
        Some(id) => id.to_string(),
        None => return Ok(None),
    };
    let concept = db
        .get_concept(&concept_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Concept not found: {concept_id}"))?;

    // 获取含 span 标注的例句（Cloze 题必须有例句）
    let pairs = db
        .get_sentences_for_word(word.id, 3)
        .map_err(|e| e.to_string())?;

    // 优先选有翻译的例句
    let best = pairs
        .iter()
        .find(|(es, _)| es.translation_text.is_some())
        .or_else(|| pairs.first());

    let (sentence, links) = match best {
        Some(pair) => (pair.0.clone(), pair.1.clone()),
        None => return Ok(None), // 无例句，跳过此词出 Cloze
    };

    Ok(Some(QuizItem {
        quiz_type: QuizType::Cloze,
        target_word: word.clone(),
        target_concept: concept,
        distractors: vec![],
        example_sentence: Some(sentence),
        sentence_links: links,
        definition: None,
        grammar_skill: None,
    }))
}

fn build_inflection(
    db: &Db,
    word: &Word,
    req: &QuizRequest,
) -> Result<Option<QuizItem>, String> {
    let senses = db.get_word_senses(word.id).map_err(|e| e.to_string())?;
    let primary = senses.iter().find(|s| s.is_primary).or_else(|| senses.first());
    let concept_id = match primary.and_then(|s| s.concept_id.as_deref()) {
        Some(id) => id.to_string(),
        None => return Ok(None),
    };
    let concept = db
        .get_concept(&concept_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Concept not found: {concept_id}"))?;

    // 选取该语言的语法技能（随机一条）
    let mut skills = db
        .get_skills_for_lang(&req.target_lang_id)
        .map_err(|e| e.to_string())?;
    if skills.is_empty() {
        return Ok(None);
    }
    skills.shuffle(&mut thread_rng());
    let skill = skills.into_iter().next().unwrap();

    Ok(Some(QuizItem {
        quiz_type: QuizType::Inflection,
        target_word: word.clone(),
        target_concept: concept,
        distractors: vec![],
        example_sentence: None,
        sentence_links: vec![],
        definition: None,
        grammar_skill: Some(skill),
    }))
}

// ── 辅助函数 ──────────────────────────────────────────────────────────────────

fn chrono_now() -> String {
    // WASI 环境下使用系统时间（无 tokio 依赖）
    use std::time::{SystemTime, UNIX_EPOCH};
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    format!("{secs}")
}

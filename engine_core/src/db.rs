/// OpenLex v3.2 - SQLite 数据库访问层
/// 
/// 直读 export_sqlite 导出的只读 SQLite 词库，供出题引擎调用。
/// WASI 环境下通过普通文件 I/O 打开 SQLite（rusqlite + bundled）。

use rusqlite::{Connection, Result, params};

use crate::models::{
    Language, LanguageAlphabet, Concept, Word, WordSense,
    ConceptDefinition, ExampleSentence, SentenceWordLink,
    GrammarSkill,
};

pub struct Db {
    conn: Connection,
    pub version_id: String,
}

impl Db {
    /// 打开 SQLite 词库，验证元数据版本
    pub fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path)?;
        // 只读优化：WAL 检查点关闭，页缓存 64MB
        conn.execute_batch("
            PRAGMA query_only = ON;
            PRAGMA cache_size = -65536;
            PRAGMA mmap_size = 268435456;
        ")?;

        let version_id: String = conn.query_row(
            "SELECT value FROM _meta WHERE key = 'version_id'",
            [],
            |row| row.get(0),
        )?;

        Ok(Self { conn, version_id })
    }

    // ── 语言 ─────────────────────────────────────────────────────────────────

    pub fn get_language(&self, lang_id: &str) -> Result<Option<Language>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT id, native_name, direction, word_boundaries, tts_locale,
                    keyboard_matrix, mechanics_config, grammar_traits
             FROM languages WHERE id = ?1"
        )?;
        let mut rows = stmt.query(params![lang_id])?;
        if let Some(row) = rows.next()? {
            Ok(Some(Language {
                id: row.get(0)?,
                native_name: row.get(1)?,
                direction: row.get(2)?,
                word_boundaries: row.get(3)?,
                tts_locale: row.get(4)?,
                keyboard_matrix: row.get::<_, Option<String>>(5)?.and_then(|s| serde_json::from_str(&s).ok()),
                mechanics_config: row.get::<_, Option<String>>(6)?.and_then(|s| serde_json::from_str(&s).ok()),
                grammar_traits: row.get::<_, Option<String>>(7)?.and_then(|s| serde_json::from_str(&s).ok()),
            }))
        } else {
            Ok(None)
        }
    }

    pub fn get_alphabets(&self, lang_id: &str) -> Result<Vec<LanguageAlphabet>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT id, lang_id, char, uppercase, is_vowel, phonetic, audio_url
             FROM language_alphabets WHERE lang_id = ?1 ORDER BY char"
        )?;
        let rows = stmt.query_map(params![lang_id], |row| {
            Ok(LanguageAlphabet {
                id: row.get(0)?,
                lang_id: row.get(1)?,
                char: row.get(2)?,
                uppercase: row.get(3)?,
                is_vowel: row.get::<_, i64>(4)? != 0,
                phonetic: row.get(5)?,
                audio_url: row.get(6)?,
            })
        })?;
        rows.collect()
    }

    // ── 概念 ─────────────────────────────────────────────────────────────────

    pub fn get_concept(&self, concept_id: &str) -> Result<Option<Concept>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT id, concepticon_id, gloss, semantic_field, universal_pos,
                    definition, cross_lingual_coverage
             FROM concepts WHERE id = ?1"
        )?;
        let mut rows = stmt.query(params![concept_id])?;
        if let Some(row) = rows.next()? {
            Ok(Some(Concept {
                id: row.get(0)?,
                concepticon_id: row.get(1)?,
                gloss: row.get(2)?,
                semantic_field: row.get(3)?,
                universal_pos: row.get(4)?,
                definition: row.get(5)?,
                cross_lingual_coverage: row.get(6)?,
            }))
        } else {
            Ok(None)
        }
    }

    // ── 词汇 ─────────────────────────────────────────────────────────────────

    pub fn get_word(&self, word_id: i64) -> Result<Option<Word>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT id, lang_id, lemma, pos, frequency_rank, frequency_score,
                    ipa, romanization, audio_url, cefr_level, traits
             FROM words WHERE id = ?1"
        )?;
        let mut rows = stmt.query(params![word_id])?;
        if let Some(row) = rows.next()? {
            Ok(Some(self.row_to_word(row)?))
        } else {
            Ok(None)
        }
    }

    /// 为出题从指定语言中随机抽取候选词（排除已出过的 word_id）
    pub fn sample_words_for_quiz(
        &self,
        lang_id: &str,
        cefr_filter: Option<&str>,
        exclude_ids: &[i64],
        limit: usize,
    ) -> Result<Vec<Word>> {
        // 将排除列表序列化为 JSON 数组后用 json_each 展开（兼容 SQLite 3.38+）
        let exclude_json = serde_json::to_string(exclude_ids).unwrap_or_else(|_| "[]".to_string());

        let sql = format!(
            "SELECT w.id, w.lang_id, w.lemma, w.pos, w.frequency_rank, w.frequency_score,
                    w.ipa, w.romanization, w.audio_url, w.cefr_level, w.traits
             FROM words w
             WHERE w.lang_id = ?1
               {cefr_clause}
               AND w.id NOT IN (SELECT value FROM json_each(?3))
               AND EXISTS (SELECT 1 FROM word_senses ws WHERE ws.word_id = w.id AND ws.concept_id IS NOT NULL)
             ORDER BY RANDOM()
             LIMIT ?4",
            cefr_clause = if cefr_filter.is_some() { "AND w.cefr_level = ?2" } else { "" },
        );

        let cefr_val = cefr_filter.unwrap_or("");
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(
            params![lang_id, cefr_val, exclude_json, limit as i64],
            |row| self.row_to_word(row),
        )?;
        rows.collect()
    }

    /// 获取某词汇的所有义项（含概念挂载）
    pub fn get_word_senses(&self, word_id: i64) -> Result<Vec<WordSense>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT id, word_id, concept_id, is_primary, sense_frequency_score
             FROM word_senses WHERE word_id = ?1"
        )?;
        let rows = stmt.query_map(params![word_id], |row| {
            Ok(WordSense {
                id: row.get(0)?,
                word_id: row.get(1)?,
                concept_id: row.get(2)?,
                is_primary: row.get::<_, i64>(3)? != 0,
                sense_frequency_score: row.get(4)?,
            })
        })?;
        rows.collect()
    }

    /// 获取某概念在指定语言下的词汇（用于生成 MultipleChoice 干扰项）
    pub fn get_words_for_concept(
        &self,
        concept_id: &str,
        lang_id: &str,
        limit: usize,
    ) -> Result<Vec<Word>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT w.id, w.lang_id, w.lemma, w.pos, w.frequency_rank, w.frequency_score,
                    w.ipa, w.romanization, w.audio_url, w.cefr_level, w.traits
             FROM words w
             INNER JOIN word_senses ws ON ws.word_id = w.id
             WHERE ws.concept_id = ?1 AND w.lang_id = ?2
             ORDER BY ws.is_primary DESC, ws.sense_frequency_score DESC NULLS LAST
             LIMIT ?3"
        )?;
        let rows = stmt.query_map(
            params![concept_id, lang_id, limit as i64],
            |row| self.row_to_word(row),
        )?;
        rows.collect()
    }

    // ── 例句 ─────────────────────────────────────────────────────────────────

    pub fn get_sentences_for_word(
        &self,
        word_id: i64,
        limit: usize,
    ) -> Result<Vec<(ExampleSentence, Vec<SentenceWordLink>)>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT DISTINCT es.id, es.lang_id, es.text, es.translation_text,
                    es.audio_url, es.difficulty_level
             FROM example_sentences es
             INNER JOIN sentence_word_links swl ON swl.sentence_id = es.id
             WHERE swl.word_id = ?1
             ORDER BY RANDOM()
             LIMIT ?2"
        )?;

        let sentences: Vec<ExampleSentence> = stmt
            .query_map(params![word_id, limit as i64], |row| {
                Ok(ExampleSentence {
                    id: row.get(0)?,
                    lang_id: row.get(1)?,
                    text: row.get(2)?,
                    translation_text: row.get(3)?,
                    audio_url: row.get(4)?,
                    difficulty_level: row.get(5)?,
                })
            })?
            .collect::<Result<Vec<_>>>()?;

        sentences
            .into_iter()
            .map(|es| {
                let links = self.get_sentence_links(es.id)?;
                Ok((es, links))
            })
            .collect()
    }

    pub fn get_sentence_links(&self, sentence_id: i64) -> Result<Vec<SentenceWordLink>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT sentence_id, word_id, span_start, span_end, group_id
             FROM sentence_word_links WHERE sentence_id = ?1
             ORDER BY span_start"
        )?;
        let rows = stmt.query_map(params![sentence_id], |row| {
            Ok(SentenceWordLink {
                sentence_id: row.get(0)?,
                word_id: row.get(1)?,
                span_start: row.get(2)?,
                span_end: row.get(3)?,
                group_id: row.get(4)?,
            })
        })?;
        rows.collect()
    }

    // ── 释义 ─────────────────────────────────────────────────────────────────

    pub fn get_definition_for_sense(
        &self,
        word_sense_id: i64,
        ui_lang_id: &str,
    ) -> Result<Option<ConceptDefinition>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT id, word_sense_id, lang_id, definition_text
             FROM concept_definitions
             WHERE word_sense_id = ?1 AND lang_id = ?2
             LIMIT 1"
        )?;
        let mut rows = stmt.query(params![word_sense_id, ui_lang_id])?;
        if let Some(row) = rows.next()? {
            Ok(Some(ConceptDefinition {
                id: row.get(0)?,
                word_sense_id: row.get(1)?,
                lang_id: row.get(2)?,
                definition_text: row.get(3)?,
            }))
        } else {
            Ok(None)
        }
    }

    // ── 语法技能 ─────────────────────────────────────────────────────────────

    pub fn get_skills_for_lang(&self, lang_id: &str) -> Result<Vec<GrammarSkill>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT id, target_lang_id, condition_dsl, action_dsl, cefr_level
             FROM grammar_skills WHERE target_lang_id = ?1"
        )?;
        let rows = stmt.query_map(params![lang_id], |row| {
            let condition_str: String = row.get(2)?;
            let action_str: String = row.get(3)?;
            Ok(GrammarSkill {
                id: row.get(0)?,
                target_lang_id: row.get(1)?,
                condition_dsl: serde_json::from_str(&condition_str)
                    .unwrap_or(serde_json::Value::Null),
                action_dsl: serde_json::from_str(&action_str)
                    .unwrap_or(serde_json::Value::Null),
                cefr_level: row.get(4)?,
            })
        })?;
        rows.collect()
    }

    // ── 全文搜索 ─────────────────────────────────────────────────────────────

    pub fn search_words(&self, query: &str, lang_id: &str, limit: usize) -> Result<Vec<Word>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT w.id, w.lang_id, w.lemma, w.pos, w.frequency_rank, w.frequency_score,
                    w.ipa, w.romanization, w.audio_url, w.cefr_level, w.traits
             FROM words w
             INNER JOIN search_index si ON si.rowid = w.id
             WHERE search_index MATCH ?1 AND w.lang_id = ?2
             ORDER BY rank
             LIMIT ?3"
        )?;
        let rows = stmt.query_map(params![query, lang_id, limit as i64], |row| {
            self.row_to_word(row)
        })?;
        rows.collect()
    }

    // ── 内部辅助 ─────────────────────────────────────────────────────────────

    fn row_to_word(&self, row: &rusqlite::Row<'_>) -> rusqlite::Result<Word> {
        Ok(Word {
            id: row.get(0)?,
            lang_id: row.get(1)?,
            lemma: row.get(2)?,
            pos: row.get(3)?,
            frequency_rank: row.get(4)?,
            frequency_score: row.get(5)?,
            ipa: row.get(6)?,
            romanization: row.get(7)?,
            audio_url: row.get(8)?,
            cefr_level: row.get(9)?,
            traits: row.get::<_, Option<String>>(10)?
                .and_then(|s| serde_json::from_str(&s).ok()),
        })
    }
}

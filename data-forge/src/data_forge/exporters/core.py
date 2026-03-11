"""
OpenLex v3.2 - PG → SQLite 漏斗导出器（核心逻辑）

漏斗过滤规则：
  1. 仅导出已成功挂载到 Concepticon 概念的词汇
     (word_senses.concept_id IS NOT NULL)
  2. words 表通过 manual_overrides LEFT JOIN 覆写目标字段
  3. 为 Wasm 引擎构建 FTS5 全文检索虚表
  4. 导出文件携带 version_id 供下游热重载

导出表清单（按外键依赖顺序）：
  Part 1: languages, concepts, language_alphabets, language_equivalents
  Part 2: grammar_skills, concept_tags
  Part 3: words (漏斗 + 补丁)
  Part 4: word_senses, concept_definitions, word_inflections
  Part 5: morphemes, morpheme_translations, word_components
  Part 6: example_sentences, sentence_word_links, word_relations
  Part 7: grammar_skill_translations, grammar_skill_examples
  Part ∞: _meta (版本元数据), search_index (FTS5 虚表)

不导出：concepticon_raw_mappings / unresolved_alignments / manual_overrides
（均为 ETL 内部治理表，Wasm 引擎不需要）
"""

import json
import logging
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

_CHUNK_SIZE = 2_000  # SQLite executemany 批大小


# ──────────────────────────────────────────────────────────────────────────────
# SQLite 建表 DDL（按外键依赖顺序）
# ──────────────────────────────────────────────────────────────────────────────

_SCHEMA_STATEMENTS = [
    # ── Part 1: Engine & Rules Layer ──────────────────────────────────────────
    """CREATE TABLE IF NOT EXISTS languages (
        id TEXT PRIMARY KEY,
        native_name TEXT NOT NULL,
        direction TEXT DEFAULT 'ltr',
        word_boundaries TEXT NOT NULL,
        tts_locale TEXT,
        default_theme_hex TEXT,
        keyboard_matrix TEXT,
        mechanics_config TEXT,
        grammar_traits TEXT,
        created_at TEXT,
        updated_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS concepts (
        id TEXT PRIMARY KEY,
        concepticon_id INTEGER NOT NULL UNIQUE,
        gloss TEXT NOT NULL,
        semantic_field TEXT,
        ontological_category TEXT,
        universal_pos TEXT NOT NULL,
        definition TEXT,
        curation_status TEXT DEFAULT 'draft',
        cross_lingual_coverage REAL,
        created_at TEXT,
        updated_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS language_alphabets (
        id TEXT PRIMARY KEY,
        lang_id TEXT NOT NULL REFERENCES languages(id),
        char TEXT NOT NULL,
        uppercase TEXT,
        is_vowel INTEGER DEFAULT 0,
        phonetic TEXT,
        audio_url TEXT
    )""",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_alpha_lang_char ON language_alphabets(lang_id, char)",
    """CREATE TABLE IF NOT EXISTS language_equivalents (
        id INTEGER PRIMARY KEY,
        lang_id TEXT NOT NULL REFERENCES languages(id),
        from_char TEXT NOT NULL,
        to_char TEXT NOT NULL
    )""",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_equiv_lang_from ON language_equivalents(lang_id, from_char)",
    # ── Part 2: Grammar i18n Matrix ───────────────────────────────────────────
    """CREATE TABLE IF NOT EXISTS grammar_skills (
        id TEXT PRIMARY KEY,
        target_lang_id TEXT NOT NULL REFERENCES languages(id),
        condition_dsl TEXT NOT NULL,
        action_dsl TEXT NOT NULL,
        cefr_level TEXT,
        authority_source TEXT,
        created_at TEXT,
        updated_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS concept_tags (
        concept_id TEXT NOT NULL REFERENCES concepts(id),
        tag_name TEXT NOT NULL,
        PRIMARY KEY (concept_id, tag_name)
    )""",
    # ── Part 3: Concept-Driven Lexicon ────────────────────────────────────────
    """CREATE TABLE IF NOT EXISTS words (
        id INTEGER PRIMARY KEY,
        lang_id TEXT NOT NULL REFERENCES languages(id),
        lemma TEXT NOT NULL,
        pos TEXT NOT NULL,
        frequency_rank INTEGER,
        frequency_score REAL,
        ipa TEXT,
        romanization TEXT,
        audio_url TEXT,
        cefr_level TEXT,
        source_name TEXT NOT NULL,
        source_reference TEXT,
        audit_rationale TEXT,
        traits TEXT,
        created_at TEXT,
        updated_at TEXT
    )""",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_words_lang_lemma_pos ON words(lang_id, lemma, pos)",
    """CREATE TABLE IF NOT EXISTS word_senses (
        id INTEGER PRIMARY KEY,
        word_id INTEGER NOT NULL REFERENCES words(id),
        concept_id TEXT REFERENCES concepts(id),
        is_primary INTEGER DEFAULT 0,
        sense_frequency_score REAL,
        created_at TEXT,
        updated_at TEXT
    )""",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_ws_word_concept ON word_senses(word_id, concept_id)",
    """CREATE TABLE IF NOT EXISTS concept_definitions (
        id INTEGER PRIMARY KEY,
        word_sense_id INTEGER NOT NULL REFERENCES word_senses(id),
        lang_id TEXT NOT NULL REFERENCES languages(id),
        definition_text TEXT NOT NULL,
        source_name TEXT NOT NULL,
        source_reference TEXT,
        created_at TEXT,
        updated_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS word_inflections (
        id INTEGER PRIMARY KEY,
        word_id INTEGER NOT NULL REFERENCES words(id),
        inflected_form TEXT NOT NULL,
        ud_features TEXT NOT NULL,
        source_name TEXT NOT NULL,
        source_reference TEXT,
        audit_rationale TEXT,
        traits TEXT,
        created_at TEXT,
        updated_at TEXT
    )""",
    # ── Part 4: Morphology & Lego System ─────────────────────────────────────
    """CREATE TABLE IF NOT EXISTS morphemes (
        id TEXT PRIMARY KEY,
        lang_id TEXT NOT NULL REFERENCES languages(id),
        morpheme_type TEXT NOT NULL,
        text TEXT NOT NULL,
        origin TEXT,
        created_at TEXT,
        updated_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS morpheme_translations (
        id INTEGER PRIMARY KEY,
        morpheme_id TEXT NOT NULL REFERENCES morphemes(id),
        ui_lang_id TEXT NOT NULL REFERENCES languages(id),
        meaning TEXT NOT NULL
    )""",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_mt_morph_lang ON morpheme_translations(morpheme_id, ui_lang_id)",
    """CREATE TABLE IF NOT EXISTS word_components (
        id INTEGER PRIMARY KEY,
        word_id INTEGER NOT NULL REFERENCES words(id),
        morpheme_id TEXT NOT NULL REFERENCES morphemes(id),
        sequence_order INTEGER NOT NULL
    )""",
    # ── Part 5: Context & Networks ────────────────────────────────────────────
    """CREATE TABLE IF NOT EXISTS example_sentences (
        id INTEGER PRIMARY KEY,
        lang_id TEXT NOT NULL REFERENCES languages(id),
        text TEXT NOT NULL,
        translation_text TEXT,
        audio_url TEXT,
        difficulty_level TEXT,
        source_name TEXT NOT NULL,
        source_reference TEXT,
        audit_rationale TEXT,
        created_at TEXT,
        updated_at TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS sentence_word_links (
        sentence_id INTEGER NOT NULL REFERENCES example_sentences(id),
        word_id INTEGER NOT NULL REFERENCES words(id),
        group_id TEXT,
        span_start INTEGER NOT NULL,
        span_end INTEGER NOT NULL,
        PRIMARY KEY (sentence_id, word_id, span_start)
    )""",
    """CREATE TABLE IF NOT EXISTS word_relations (
        id INTEGER PRIMARY KEY,
        source_word_id INTEGER NOT NULL REFERENCES words(id),
        target_word_id INTEGER NOT NULL REFERENCES words(id),
        relation_type TEXT NOT NULL,
        weight REAL,
        source_name TEXT NOT NULL,
        created_at TEXT,
        updated_at TEXT
    )""",
    # ── Part 6: Grammar Translations & Examples ───────────────────────────────
    """CREATE TABLE IF NOT EXISTS grammar_skill_translations (
        id INTEGER PRIMARY KEY,
        skill_id TEXT NOT NULL REFERENCES grammar_skills(id),
        ui_lang_id TEXT NOT NULL REFERENCES languages(id),
        name TEXT NOT NULL,
        tooltip TEXT NOT NULL
    )""",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_gst_skill_lang ON grammar_skill_translations(skill_id, ui_lang_id)",
    """CREATE TABLE IF NOT EXISTS grammar_skill_examples (
        id INTEGER PRIMARY KEY,
        skill_id TEXT NOT NULL REFERENCES grammar_skills(id),
        word_id INTEGER,
        sentence_id INTEGER,
        is_canonical INTEGER DEFAULT 1,
        display_order INTEGER NOT NULL
    )""",
    # ── Part 7: Meta ──────────────────────────────────────────────────────────
    """CREATE TABLE IF NOT EXISTS _meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )""",
]

# FTS5 虚表 DDL — content='words' 意味着直接索引 words 表中的内容，无需额外存储
_FTS5_DDL = """
    CREATE VIRTUAL TABLE IF NOT EXISTS search_index USING fts5(
        lemma,
        ipa,
        romanization,
        content='words',
        content_rowid='id'
    )
"""


# ──────────────────────────────────────────────────────────────────────────────
# 类型转换辅助函数
# ──────────────────────────────────────────────────────────────────────────────

def _to_sqlite_val(v: Any) -> Any:
    """将 PG 行字段值转换为 SQLite 兼容类型。"""
    if v is None:
        return None
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, datetime):
        return v.isoformat()
    return v


def _row_to_tuple(
    row_mapping: Any,
    columns: list[str],
    overrides: dict | None = None,
) -> tuple:
    """
    将 SQLAlchemy Row Mapping 转换为 SQLite INSERT 参数元组。
    `overrides` 是 manual_overrides.patched_data 的 JSON dict，优先级高于原始值。
    """
    patch = overrides or {}
    return tuple(
        _to_sqlite_val(patch.get(col, row_mapping[col]))
        for col in columns
    )


# ──────────────────────────────────────────────────────────────────────────────
# PG 漏斗临时表
# ──────────────────────────────────────────────────────────────────────────────

def _create_funnel_temp_table(pg_session: Session, active_lang_ids: list[str]) -> int:
    """
    在 PG 中创建临时表 _openlex_export_word_ids，存储所有通过漏斗过滤的 word.id。

    过滤条件：
      - words.lang_id 在 active_lang_ids 中
      - 该词至少有一条 word_sense.concept_id IS NOT NULL（已挂载 Concepticon）
    """
    pg_session.execute(text("DROP TABLE IF EXISTS _openlex_export_word_ids"))
    pg_session.execute(text("""
        CREATE TEMP TABLE _openlex_export_word_ids AS
        SELECT DISTINCT w.id
        FROM words w
        WHERE w.lang_id = ANY(:lang_ids)
          AND EXISTS (
              SELECT 1 FROM word_senses ws
              WHERE ws.word_id = w.id AND ws.concept_id IS NOT NULL
          )
    """), {"lang_ids": active_lang_ids})
    pg_session.execute(text(
        "CREATE INDEX idx_tmp_export_wid ON _openlex_export_word_ids(id)"
    ))
    return pg_session.execute(
        text("SELECT COUNT(*) FROM _openlex_export_word_ids")
    ).scalar_one()


# ──────────────────────────────────────────────────────────────────────────────
# manual_overrides 补丁索引
# ──────────────────────────────────────────────────────────────────────────────

def _build_override_index(pg_session: Session) -> dict[str, dict[int, dict]]:
    """
    加载所有 manual_overrides，返回格式：
        { target_table: { target_id: patched_data_dict } }
    """
    rows = pg_session.execute(
        text("SELECT target_table, target_id, patched_data FROM manual_overrides")
    ).mappings().all()

    index: dict[str, dict[int, dict]] = {}
    for row in rows:
        table = row["target_table"]
        tid = int(row["target_id"])
        data = row["patched_data"]
        if isinstance(data, str):
            data = json.loads(data)
        index.setdefault(table, {})[tid] = data
    return index


# ──────────────────────────────────────────────────────────────────────────────
# 批量写入辅助
# ──────────────────────────────────────────────────────────────────────────────

def _batch_insert(
    conn: sqlite3.Connection,
    table: str,
    columns: list[str],
    rows: list[tuple],
) -> int:
    """批量 INSERT OR IGNORE 到 SQLite，按 _CHUNK_SIZE 分批执行。"""
    if not rows:
        return 0
    placeholders = ",".join("?" * len(columns))
    sql = f"INSERT OR IGNORE INTO {table} ({','.join(columns)}) VALUES ({placeholders})"
    total = 0
    for i in range(0, len(rows), _CHUNK_SIZE):
        chunk = rows[i : i + _CHUNK_SIZE]
        conn.executemany(sql, chunk)
        total += len(chunk)
    return total


# ──────────────────────────────────────────────────────────────────────────────
# 逐表导出函数
# ──────────────────────────────────────────────────────────────────────────────

def _export_languages(
    conn: sqlite3.Connection, pg_session: Session, active_lang_ids: list[str]
) -> int:
    cols = [
        "id", "native_name", "direction", "word_boundaries", "tts_locale",
        "default_theme_hex", "keyboard_matrix", "mechanics_config", "grammar_traits",
        "created_at", "updated_at",
    ]
    rows_pg = pg_session.execute(
        text("SELECT * FROM languages WHERE id = ANY(:ids)"),
        {"ids": active_lang_ids},
    ).mappings().all()
    return _batch_insert(conn, "languages", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_concepts(conn: sqlite3.Connection, pg_session: Session) -> int:
    cols = [
        "id", "concepticon_id", "gloss", "semantic_field", "ontological_category",
        "universal_pos", "definition", "curation_status", "cross_lingual_coverage",
        "created_at", "updated_at",
    ]
    rows_pg = pg_session.execute(text("SELECT * FROM concepts")).mappings().all()
    return _batch_insert(conn, "concepts", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_language_alphabets(
    conn: sqlite3.Connection, pg_session: Session, active_lang_ids: list[str]
) -> int:
    cols = ["id", "lang_id", "char", "uppercase", "is_vowel", "phonetic", "audio_url"]
    rows_pg = pg_session.execute(
        text("SELECT * FROM language_alphabets WHERE lang_id = ANY(:ids)"),
        {"ids": active_lang_ids},
    ).mappings().all()
    return _batch_insert(conn, "language_alphabets", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_language_equivalents(
    conn: sqlite3.Connection, pg_session: Session, active_lang_ids: list[str]
) -> int:
    cols = ["id", "lang_id", "from_char", "to_char"]
    rows_pg = pg_session.execute(
        text("SELECT * FROM language_equivalents WHERE lang_id = ANY(:ids)"),
        {"ids": active_lang_ids},
    ).mappings().all()
    return _batch_insert(conn, "language_equivalents", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_grammar_skills(
    conn: sqlite3.Connection, pg_session: Session, active_lang_ids: list[str]
) -> int:
    cols = [
        "id", "target_lang_id", "condition_dsl", "action_dsl",
        "cefr_level", "authority_source", "created_at", "updated_at",
    ]
    rows_pg = pg_session.execute(
        text("SELECT * FROM grammar_skills WHERE target_lang_id = ANY(:ids)"),
        {"ids": active_lang_ids},
    ).mappings().all()
    return _batch_insert(conn, "grammar_skills", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_concept_tags(conn: sqlite3.Connection, pg_session: Session) -> int:
    cols = ["concept_id", "tag_name"]
    rows_pg = pg_session.execute(text("SELECT * FROM concept_tags")).mappings().all()
    return _batch_insert(conn, "concept_tags", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_words(
    conn: sqlite3.Connection,
    pg_session: Session,
    word_overrides: dict[int, dict],
) -> int:
    cols = [
        "id", "lang_id", "lemma", "pos", "frequency_rank", "frequency_score",
        "ipa", "romanization", "audio_url", "cefr_level",
        "source_name", "source_reference", "audit_rationale", "traits",
        "created_at", "updated_at",
    ]
    # PG 漏斗过滤：通过临时表 JOIN，只拉取已挂载概念的词汇
    rows_pg = pg_session.execute(
        text("""
            SELECT w.* FROM words w
            INNER JOIN _openlex_export_word_ids tmp ON tmp.id = w.id
        """)
    ).mappings().all()
    rows = [_row_to_tuple(r, cols, word_overrides.get(r["id"])) for r in rows_pg]
    return _batch_insert(conn, "words", cols, rows)


def _export_word_senses(conn: sqlite3.Connection, pg_session: Session) -> int:
    cols = [
        "id", "word_id", "concept_id", "is_primary", "sense_frequency_score",
        "created_at", "updated_at",
    ]
    rows_pg = pg_session.execute(
        text("""
            SELECT ws.* FROM word_senses ws
            INNER JOIN _openlex_export_word_ids tmp ON tmp.id = ws.word_id
        """)
    ).mappings().all()
    return _batch_insert(conn, "word_senses", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_concept_definitions(
    conn: sqlite3.Connection,
    pg_session: Session,
    def_overrides: dict[int, dict],
) -> int:
    cols = [
        "id", "word_sense_id", "lang_id", "definition_text",
        "source_name", "source_reference", "created_at", "updated_at",
    ]
    rows_pg = pg_session.execute(
        text("""
            SELECT cd.* FROM concept_definitions cd
            INNER JOIN word_senses ws ON ws.id = cd.word_sense_id
            INNER JOIN _openlex_export_word_ids tmp ON tmp.id = ws.word_id
        """)
    ).mappings().all()
    rows = [_row_to_tuple(r, cols, def_overrides.get(r["id"])) for r in rows_pg]
    return _batch_insert(conn, "concept_definitions", cols, rows)


def _export_word_inflections(
    conn: sqlite3.Connection,
    pg_session: Session,
    infl_overrides: dict[int, dict],
) -> int:
    cols = [
        "id", "word_id", "inflected_form", "ud_features", "source_name",
        "source_reference", "audit_rationale", "traits", "created_at", "updated_at",
    ]
    rows_pg = pg_session.execute(
        text("""
            SELECT wi.* FROM word_inflections wi
            INNER JOIN _openlex_export_word_ids tmp ON tmp.id = wi.word_id
        """)
    ).mappings().all()
    rows = [_row_to_tuple(r, cols, infl_overrides.get(r["id"])) for r in rows_pg]
    return _batch_insert(conn, "word_inflections", cols, rows)


def _export_morphemes(
    conn: sqlite3.Connection, pg_session: Session, active_lang_ids: list[str]
) -> int:
    cols = ["id", "lang_id", "morpheme_type", "text", "origin", "created_at", "updated_at"]
    rows_pg = pg_session.execute(
        text("""
            SELECT DISTINCT m.* FROM morphemes m
            INNER JOIN word_components wc ON wc.morpheme_id = m.id
            INNER JOIN _openlex_export_word_ids tmp ON tmp.id = wc.word_id
        """)
    ).mappings().all()
    return _batch_insert(conn, "morphemes", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_morpheme_translations(conn: sqlite3.Connection, pg_session: Session) -> int:
    cols = ["id", "morpheme_id", "ui_lang_id", "meaning"]
    rows_pg = pg_session.execute(
        text("""
            SELECT mt.* FROM morpheme_translations mt
            WHERE mt.morpheme_id IN (
                SELECT DISTINCT wc.morpheme_id FROM word_components wc
                INNER JOIN _openlex_export_word_ids tmp ON tmp.id = wc.word_id
            )
        """)
    ).mappings().all()
    return _batch_insert(conn, "morpheme_translations", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_word_components(conn: sqlite3.Connection, pg_session: Session) -> int:
    cols = ["id", "word_id", "morpheme_id", "sequence_order"]
    rows_pg = pg_session.execute(
        text("""
            SELECT wc.* FROM word_components wc
            INNER JOIN _openlex_export_word_ids tmp ON tmp.id = wc.word_id
        """)
    ).mappings().all()
    return _batch_insert(conn, "word_components", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_sentence_word_links(conn: sqlite3.Connection, pg_session: Session) -> int:
    cols = ["sentence_id", "word_id", "group_id", "span_start", "span_end"]
    rows_pg = pg_session.execute(
        text("""
            SELECT swl.* FROM sentence_word_links swl
            INNER JOIN _openlex_export_word_ids tmp ON tmp.id = swl.word_id
        """)
    ).mappings().all()
    return _batch_insert(conn, "sentence_word_links", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_example_sentences(
    conn: sqlite3.Connection,
    pg_session: Session,
    sent_overrides: dict[int, dict],
) -> int:
    cols = [
        "id", "lang_id", "text", "translation_text", "audio_url",
        "difficulty_level", "source_name", "source_reference",
        "audit_rationale", "created_at", "updated_at",
    ]
    # 只导出有效词汇关联的例句（通过 sentence_word_links 过滤）
    rows_pg = pg_session.execute(
        text("""
            SELECT DISTINCT es.* FROM example_sentences es
            INNER JOIN sentence_word_links swl ON swl.sentence_id = es.id
            INNER JOIN _openlex_export_word_ids tmp ON tmp.id = swl.word_id
        """)
    ).mappings().all()
    rows = [_row_to_tuple(r, cols, sent_overrides.get(r["id"])) for r in rows_pg]
    return _batch_insert(conn, "example_sentences", cols, rows)


def _export_word_relations(conn: sqlite3.Connection, pg_session: Session) -> int:
    cols = [
        "id", "source_word_id", "target_word_id", "relation_type",
        "weight", "source_name", "created_at", "updated_at",
    ]
    # 仅导出两端都通过漏斗的词汇关系
    rows_pg = pg_session.execute(
        text("""
            SELECT wr.* FROM word_relations wr
            INNER JOIN _openlex_export_word_ids t1 ON t1.id = wr.source_word_id
            INNER JOIN _openlex_export_word_ids t2 ON t2.id = wr.target_word_id
        """)
    ).mappings().all()
    return _batch_insert(conn, "word_relations", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_grammar_skill_translations(
    conn: sqlite3.Connection, pg_session: Session, active_lang_ids: list[str]
) -> int:
    cols = ["id", "skill_id", "ui_lang_id", "name", "tooltip"]
    rows_pg = pg_session.execute(
        text("""
            SELECT gst.* FROM grammar_skill_translations gst
            INNER JOIN grammar_skills gs ON gst.skill_id = gs.id
            WHERE gs.target_lang_id = ANY(:ids)
        """),
        {"ids": active_lang_ids},
    ).mappings().all()
    return _batch_insert(conn, "grammar_skill_translations", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _export_grammar_skill_examples(
    conn: sqlite3.Connection, pg_session: Session, active_lang_ids: list[str]
) -> int:
    cols = ["id", "skill_id", "word_id", "sentence_id", "is_canonical", "display_order"]
    # 过滤：word_id 必须在漏斗集合内（或为 NULL），避免悬挂外键
    rows_pg = pg_session.execute(
        text("""
            SELECT gse.* FROM grammar_skill_examples gse
            INNER JOIN grammar_skills gs ON gse.skill_id = gs.id
            WHERE gs.target_lang_id = ANY(:ids)
              AND (gse.word_id IS NULL OR gse.word_id IN (
                  SELECT id FROM _openlex_export_word_ids
              ))
        """),
        {"ids": active_lang_ids},
    ).mappings().all()
    return _batch_insert(conn, "grammar_skill_examples", cols, [_row_to_tuple(r, cols) for r in rows_pg])


def _build_fts5_index(conn: sqlite3.Connection) -> int:
    """
    基于已导出的 words 表构建 FTS5 全文检索虚表。
    content FTS5 table 直接引用 words 表，不额外存储文本副本。
    """
    conn.execute(_FTS5_DDL)
    # 'rebuild' 命令从 content 表（words）重建整个 FTS 索引
    conn.execute("INSERT INTO search_index(search_index) VALUES('rebuild')")
    count = conn.execute("SELECT COUNT(*) FROM search_index").fetchone()[0]
    return count


def _write_meta(
    conn: sqlite3.Connection,
    version_id: str,
    exported_at: str,
    active_lang_ids: list[str],
    row_counts: dict[str, int],
) -> None:
    """写入 _meta 版本元数据，供下游（Deno/Wasm）识别数据库版本和进行热重载。"""
    meta_rows = [
        ("version_id", version_id),
        ("exported_at", exported_at),
        ("schema_version", "3.3"),
        ("lang_ids", json.dumps(active_lang_ids, ensure_ascii=False)),
        ("row_counts", json.dumps(row_counts, ensure_ascii=False)),
    ]
    conn.executemany(
        "INSERT OR REPLACE INTO _meta(key, value) VALUES (?, ?)", meta_rows
    )


# ──────────────────────────────────────────────────────────────────────────────
# 主导出函数
# ──────────────────────────────────────────────────────────────────────────────

def export_to_sqlite(
    pg_session: Session,
    output_path: Path,
    active_lang_ids: list[str],
    log=None,
) -> dict[str, Any]:
    """
    从 PG 读取数据，经漏斗过滤与补丁覆写，写入 SQLite。

    Args:
        pg_session:       已打开的 SQLAlchemy Session（调用方负责事务管理）
        output_path:      目标 .sqlite 文件路径
        active_lang_ids:  要导出的语言 ISO 639-3 代码列表
        log:              Dagster AssetExecutionContext.log 或 None（回退到 logging）

    Returns:
        {
            "version_id": str,
            "exported_at": str,
            "output_path": str,
            "file_size_mb": float,
            "row_counts": {table_name: int},
        }
    """
    def _log(msg: str):
        if log:
            log.info(msg)
        else:
            logger.info(msg)

    version_id = str(uuid.uuid4())
    exported_at = datetime.now(timezone.utc).isoformat()
    output_path.parent.mkdir(parents=True, exist_ok=True)

    if output_path.exists():
        output_path.unlink()
        _log(f"🗑️  已删除旧 SQLite: {output_path.name}")

    _log(f"📦 [Exporter] 开始导出 → {output_path.name}")
    _log(f"   版本 ID : {version_id}")
    _log(f"   导出语言: {active_lang_ids}")

    conn = sqlite3.connect(str(output_path))
    # 导入期间关闭外键检查以提升写入速度，最后统一验证
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute("PRAGMA cache_size = -65536")   # 64MB 页缓存

    row_counts: dict[str, int] = {}

    try:
        # ── Step 0: 初始化 SQLite Schema ──────────────────────────────────
        _log("Step 0: 初始化 SQLite Schema...")
        for stmt in _SCHEMA_STATEMENTS:
            conn.execute(stmt)
        conn.commit()

        # ── Step 1: 构建 PG 漏斗临时表 ───────────────────────────────────
        _log("Step 1: 构建 PG 漏斗过滤词汇集...")
        valid_count = _create_funnel_temp_table(pg_session, active_lang_ids)
        _log(f"  ✅ 漏斗通过词汇: {valid_count:,} 条")

        # ── Step 2: 加载 manual_overrides 补丁索引 ────────────────────────
        _log("Step 2: 加载手动补丁 (manual_overrides)...")
        override_index = _build_override_index(pg_session)
        total_patches = sum(len(v) for v in override_index.values())
        _log(f"  ✅ 补丁记录: {total_patches:,} 条 (覆盖 {len(override_index)} 张表)")

        # ── Step 3: 逐表导出（按外键依赖顺序） ───────────────────────────
        _log("Step 3: 逐表导出...")

        row_counts["languages"] = _export_languages(conn, pg_session, active_lang_ids)
        _log(f"  ✅ languages               : {row_counts['languages']:>8,}")

        row_counts["concepts"] = _export_concepts(conn, pg_session)
        _log(f"  ✅ concepts                : {row_counts['concepts']:>8,}")

        row_counts["language_alphabets"] = _export_language_alphabets(conn, pg_session, active_lang_ids)
        _log(f"  ✅ language_alphabets      : {row_counts['language_alphabets']:>8,}")

        row_counts["language_equivalents"] = _export_language_equivalents(conn, pg_session, active_lang_ids)
        _log(f"  ✅ language_equivalents    : {row_counts['language_equivalents']:>8,}")

        row_counts["grammar_skills"] = _export_grammar_skills(conn, pg_session, active_lang_ids)
        _log(f"  ✅ grammar_skills          : {row_counts['grammar_skills']:>8,}")

        row_counts["concept_tags"] = _export_concept_tags(conn, pg_session)
        _log(f"  ✅ concept_tags            : {row_counts['concept_tags']:>8,}")

        row_counts["words"] = _export_words(conn, pg_session, override_index.get("words", {}))
        _log(f"  ✅ words (漏斗+补丁)       : {row_counts['words']:>8,}")

        row_counts["word_senses"] = _export_word_senses(conn, pg_session)
        _log(f"  ✅ word_senses             : {row_counts['word_senses']:>8,}")

        row_counts["concept_definitions"] = _export_concept_definitions(
            conn, pg_session, override_index.get("concept_definitions", {})
        )
        _log(f"  ✅ concept_definitions     : {row_counts['concept_definitions']:>8,}")

        row_counts["word_inflections"] = _export_word_inflections(
            conn, pg_session, override_index.get("word_inflections", {})
        )
        _log(f"  ✅ word_inflections        : {row_counts['word_inflections']:>8,}")

        row_counts["morphemes"] = _export_morphemes(conn, pg_session, active_lang_ids)
        _log(f"  ✅ morphemes               : {row_counts['morphemes']:>8,}")

        row_counts["morpheme_translations"] = _export_morpheme_translations(conn, pg_session)
        _log(f"  ✅ morpheme_translations   : {row_counts['morpheme_translations']:>8,}")

        row_counts["word_components"] = _export_word_components(conn, pg_session)
        _log(f"  ✅ word_components         : {row_counts['word_components']:>8,}")

        # example_sentences 必须在 sentence_word_links 之前导出
        row_counts["example_sentences"] = _export_example_sentences(
            conn, pg_session, override_index.get("example_sentences", {})
        )
        _log(f"  ✅ example_sentences       : {row_counts['example_sentences']:>8,}")

        row_counts["sentence_word_links"] = _export_sentence_word_links(conn, pg_session)
        _log(f"  ✅ sentence_word_links     : {row_counts['sentence_word_links']:>8,}")

        row_counts["word_relations"] = _export_word_relations(conn, pg_session)
        _log(f"  ✅ word_relations          : {row_counts['word_relations']:>8,}")

        row_counts["grammar_skill_translations"] = _export_grammar_skill_translations(
            conn, pg_session, active_lang_ids
        )
        _log(f"  ✅ grammar_skill_trans     : {row_counts['grammar_skill_translations']:>8,}")

        row_counts["grammar_skill_examples"] = _export_grammar_skill_examples(
            conn, pg_session, active_lang_ids
        )
        _log(f"  ✅ grammar_skill_examples  : {row_counts['grammar_skill_examples']:>8,}")

        conn.commit()

        # ── Step 4: 构建 FTS5 全文搜索索引 ───────────────────────────────
        _log("Step 4: 构建 FTS5 全文搜索索引...")
        row_counts["search_index"] = _build_fts5_index(conn)
        _log(f"  ✅ search_index (FTS5)     : {row_counts['search_index']:>8,}")

        # ── Step 5: 写入版本元数据 ─────────────────────────────────────────
        _log("Step 5: 写入版本元数据...")
        _write_meta(conn, version_id, exported_at, active_lang_ids, row_counts)
        conn.commit()

        # ── Step 6: 完整性验证 ────────────────────────────────────────────
        _log("Step 6: 完整性验证 (integrity_check)...")
        result = conn.execute("PRAGMA integrity_check").fetchone()[0]
        if result != "ok":
            raise RuntimeError(f"SQLite 完整性校验失败: {result}")
        file_size_mb = output_path.stat().st_size / (1024 * 1024)
        _log(f"✅ 导出完成！总行数: {sum(row_counts.values()):,} | 文件大小: {file_size_mb:.2f} MB")

    except Exception:
        conn.close()
        if output_path.exists():
            output_path.unlink()
        raise
    else:
        conn.close()

    return {
        "version_id": version_id,
        "exported_at": exported_at,
        "output_path": str(output_path),
        "file_size_mb": round(output_path.stat().st_size / (1024 * 1024), 2),
        "row_counts": row_counts,
    }

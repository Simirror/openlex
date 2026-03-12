"""
OpenLex v3.2 - 导出器单元测试

测试 PG → SQLite 漏斗导出器的核心逻辑：
  - 类型转换（_to_sqlite_val）
  - 行转换（_row_to_tuple + manual_overrides 应用）
  - 批量插入（_batch_insert）
  - SQLite Schema 完整建表
  - _write_meta 版本元数据

不依赖真实 PG/MongoDB 连接。
"""
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch
import pytest


# 被测模块
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "data-forge" / "src"))

from data_forge.exporters.core import (
    _to_sqlite_val,
    _row_to_tuple,
    _batch_insert,
    _write_meta,
    _build_override_index,
    _export_words,
    _export_example_sentences,
    _export_sentence_word_links,
    _SCHEMA_STATEMENTS,
    _FTS5_DDL,
)


# ── _to_sqlite_val ────────────────────────────────────────────────────────────

class TestToSqliteVal:
    def test_none_passthrough(self):
        assert _to_sqlite_val(None) is None

    def test_dict_serialized_to_json(self):
        result = _to_sqlite_val({"key": "value", "num": 42})
        assert isinstance(result, str)
        parsed = json.loads(result)
        assert parsed["key"] == "value"

    def test_list_serialized_to_json(self):
        result = _to_sqlite_val([1, 2, 3])
        assert result == "[1, 2, 3]"

    def test_bool_true_becomes_1(self):
        assert _to_sqlite_val(True) == 1

    def test_bool_false_becomes_0(self):
        assert _to_sqlite_val(False) == 0

    def test_datetime_becomes_iso_string(self):
        dt = datetime(2024, 3, 11, 12, 0, 0, tzinfo=timezone.utc)
        result = _to_sqlite_val(dt)
        assert isinstance(result, str)
        assert "2024-03-11" in result

    def test_int_passthrough(self):
        assert _to_sqlite_val(42) == 42

    def test_float_passthrough(self):
        assert _to_sqlite_val(3.14) == 3.14

    def test_str_passthrough(self):
        assert _to_sqlite_val("hello") == "hello"

    def test_unicode_preserved(self):
        assert _to_sqlite_val("你好") == "你好"

    def test_nested_dict_in_list(self):
        val = [{"a": 1}, {"b": 2}]
        result = _to_sqlite_val(val)
        assert isinstance(result, str)
        parsed = json.loads(result)
        assert parsed[0]["a"] == 1


# ── _row_to_tuple ─────────────────────────────────────────────────────────────

class TestRowToTuple:
    def _make_row(self, **kwargs):
        """创建模拟 PG Row Mapping。"""
        return kwargs

    def test_basic_conversion(self):
        row = self._make_row(id=1, lang_id="eng", lemma="dog", is_primary=True)
        result = _row_to_tuple(row, ["id", "lang_id", "lemma", "is_primary"])
        assert result == (1, "eng", "dog", 1)

    def test_override_applied(self):
        row = self._make_row(id=1, ipa="dɒg", lemma="dog")
        override = {"ipa": "/dɔːg/"}  # 手动补丁覆盖 IPA
        result = _row_to_tuple(row, ["id", "lemma", "ipa"], overrides=override)
        assert result[2] == "/dɔːg/"   # 补丁生效
        assert result[1] == "dog"       # 未覆盖的字段保持原值

    def test_override_does_not_affect_other_fields(self):
        row = self._make_row(id=99, lemma="cat", ipa=None)
        override = {"ipa": "/kæt/"}
        result = _row_to_tuple(row, ["id", "lemma", "ipa"], overrides=override)
        assert result[0] == 99
        assert result[1] == "cat"
        assert result[2] == "/kæt/"

    def test_no_override(self):
        row = self._make_row(x=1, y=2)
        result = _row_to_tuple(row, ["x", "y"])
        assert result == (1, 2)

    def test_json_field_serialized(self):
        row = self._make_row(id=1, traits={"pos_detail": "countable"})
        result = _row_to_tuple(row, ["id", "traits"])
        assert isinstance(result[1], str)
        assert "countable" in result[1]


# ── _batch_insert ─────────────────────────────────────────────────────────────

class TestBatchInsert:
    def setup_method(self):
        self.conn = sqlite3.connect(":memory:")
        self.conn.execute("""
            CREATE TABLE test_words (
                id INTEGER PRIMARY KEY,
                lemma TEXT NOT NULL,
                lang_id TEXT NOT NULL
            )
        """)

    def teardown_method(self):
        self.conn.close()

    def test_insert_basic(self):
        rows = [(1, "dog", "eng"), (2, "cat", "eng")]
        n = _batch_insert(self.conn, "test_words", ["id", "lemma", "lang_id"], rows)
        assert n == 2
        count = self.conn.execute("SELECT COUNT(*) FROM test_words").fetchone()[0]
        assert count == 2

    def test_insert_empty_rows_returns_zero(self):
        n = _batch_insert(self.conn, "test_words", ["id", "lemma", "lang_id"], [])
        assert n == 0

    def test_insert_or_ignore_on_conflict(self):
        rows = [(1, "dog", "eng")]
        _batch_insert(self.conn, "test_words", ["id", "lemma", "lang_id"], rows)
        # 再次插入相同 id，应被忽略
        n = _batch_insert(self.conn, "test_words", ["id", "lemma", "lang_id"], rows)
        assert n == 1  # 执行了，但被 IGNORE
        count = self.conn.execute("SELECT COUNT(*) FROM test_words").fetchone()[0]
        assert count == 1  # 数量不变

    def test_large_batch_chunked(self):
        """验证超过 _CHUNK_SIZE 的批次被正确分批插入。"""
        rows = [(i, f"word_{i}", "eng") for i in range(1, 5001)]
        n = _batch_insert(self.conn, "test_words", ["id", "lemma", "lang_id"], rows)
        assert n == 5000
        count = self.conn.execute("SELECT COUNT(*) FROM test_words").fetchone()[0]
        assert count == 5000


# ── SQLite Schema 建表完整性 ──────────────────────────────────────────────────

class TestSchemaCreation:
    def setup_method(self):
        self.conn = sqlite3.connect(":memory:")
        self.conn.execute("PRAGMA foreign_keys = OFF")

    def teardown_method(self):
        self.conn.close()

    def test_all_schema_statements_execute_without_error(self):
        for stmt in _SCHEMA_STATEMENTS:
            self.conn.execute(stmt)
        self.conn.commit()

    def test_expected_tables_exist(self):
        for stmt in _SCHEMA_STATEMENTS:
            self.conn.execute(stmt)
        self.conn.commit()

        tables = {
            row[0] for row in
            self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        expected = {
            "languages", "concepts", "words", "word_senses",
            "concept_definitions", "word_inflections",
            "example_sentences", "sentence_word_links",
            "word_relations", "grammar_skills",
            "grammar_skill_translations", "grammar_skill_examples",
            "language_alphabets", "language_equivalents",
            "concept_tags", "morphemes", "morpheme_translations",
            "word_components", "_meta",
        }
        missing = expected - tables
        assert not missing, f"缺少以下表: {missing}"

    def test_fts5_virtual_table_created(self):
        """FTS5 虚表在有 words 表的情况下可以成功创建。"""
        for stmt in _SCHEMA_STATEMENTS:
            self.conn.execute(stmt)
        # 插入一行 words 数据（FTS5 content 表需存在数据才能 rebuild）
        self.conn.execute(
            "INSERT INTO languages VALUES ('eng','English','ltr','space',NULL,NULL,NULL,NULL,NULL,NULL,NULL)"
        )
        self.conn.execute(
            "INSERT INTO words VALUES (1,'eng','dog','NOUN',NULL,NULL,'/dɒg/',NULL,NULL,NULL,'Kaikki',NULL,NULL,NULL,NULL,NULL)"
        )
        self.conn.execute(_FTS5_DDL)
        self.conn.execute("INSERT INTO search_index(search_index) VALUES('rebuild')")
        count = self.conn.execute("SELECT COUNT(*) FROM search_index").fetchone()[0]
        assert count == 1


# ── _write_meta ───────────────────────────────────────────────────────────────

class TestWriteMeta:
    def setup_method(self):
        self.conn = sqlite3.connect(":memory:")
        self.conn.execute(
            "CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )

    def teardown_method(self):
        self.conn.close()

    def test_meta_written_correctly(self):
        version_id = "test-uuid-1234"
        exported_at = "2024-03-11T00:00:00+00:00"
        langs = ["eng", "zho"]
        counts = {"words": 1000, "concepts": 3000}

        _write_meta(self.conn, version_id, exported_at, langs, counts)
        self.conn.commit()

        rows = {
            row[0]: row[1]
            for row in self.conn.execute("SELECT key, value FROM _meta").fetchall()
        }
        assert rows["version_id"] == version_id
        assert rows["exported_at"] == exported_at
        assert rows["schema_version"] == "3.3"
        assert json.loads(rows["lang_ids"]) == langs
        assert json.loads(rows["row_counts"])["words"] == 1000

    def test_meta_upserts_on_conflict(self):
        _write_meta(self.conn, "v1", "t1", [], {})
        _write_meta(self.conn, "v2", "t2", [], {})
        self.conn.commit()
        version = self.conn.execute(
            "SELECT value FROM _meta WHERE key='version_id'"
        ).fetchone()[0]
        assert version == "v2"


# ══════════════════════════════════════════════════════════════════════════════
# Direction B: 漏斗过滤 + manual_overrides 端到端测试
# 通过 mock PG Session + 真实 SQLite 内存库，验证导出逻辑的关键路径。
# ══════════════════════════════════════════════════════════════════════════════

# ── 共享辅助 ───────────────────────────────────────────────────────────────────

def _make_pg_session(rows: list[dict]) -> MagicMock:
    """构建一个 mock PG Session，其 execute().mappings().all() 返回预设行列表。"""
    mock_session = MagicMock()
    mock_result = MagicMock()
    mock_result.mappings.return_value.all.return_value = rows
    mock_session.execute.return_value = mock_result
    return mock_session


def _setup_export_conn() -> sqlite3.Connection:
    """
    创建含完整导出 Schema 的 SQLite 内存连接。
    禁用外键约束（FK OFF），允许在无父表数据的情况下单独测试子表写入。
    """
    conn = sqlite3.connect(":memory:")
    conn.execute("PRAGMA foreign_keys = OFF")
    for stmt in _SCHEMA_STATEMENTS:
        conn.execute(stmt)
    # 预插入一条 language 行，供 words 外键引用（FK ON 时需要）
    conn.execute(
        "INSERT OR IGNORE INTO languages(id, native_name, direction, word_boundaries) "
        "VALUES ('eng', 'English', 'ltr', 'space')"
    )
    conn.commit()
    return conn


# Word 列定义（与 _export_words 内部一致）
_WORD_COLS = [
    "id", "lang_id", "lemma", "pos", "frequency_rank", "frequency_score",
    "ipa", "romanization", "audio_url", "cefr_level",
    "source_name", "source_reference", "audit_rationale", "traits",
    "created_at", "updated_at",
]

# ExampleSentence 列定义（与 _export_example_sentences 内部一致）
_SENT_COLS = [
    "id", "lang_id", "text", "translation_text", "audio_url",
    "difficulty_level", "source_name", "source_reference",
    "audit_rationale", "created_at", "updated_at",
]

# SentenceWordLink 列定义（与 _export_sentence_word_links 内部一致）
_LINK_COLS = ["sentence_id", "word_id", "group_id", "span_start", "span_end"]


def _make_word_row(**kwargs) -> dict:
    """构建含 None 默认值的 word 行字典，可覆写指定字段。"""
    return {col: None for col in _WORD_COLS} | kwargs


def _make_sent_row(**kwargs) -> dict:
    """构建含 None 默认值的 sentence 行字典，可覆写指定字段。"""
    return {col: None for col in _SENT_COLS} | kwargs


# ── TestBuildOverrideIndex ────────────────────────────────────────────────────

class TestBuildOverrideIndex:
    """验证 _build_override_index 的索引结构构建与边界情况。"""

    def test_basic_structure(self):
        """多张表的多条补丁应正确映射到 {table: {id: patch_dict}}。"""
        rows = [
            {"target_table": "words",            "target_id": 1,  "patched_data": '{"ipa": "/dɔːg/"}'},
            {"target_table": "words",            "target_id": 2,  "patched_data": '{"ipa": "/kæt/"}'},
            {"target_table": "example_sentences", "target_id": 10, "patched_data": '{"text": "corrected"}'},
        ]
        index = _build_override_index(_make_pg_session(rows))
        assert index["words"][1] == {"ipa": "/dɔːg/"}
        assert index["words"][2] == {"ipa": "/kæt/"}
        assert index["example_sentences"][10] == {"text": "corrected"}

    def test_empty_overrides_returns_empty_dict(self):
        index = _build_override_index(_make_pg_session([]))
        assert index == {}

    def test_patched_data_already_dict(self):
        """patched_data 若已是 dict（非 JSON 字符串），应直接使用不再解析。"""
        rows = [{"target_table": "words", "target_id": 5, "patched_data": {"ipa": "/dɒg/"}}]
        index = _build_override_index(_make_pg_session(rows))
        assert index["words"][5] == {"ipa": "/dɒg/"}

    def test_multiple_patches_same_table(self):
        rows = [
            {"target_table": "words", "target_id": 1, "patched_data": '{"lemma": "corrected"}'},
            {"target_table": "words", "target_id": 2, "patched_data": '{"audio_url": "http://x.com/a.mp3"}'},
        ]
        index = _build_override_index(_make_pg_session(rows))
        assert len(index["words"]) == 2

    def test_later_row_overwrites_earlier_same_id(self):
        """同一 (table, id) 的两条补丁，后者覆盖前者（dict 赋值语义）。"""
        rows = [
            {"target_table": "words", "target_id": 1, "patched_data": '{"ipa": "/v1/"}'},
            {"target_table": "words", "target_id": 1, "patched_data": '{"ipa": "/v2/"}'},
        ]
        index = _build_override_index(_make_pg_session(rows))
        assert index["words"][1]["ipa"] == "/v2/"

    def test_cross_table_keys_are_independent(self):
        """不同表的补丁 id 空间相互独立，不应混用。"""
        rows = [
            {"target_table": "words",            "target_id": 1, "patched_data": '{"ipa": "/x/"}'},
            {"target_table": "concept_definitions", "target_id": 1, "patched_data": '{"definition_text": "fixed"}'},
        ]
        index = _build_override_index(_make_pg_session(rows))
        assert index["words"][1] != index["concept_definitions"][1]


# ── TestExportWordsFunnel ─────────────────────────────────────────────────────

class TestExportWordsFunnel:
    """
    验证 _export_words 的漏斗输出与 manual_overrides 覆写行为。
    mock PG Session 模拟漏斗过滤后的结果集（绕过 PG-specific ANY() 语法）。
    """

    def test_words_written_correctly(self):
        """_export_words 应将 mock PG 返回的所有词条写入 SQLite。"""
        conn = _setup_export_conn()
        pg_rows = [
            _make_word_row(id=1, lang_id="eng", lemma="dog", pos="NOUN", source_name="Kaikki"),
            _make_word_row(id=2, lang_id="eng", lemma="cat", pos="NOUN", source_name="Kaikki"),
        ]
        count = _export_words(conn, _make_pg_session(pg_rows), word_overrides={})
        assert count == 2
        assert conn.execute("SELECT COUNT(*) FROM words").fetchone()[0] == 2
        conn.close()

    def test_manual_override_replaces_ipa(self):
        """word_overrides 中的补丁应覆盖目标词条的 IPA 字段。"""
        conn = _setup_export_conn()
        pg_rows = [_make_word_row(id=1, lang_id="eng", lemma="dog", pos="NOUN",
                                  ipa=None, source_name="Kaikki")]
        _export_words(conn, _make_pg_session(pg_rows), word_overrides={1: {"ipa": "/dɔːg/"}})
        ipa = conn.execute("SELECT ipa FROM words WHERE id=1").fetchone()[0]
        assert ipa == "/dɔːg/"
        conn.close()

    def test_override_does_not_affect_other_words(self):
        """补丁只影响目标词条，其他词条保持原值。"""
        conn = _setup_export_conn()
        pg_rows = [
            _make_word_row(id=1, lang_id="eng", lemma="dog", pos="NOUN",
                           ipa="/dɒg/", source_name="Kaikki"),
            _make_word_row(id=2, lang_id="eng", lemma="cat", pos="NOUN",
                           ipa="/kæt/", source_name="Kaikki"),
        ]
        _export_words(conn, _make_pg_session(pg_rows), word_overrides={1: {"ipa": "/dɔːg/"}})
        ipa_dog = conn.execute("SELECT ipa FROM words WHERE id=1").fetchone()[0]
        ipa_cat = conn.execute("SELECT ipa FROM words WHERE id=2").fetchone()[0]
        assert ipa_dog == "/dɔːg/"  # 补丁生效
        assert ipa_cat == "/kæt/"   # 原值保留
        conn.close()

    def test_empty_pg_result_writes_nothing(self):
        conn = _setup_export_conn()
        count = _export_words(conn, _make_pg_session([]), word_overrides={})
        assert count == 0
        assert conn.execute("SELECT COUNT(*) FROM words").fetchone()[0] == 0
        conn.close()

    def test_json_traits_serialized_as_string(self):
        """dict 类型的 traits 字段应被序列化为 JSON 字符串写入 SQLite。"""
        conn = _setup_export_conn()
        pg_rows = [_make_word_row(id=1, lang_id="eng", lemma="run", pos="VERB",
                                  source_name="Kaikki",
                                  traits={"etymology": "Old English 'rinnan'"})]
        _export_words(conn, _make_pg_session(pg_rows), word_overrides={})
        traits = conn.execute("SELECT traits FROM words WHERE id=1").fetchone()[0]
        assert isinstance(traits, str)
        assert "Old English" in traits
        conn.close()

    def test_duplicate_insert_ignored(self):
        """INSERT OR IGNORE 保证重复写入同一 id 不报错、也不产生重复行。"""
        conn = _setup_export_conn()
        pg_row = _make_word_row(id=1, lang_id="eng", lemma="dog", pos="NOUN", source_name="Kaikki")
        _export_words(conn, _make_pg_session([pg_row]), word_overrides={})
        _export_words(conn, _make_pg_session([pg_row]), word_overrides={})  # 重复
        assert conn.execute("SELECT COUNT(*) FROM words").fetchone()[0] == 1
        conn.close()

    def test_override_json_field_via_patch(self):
        """通过 override 注入 JSON traits，验证 _row_to_tuple 的补丁覆写逻辑。"""
        conn = _setup_export_conn()
        pg_rows = [_make_word_row(id=1, lang_id="eng", lemma="swim", pos="VERB",
                                  source_name="Kaikki", traits=None)]
        # 用补丁写入 traits（原来是 None）
        _export_words(conn, _make_pg_session(pg_rows),
                      word_overrides={1: {"traits": {"note": "irregular"}}})
        traits_raw = conn.execute("SELECT traits FROM words WHERE id=1").fetchone()[0]
        assert traits_raw is not None
        assert "irregular" in traits_raw
        conn.close()


# ── TestExportSentencesAndLinks ───────────────────────────────────────────────

class TestExportSentencesAndLinks:
    """
    验证 _export_example_sentences 和 _export_sentence_word_links 的写入行为。
    mock PG Session 模拟漏斗过滤后的结果集。
    """

    def _setup_conn_with_word(self) -> sqlite3.Connection:
        """预插入一条 word，供 sentence_word_links 外键引用（FK OFF 时可省略）。"""
        conn = _setup_export_conn()
        conn.execute(
            "INSERT OR IGNORE INTO words(id, lang_id, lemma, pos, source_name) "
            "VALUES (1, 'eng', 'dog', 'NOUN', 'Kaikki')"
        )
        conn.commit()
        return conn

    def test_example_sentences_written(self):
        conn = self._setup_conn_with_word()
        pg_rows = [
            _make_sent_row(id=1001, lang_id="eng", text="the dog runs", source_name="Tatoeba"),
            _make_sent_row(id=1002, lang_id="eng", text="she has a cat", source_name="Tatoeba"),
        ]
        count = _export_example_sentences(conn, _make_pg_session(pg_rows), sent_overrides={})
        assert count == 2
        assert conn.execute("SELECT COUNT(*) FROM example_sentences").fetchone()[0] == 2
        conn.close()

    def test_sentence_text_override_applied(self):
        """sent_overrides 中的补丁应覆盖 text 字段（纠正错别字场景）。"""
        conn = self._setup_conn_with_word()
        pg_rows = [_make_sent_row(id=2001, lang_id="eng", text="origina text", source_name="Tatoeba")]
        _export_example_sentences(conn, _make_pg_session(pg_rows),
                                   sent_overrides={2001: {"text": "original text"}})
        text = conn.execute("SELECT text FROM example_sentences WHERE id=2001").fetchone()[0]
        assert text == "original text"
        conn.close()

    def test_sentence_idempotent_insert(self):
        """同一 sentence_id 重复导出不产生重复行。"""
        conn = self._setup_conn_with_word()
        pg_rows = [_make_sent_row(id=3001, lang_id="eng", text="the dog", source_name="Tatoeba")]
        _export_example_sentences(conn, _make_pg_session(pg_rows), {})
        _export_example_sentences(conn, _make_pg_session(pg_rows), {})
        assert conn.execute("SELECT COUNT(*) FROM example_sentences").fetchone()[0] == 1
        conn.close()

    def test_sentence_word_links_written(self):
        conn = self._setup_conn_with_word()
        # 先写入父句子
        _export_example_sentences(
            conn,
            _make_pg_session([_make_sent_row(id=4001, lang_id="eng",
                                              text="the dog", source_name="Tatoeba")]),
            {},
        )
        link_rows = [
            {"sentence_id": 4001, "word_id": 1, "group_id": None, "span_start": 4, "span_end": 7}
        ]
        count = _export_sentence_word_links(conn, _make_pg_session(link_rows))
        assert count == 1
        assert conn.execute("SELECT COUNT(*) FROM sentence_word_links").fetchone()[0] == 1
        conn.close()

    def test_sentence_word_links_span_values_stored(self):
        """验证 span_start / span_end 精确存入 SQLite。"""
        conn = self._setup_conn_with_word()
        _export_example_sentences(
            conn,
            _make_pg_session([_make_sent_row(id=5001, lang_id="eng",
                                              text="dog", source_name="Tatoeba")]),
            {},
        )
        link_rows = [
            {"sentence_id": 5001, "word_id": 1, "group_id": None, "span_start": 0, "span_end": 3}
        ]
        _export_sentence_word_links(conn, _make_pg_session(link_rows))
        row = conn.execute(
            "SELECT span_start, span_end FROM sentence_word_links WHERE sentence_id=5001"
        ).fetchone()
        assert row == (0, 3)
        conn.close()

    def test_sentence_word_links_idempotent(self):
        """相同 (sentence_id, word_id, span_start) 重复导出不产生重复行。"""
        conn = self._setup_conn_with_word()
        _export_example_sentences(
            conn,
            _make_pg_session([_make_sent_row(id=6001, lang_id="eng",
                                              text="the dog", source_name="Tatoeba")]),
            {},
        )
        link_rows = [
            {"sentence_id": 6001, "word_id": 1, "group_id": None, "span_start": 4, "span_end": 7}
        ]
        for _ in range(3):
            _export_sentence_word_links(conn, _make_pg_session(link_rows))
        assert conn.execute("SELECT COUNT(*) FROM sentence_word_links").fetchone()[0] == 1
        conn.close()

    def test_empty_pg_returns_zero(self):
        conn = self._setup_conn_with_word()
        assert _export_example_sentences(conn, _make_pg_session([]), {}) == 0
        assert _export_sentence_word_links(conn, _make_pg_session([])) == 0
        conn.close()

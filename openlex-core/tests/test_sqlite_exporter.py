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

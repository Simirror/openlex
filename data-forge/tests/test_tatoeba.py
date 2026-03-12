"""
data-forge/tests/test_tatoeba.py
==================================
测试 Tatoeba 转换器的核心纯函数。

覆盖范围：
  - find_spans_space_sep  空格分隔语言 Span 对齐
  - find_spans_logographic  表意文字 Span 对齐（最长优先）
  - find_spans  统一入口路由
  - build_lemma_index  重复 lemma 取最小 id
  - _iter_tatoeba_docs 迭代逻辑（通过 mongomock，如安装）

不依赖真实数据库连接。
"""
import sqlite3 as _sqlite3
from unittest.mock import patch, MagicMock

import pytest
from sqlalchemy import create_engine, text as _sa_text
from sqlalchemy.orm import Session as _Session

from data_forge.transformers.tatoeba_to_pg import (
    build_lemma_index,
    _upsert_sentences_batch,
    _upsert_links_batch,
    find_spans_space_sep,
    find_spans_logographic,
    find_spans,
    process_lang,
)


# ─── find_spans_space_sep ─────────────────────────────────────────────────────

class TestFindSpaceSep:
    def _idx(self, **kw) -> dict[str, int]:
        """构造 {lemma_lower: word_id} 词形索引。"""
        return kw

    def test_single_match(self):
        index = self._idx(dog=1)
        spans = find_spans_space_sep("I have a dog at home", index)
        assert len(spans) == 1
        word_id, start, end = spans[0]
        assert word_id == 1
        assert "I have a dog at home"[start:end].lower() == "dog"

    def test_multiple_words(self):
        index = self._idx(dog=1, cat=2)
        spans = find_spans_space_sep("she has a dog and a cat", index)
        word_ids = {s[0] for s in spans}
        assert word_ids == {1, 2}

    def test_no_match_returns_empty(self):
        index = self._idx(elephant=99)
        spans = find_spans_space_sep("the cat sat on the mat", index)
        assert spans == []

    def test_case_insensitive_match(self):
        index = self._idx(apple=5)
        spans = find_spans_space_sep("I ate an Apple today", index)
        assert len(spans) == 1
        assert spans[0][0] == 5

    def test_word_boundary_not_substring(self):
        """'cat' 不应匹配 'concatenate' 内部。"""
        index = self._idx(cat=2)
        spans = find_spans_space_sep("concatenate these strings", index)
        # 'cat' 在 'concatenate' 里，但 \w 分词后 token 是 'concatenate'，不匹配
        assert spans == []

    def test_duplicate_same_word_deduplicated(self):
        """同一词条在句子中出现两次，各自有不同 span，但同一词条在同位置只记一次。"""
        index = self._idx(run=1)
        spans = find_spans_space_sep("run and run again", index)
        # 'run' 出现两次，但 word_id 相同，两个不同位置都应记录（key=(word_id, start)）
        assert len(spans) == 2

    def test_span_positions_correct(self):
        text = "the dog runs fast"
        index = self._idx(dog=1, fast=3)
        spans = find_spans_space_sep(text, index)
        spans_by_wid = {s[0]: (s[1], s[2]) for s in spans}
        # "dog" at index 4
        assert text[spans_by_wid[1][0]:spans_by_wid[1][1]].lower() == "dog"
        # "fast" is at index 14
        assert text[spans_by_wid[3][0]:spans_by_wid[3][1]].lower() == "fast"

    def test_short_lemma_still_matched(self):
        """_MIN_LEMMA_LEN=2，单字母不应出现在 index 中，但双字母应匹配。"""
        index = {"go": 10}
        spans = find_spans_space_sep("lets go now", index)
        assert any(s[0] == 10 for s in spans)

    def test_empty_text_returns_empty(self):
        index = self._idx(dog=1)
        assert find_spans_space_sep("", index) == []

    def test_empty_index_returns_empty(self):
        assert find_spans_space_sep("the cat sat on the mat", {}) == []


# ─── find_spans_logographic ───────────────────────────────────────────────────

class TestFindLogographic:
    def test_basic_chinese_match(self):
        # 词形: 学生 (xiésheng)
        index = {"学生": 10}
        spans = find_spans_logographic("这个学生很努力", index)
        assert len(spans) == 1
        word_id, start, end = spans[0]
        assert word_id == 10
        assert "这个学生很努力"[start:end] == "学生"

    def test_longest_first_prevents_overlap(self):
        """'学生' 比 '学' 长，应优先匹配，'学' 的位置被覆盖后不再单独记录。"""
        index = {"学生": 10, "学": 11}
        spans = find_spans_logographic("这个学生很好", index)
        word_ids = [s[0] for s in spans]
        assert 10 in word_ids          # 长词匹配
        assert 11 not in word_ids      # 被覆盖，不记录

    def test_multiple_non_overlapping(self):
        index = {"猫": 1, "狗": 2}
        spans = find_spans_logographic("家里有猫和狗", index)
        word_ids = {s[0] for s in spans}
        assert word_ids == {1, 2}

    def test_repeated_occurrence_in_sentence(self):
        """同一词形在句子中出现多次。"""
        index = {"好": 3}
        spans = find_spans_logographic("好好学习天天向上", index)
        # '好' 出现在 index 0 和 1，但 index 0 被 len=1 覆盖后 index 1 用 start+1 继续搜索
        assert len(spans) >= 1

    def test_no_match_returns_empty(self):
        index = {"蝴蝶": 99}
        spans = find_spans_logographic("这里没有你要的词", index)
        assert spans == []

    def test_empty_text_returns_empty(self):
        index = {"猫": 1}
        assert find_spans_logographic("", index) == []

    def test_sorted_by_span_start(self):
        """结果应按 span_start 升序排列。"""
        index = {"猫": 1, "狗": 2, "鱼": 3}
        spans = find_spans_logographic("猫吃鱼，狗吃骨", index)
        starts = [s[1] for s in spans]
        assert starts == sorted(starts)


# ─── find_spans 路由 ──────────────────────────────────────────────────────────

class TestFindSpansRouter:
    def test_space_boundary_routes_to_space_sep(self):
        index = {"cat": 1}
        spans = find_spans("the cat sat on the mat", index, "space")
        assert len(spans) == 1

    def test_non_space_boundary_routes_to_logographic(self):
        index = {"猫": 1}
        spans = find_spans("家有一只猫", index, "none")
        assert len(spans) == 1

    def test_unknown_boundary_routes_to_logographic(self):
        """任何非 'space' 值都走表意文字路径（安全回退）。"""
        index = {"猫": 1}
        spans = find_spans("家猫", index, "syllable")
        assert len(spans) == 1


# ══════════════════════════════════════════════════════════════════════════════
# 集成测试：build_lemma_index / _upsert_* / process_lang
# 使用 SQLite 内存库（3.24+）替代 PostgreSQL，验证核心写入路径的端到端行为。
# ══════════════════════════════════════════════════════════════════════════════

def _build_minimal_engine():
    """
    含 tatoeba_to_pg 所需最小表结构的 SQLite 内存引擎。
    SQLite 3.24+ 支持 ON CONFLICT DO NOTHING，可替代 PG 行为用于集成测试。
    """
    engine = create_engine("sqlite:///:memory:", future=True)
    with engine.connect() as conn:
        conn.execute(_sa_text("""
            CREATE TABLE words (
                id      INTEGER PRIMARY KEY,
                lang_id TEXT NOT NULL,
                lemma   TEXT NOT NULL,
                pos     TEXT NOT NULL
            )
        """))
        conn.execute(_sa_text("""
            CREATE TABLE example_sentences (
                id               INTEGER PRIMARY KEY,
                lang_id          TEXT NOT NULL,
                text             TEXT NOT NULL,
                source_name      TEXT NOT NULL,
                source_reference TEXT
            )
        """))
        conn.execute(_sa_text("""
            CREATE TABLE sentence_word_links (
                sentence_id INTEGER NOT NULL,
                word_id     INTEGER NOT NULL,
                group_id    TEXT,
                span_start  INTEGER NOT NULL,
                span_end    INTEGER NOT NULL,
                PRIMARY KEY (sentence_id, word_id, span_start)
            )
        """))
        conn.commit()
    return engine


@pytest.fixture
def eng_session():
    """English 测试夹具：words 表预填 dog / cat / run 三个词条。"""
    engine = _build_minimal_engine()
    with _Session(engine) as session:
        session.execute(
            _sa_text("INSERT INTO words VALUES (:id, :lang_id, :lemma, :pos)"),
            [
                {"id": 1, "lang_id": "eng", "lemma": "dog", "pos": "NOUN"},
                {"id": 2, "lang_id": "eng", "lemma": "cat", "pos": "NOUN"},
                {"id": 3, "lang_id": "eng", "lemma": "run", "pos": "VERB"},
            ],
        )
        session.commit()
        yield session


@pytest.fixture
def zho_session():
    """
    Chinese 测试夹具：使用 2+ 字符词形以通过 _MIN_LEMMA_LEN=2 过滤器。
    单字符中文词（如"狗"）会被 build_lemma_index 过滤，因此使用双字词。
    """
    engine = _build_minimal_engine()
    with _Session(engine) as session:
        session.execute(
            _sa_text("INSERT INTO words VALUES (:id, :lang_id, :lemma, :pos)"),
            [
                {"id": 10, "lang_id": "zho", "lemma": "学生", "pos": "NOUN"},
                {"id": 11, "lang_id": "zho", "lemma": "老师", "pos": "NOUN"},
            ],
        )
        session.commit()
        yield session


# ─── TestBuildLemmaIndex ──────────────────────────────────────────────────────

class TestBuildLemmaIndex:
    """验证 build_lemma_index 的词形索引构建逻辑。"""

    def test_returns_correct_mapping(self, eng_session):
        index = build_lemma_index(eng_session, "eng")
        assert index["dog"] == 1
        assert index["cat"] == 2
        assert index["run"] == 3

    def test_returns_empty_for_unknown_lang(self, eng_session):
        index = build_lemma_index(eng_session, "deu")
        assert index == {}

    def test_deduplication_takes_min_id(self):
        """同 lemma 多条记录（大小写不同）时，取 id 最小值（最早入库）。"""
        engine = _build_minimal_engine()
        with _Session(engine) as session:
            session.execute(
                _sa_text("INSERT INTO words VALUES (:id, :lang_id, :lemma, :pos)"),
                [
                    {"id": 5, "lang_id": "eng", "lemma": "fish", "pos": "NOUN"},
                    {"id": 9, "lang_id": "eng", "lemma": "Fish", "pos": "NOUN"},
                ],
            )
            session.commit()
            index = build_lemma_index(session, "eng")
        # LOWER("Fish") == "fish"，MIN(id) = 5
        assert index["fish"] == 5

    def test_single_char_lemma_excluded(self):
        """单字符 lemma（< _MIN_LEMMA_LEN=2）不应进入索引。"""
        engine = _build_minimal_engine()
        with _Session(engine) as session:
            session.execute(
                _sa_text("INSERT INTO words VALUES (:id, :lang_id, :lemma, :pos)"),
                [{"id": 1, "lang_id": "eng", "lemma": "a", "pos": "DET"}],
            )
            session.commit()
            index = build_lemma_index(session, "eng")
        assert "a" not in index

    def test_lang_isolation(self):
        """英德两种语言的词条不应混入对方的索引。"""
        engine = _build_minimal_engine()
        with _Session(engine) as session:
            session.execute(
                _sa_text("INSERT INTO words VALUES (:id, :lang_id, :lemma, :pos)"),
                [
                    {"id": 1, "lang_id": "eng", "lemma": "dog",  "pos": "NOUN"},
                    {"id": 2, "lang_id": "deu", "lemma": "Hund", "pos": "NOUN"},
                ],
            )
            session.commit()
            eng_index = build_lemma_index(session, "eng")
            deu_index = build_lemma_index(session, "deu")
        assert "dog"  in eng_index and "hund" not in eng_index
        assert "hund" in deu_index and "dog"  not in deu_index


# ─── TestUpsertBatches ────────────────────────────────────────────────────────

class TestUpsertBatches:
    """验证 _upsert_sentences_batch 和 _upsert_links_batch 的写入与幂等性。"""

    def test_sentences_batch_writes_rows(self, eng_session):
        rows = [(1001, "eng", "the dog run"), (1002, "eng", "cat and dog")]
        n = _upsert_sentences_batch(eng_session, rows)
        assert n == 2
        count = eng_session.execute(
            _sa_text("SELECT COUNT(*) FROM example_sentences")
        ).scalar()
        assert count == 2

    def test_sentences_batch_idempotent(self, eng_session):
        """相同 id 重复插入时 ON CONFLICT DO NOTHING 保证无重复行。"""
        rows = [(2001, "eng", "the dog sleeps")]
        _upsert_sentences_batch(eng_session, rows)
        _upsert_sentences_batch(eng_session, rows)  # 第二次应被忽略
        count = eng_session.execute(
            _sa_text("SELECT COUNT(*) FROM example_sentences")
        ).scalar()
        assert count == 1

    def test_sentences_source_name_is_tatoeba(self, eng_session):
        """所有插入的例句 source_name 应固定为 'Tatoeba'。"""
        _upsert_sentences_batch(eng_session, [(3001, "eng", "the cat runs")])
        name = eng_session.execute(
            _sa_text("SELECT source_name FROM example_sentences WHERE id=3001")
        ).scalar()
        assert name == "Tatoeba"

    def test_empty_sentences_batch_returns_zero(self, eng_session):
        assert _upsert_sentences_batch(eng_session, []) == 0

    def test_links_batch_writes_rows(self, eng_session):
        _upsert_sentences_batch(eng_session, [(4001, "eng", "the dog run")])
        rows = [
            (4001, 1, 4, 7),   # "dog" span
            (4001, 3, 8, 11),  # "run" span
        ]
        n = _upsert_links_batch(eng_session, rows)
        assert n == 2
        count = eng_session.execute(
            _sa_text("SELECT COUNT(*) FROM sentence_word_links")
        ).scalar()
        assert count == 2

    def test_links_batch_idempotent(self, eng_session):
        """相同复合主键的 links 重复插入应被忽略。"""
        _upsert_sentences_batch(eng_session, [(5001, "eng", "the cat")])
        rows = [(5001, 2, 4, 7)]
        _upsert_links_batch(eng_session, rows)
        _upsert_links_batch(eng_session, rows)  # 重复
        count = eng_session.execute(
            _sa_text("SELECT COUNT(*) FROM sentence_word_links")
        ).scalar()
        assert count == 1

    def test_empty_links_batch_returns_zero(self, eng_session):
        assert _upsert_links_batch(eng_session, []) == 0


# ─── TestProcessLang ─────────────────────────────────────────────────────────

class TestProcessLang:
    """全链路集成测试：mock MongoDB → find_spans → SQLite（替代 PG）写入。"""

    @staticmethod
    def _mock_iter(docs: list[dict]):
        """patch _iter_tatoeba_docs，令其产出预设文档，绕过真实 MongoDB。"""
        return patch(
            "data_forge.transformers.tatoeba_to_pg._iter_tatoeba_docs",
            return_value=iter(docs),
        )

    def test_normal_flow_writes_sentences_and_links(self, eng_session):
        """正常路径：含命中词的例句写入 example_sentences + sentence_word_links。"""
        docs = [
            {"_id": 1001, "text": "the dog and cat run"},
            {"_id": 1002, "text": "cat run away"},
        ]
        with self._mock_iter(docs):
            stats = process_lang("eng", "space", MagicMock(), eng_session)

        sent_count = eng_session.execute(
            _sa_text("SELECT COUNT(*) FROM example_sentences")
        ).scalar()
        link_count = eng_session.execute(
            _sa_text("SELECT COUNT(*) FROM sentence_word_links")
        ).scalar()
        assert sent_count == 2
        assert link_count >= 3        # "dog", "cat", "run" 各至少命中一次
        assert stats["sentences_written"] == 2
        assert stats["skipped_no_span"] == 0

    def test_sentence_with_no_span_is_skipped(self, eng_session):
        """无任何词汇命中的例句不写入数据库，计入 skipped_no_span。"""
        docs = [
            {"_id": 2001, "text": "the dog run"},
            {"_id": 2002, "text": "xyz qwerty zxcv nope"},  # 无命中
        ]
        with self._mock_iter(docs):
            stats = process_lang("eng", "space", MagicMock(), eng_session)

        sent_count = eng_session.execute(
            _sa_text("SELECT COUNT(*) FROM example_sentences")
        ).scalar()
        assert sent_count == 1
        assert stats["sentences_written"] == 1
        assert stats["skipped_no_span"] == 1

    def test_empty_words_table_returns_early(self):
        """words 表为空时，应提前返回零，不产生任何 DB 写入。"""
        engine = _build_minimal_engine()
        with _Session(engine) as session:
            with self._mock_iter([{"_id": 3001, "text": "the dog run"}]):
                stats = process_lang("eng", "space", MagicMock(), session)
        assert stats["sentences_written"] == 0
        assert stats["links_written"] == 0

    def test_idempotency_same_tatoeba_id(self, eng_session):
        """相同 Tatoeba ID 重复运行，ON CONFLICT DO NOTHING 确保无重复行。"""
        docs = [{"_id": 4001, "text": "the dog run"}]
        with self._mock_iter(docs):
            process_lang("eng", "space", MagicMock(), eng_session)
        with patch(
            "data_forge.transformers.tatoeba_to_pg._iter_tatoeba_docs",
            return_value=iter(docs),
        ):
            process_lang("eng", "space", MagicMock(), eng_session)

        sent_count = eng_session.execute(
            _sa_text("SELECT COUNT(*) FROM example_sentences")
        ).scalar()
        assert sent_count == 1  # 同 id 只保留一条

    def test_span_positions_match_source_text(self, eng_session):
        """sentence_word_links 的 span_start/end 应定位到原文的正确词形。"""
        text = "dog and cat run"
        docs = [{"_id": 5001, "text": text}]
        with self._mock_iter(docs):
            process_lang("eng", "space", MagicMock(), eng_session)

        links = eng_session.execute(
            _sa_text(
                "SELECT word_id, span_start, span_end "
                "FROM sentence_word_links WHERE sentence_id=5001"
            )
        ).all()
        assert len(links) >= 1
        for _, start, end in links:
            extracted = text[start:end].lower()
            assert extracted in {"dog", "cat", "run"}

    def test_chinese_logographic_path(self, zho_session):
        """中文路径（word_boundaries='none'）：表意文字 Span 对齐正常写入。"""
        docs = [
            {"_id": 6001, "text": "这个学生很努力"},   # 含"学生"
            {"_id": 6002, "text": "我是老师"},          # 含"老师"
            {"_id": 6003, "text": "这里没有匹配词abc"},  # 无命中
        ]
        with patch(
            "data_forge.transformers.tatoeba_to_pg._iter_tatoeba_docs",
            return_value=iter(docs),
        ):
            stats = process_lang("zho", "none", MagicMock(), zho_session)

        assert stats["sentences_written"] == 2
        assert stats["skipped_no_span"] == 1

    def test_returns_all_required_stat_keys(self, eng_session):
        """返回的统计字典必须包含所有约定键。"""
        with self._mock_iter([]):
            stats = process_lang("eng", "space", MagicMock(), eng_session)
        assert "sentences_written" in stats
        assert "links_written"     in stats
        assert "skipped_no_span"   in stats

    def test_all_written_sentences_have_at_least_one_link(self, eng_session):
        """每条写入的 example_sentence 都必须在 sentence_word_links 中有记录。"""
        docs = [
            {"_id": 7001, "text": "the dog run"},
            {"_id": 7002, "text": "cat is near"},
        ]
        with self._mock_iter(docs):
            process_lang("eng", "space", MagicMock(), eng_session)

        sent_ids = {
            row[0] for row in
            eng_session.execute(_sa_text("SELECT id FROM example_sentences")).all()
        }
        linked_ids = {
            row[0] for row in
            eng_session.execute(
                _sa_text("SELECT DISTINCT sentence_id FROM sentence_word_links")
            ).all()
        }
        assert sent_ids == linked_ids

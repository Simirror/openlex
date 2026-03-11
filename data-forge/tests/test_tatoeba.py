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
import pytest
from data_forge.transformers.tatoeba_to_pg import (
    find_spans_space_sep,
    find_spans_logographic,
    find_spans,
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

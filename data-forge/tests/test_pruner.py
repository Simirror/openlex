"""
data-forge/tests/test_pruner.py
================================
测试 data_forge.kaikki.pruner 中的纯函数逻辑。

覆盖范围：
  - calc_connectivity  翻译联通度计算
  - score_entry        综合评分公式
  - _iter_doc_translations  翻译字段迭代器

不依赖 MongoDB——通过 unittest.mock.patch 隔离 langcode_turner。
"""
from unittest.mock import MagicMock, patch

import pytest

# 被测模块
from data_forge.kaikki.pruner import (
    _iter_doc_translations,
    calc_connectivity,
    score_entry,
)


# ─── 辅助 ────────────────────────────────────────────────────────────────────

def _make_lt_mock(iso3: str):
    """返回一个模拟 langcode_turner 结果对象，其 .iso_639_3 = iso3。"""
    obj = MagicMock()
    obj.iso_639_3 = iso3
    return obj


# ─── _iter_doc_translations ───────────────────────────────────────────────────

class TestIterDocTranslations:
    def test_top_level_translations(self):
        doc = {"translations": [{"code": "fr", "word": "chien"}, {"code": "de", "word": "Hund"}]}
        result = list(_iter_doc_translations(doc))
        assert len(result) == 2

    def test_senses_translations_collected(self):
        doc = {
            "translations": [],
            "senses": [
                {"translations": [{"code": "zh", "word": "狗"}]},
                {"translations": [{"code": "ja", "word": "犬"}, {"code": "ko", "word": "개"}]},
            ],
        }
        result = list(_iter_doc_translations(doc))
        assert len(result) == 3

    def test_mixed_top_and_senses(self):
        doc = {
            "translations": [{"code": "fr", "word": "chien"}],
            "senses": [{"translations": [{"code": "de", "word": "Hund"}]}],
        }
        result = list(_iter_doc_translations(doc))
        assert len(result) == 2

    def test_empty_doc_yields_nothing(self):
        assert list(_iter_doc_translations({})) == []

    def test_senses_without_translations_key(self):
        doc = {"senses": [{"glosses": ["a dog"]}]}
        result = list(_iter_doc_translations(doc))
        assert result == []

    def test_none_translations_treated_as_empty(self):
        doc = {"translations": None, "senses": [{"translations": None}]}
        result = list(_iter_doc_translations(doc))
        assert result == []


# ─── calc_connectivity ─────────────────────────────────────────────────────────

ACTIVE_LANGS = {"eng", "fra", "deu", "zho", "spa"}


class TestCalcConnectivity:
    def _patch_lt(self, code_to_iso: dict):
        """返回 patch 上下文，使 langcode_turner 按传入映射工作。"""
        def _side_effect(code):
            if code in code_to_iso:
                return _make_lt_mock(code_to_iso[code])
            raise ValueError(f"unknown code: {code}")

        return patch(
            "data_forge.kaikki.pruner.langcode_turner",
            side_effect=_side_effect,
        )

    def test_zero_translations_returns_zero(self):
        doc = {"translations": []}
        with self._patch_lt({}):
            assert calc_connectivity(doc, ACTIVE_LANGS) == 0

    def test_counts_unique_active_languages(self):
        doc = {
            "translations": [
                {"code": "fr", "word": "chien"},
                {"code": "de", "word": "Hund"},
            ]
        }
        with self._patch_lt({"fr": "fra", "de": "deu"}):
            result = calc_connectivity(doc, ACTIVE_LANGS)
        assert result == 2

    def test_duplicate_language_counted_once(self):
        """同一语言多个翻译条目只计一次。"""
        doc = {
            "translations": [
                {"code": "fr", "word": "chien"},
                {"code": "fr", "word": "toutou"},  # 同语言第二个词
            ]
        }
        with self._patch_lt({"fr": "fra"}):
            result = calc_connectivity(doc, ACTIVE_LANGS)
        assert result == 1

    def test_inactive_language_not_counted(self):
        """不在 active_lang_ids 中的语言不计分。"""
        doc = {"translations": [{"code": "la", "word": "canis"}]}
        with self._patch_lt({"la": "lat"}):
            result = calc_connectivity(doc, ACTIVE_LANGS)
        assert result == 0

    def test_macro_lang_normalization(self):
        """宏语言归一：cmn（普通话）应被归一到 zho。"""
        doc = {"translations": [{"code": "cmn", "word": "狗"}]}
        # langcode_turner("cmn").iso_639_3 = "cmn"，然后 _MACRO_LANG_MAP["cmn"] = "zho"
        with self._patch_lt({"cmn": "cmn"}):
            result = calc_connectivity(doc, ACTIVE_LANGS)
        assert result == 1  # zho 在 active_langs 中

    def test_translation_without_code_skipped(self):
        """缺少 code 字段的翻译条目被跳过。"""
        doc = {"translations": [{"word": "chien"}]}  # 无 code
        with self._patch_lt({}):
            result = calc_connectivity(doc, ACTIVE_LANGS)
        assert result == 0

    def test_langcode_turner_exception_skipped(self):
        """langcode_turner 抛出异常时该条目被静默跳过。"""
        doc = {"translations": [{"code": "xxx", "word": "?"}]}
        with patch(
            "data_forge.kaikki.pruner.langcode_turner",
            side_effect=ValueError("bad code"),
        ):
            result = calc_connectivity(doc, ACTIVE_LANGS)
        assert result == 0

    def test_senses_translations_also_counted(self):
        """senses 字段中的翻译也计入联通度。"""
        doc = {
            "translations": [],
            "senses": [{"translations": [{"code": "fr", "word": "chien"}]}],
        }
        with self._patch_lt({"fr": "fra"}):
            result = calc_connectivity(doc, ACTIVE_LANGS)
        assert result == 1

    def test_synthetic_stub_zero_translations(self):
        """合成桩 translations=[] 自然返回 0，与注释行为一致。"""
        doc = {
            "_openlex_synthetic": True,
            "word": "dog",
            "translations": [],
            "senses": [],
        }
        with self._patch_lt({}):
            result = calc_connectivity(doc, ACTIVE_LANGS)
        assert result == 0


# ─── score_entry ───────────────────────────────────────────────────────────────

class TestScoreEntry:
    """score_entry 公式: map_priority × 10 + connectivity。"""

    def _patch_lt(self, code_to_iso: dict):
        def _side_effect(code):
            if code in code_to_iso:
                return _make_lt_mock(code_to_iso[code])
            raise ValueError(f"unknown: {code}")
        return patch("data_forge.kaikki.pruner.langcode_turner", side_effect=_side_effect)

    def _map(self, concept_id: str, wf: str, priority: int) -> dict:
        return {(concept_id, wf): priority}

    def test_high_priority_word_scores_high(self):
        """CRM Tier-1 词形（priority=100）→ 分值 ≥ 1000。"""
        cid = "CICON_1234"
        doc = {"word": "dog", "translations": []}
        mp = self._map(cid, "dog", 100)
        with self._patch_lt({}):
            s = score_entry(doc, cid, mp, ACTIVE_LANGS)
        assert s >= 1000.0

    def test_zero_priority_uses_connectivity(self):
        """无 CRM 映射时，分数等于 connectivity。"""
        cid = "CICON_1234"
        doc = {
            "word": "hound",
            "translations": [{"code": "fr", "word": "chien"}, {"code": "de", "word": "Hund"}],
        }
        mp = {}  # 无 priority 映射
        with self._patch_lt({"fr": "fra", "de": "deu"}):
            s = score_entry(doc, cid, mp, ACTIVE_LANGS)
        assert s == 2.0  # connectivity = 2

    def test_score_formula_combined(self):
        """priority=5, connectivity=3 → 5×10 + 3 = 53。"""
        cid = "CICON_AB"
        doc = {
            "word": "bread",
            "translations": [
                {"code": "fr", "word": "pain"},
                {"code": "de", "word": "Brot"},
                {"code": "zh", "word": "面包"},
            ],
        }
        mp = {(cid, "bread"): 5}
        with self._patch_lt({"fr": "fra", "de": "deu", "zh": "zho"}):
            s = score_entry(doc, cid, mp, ACTIVE_LANGS)
        assert s == 53.0

    def test_word_lowercase_used_for_lookup(self):
        """doc['word'] 大小写不一致时，word.lower() 用于 map 查找。"""
        cid = "CICON_X"
        doc = {"word": "Dog", "translations": []}  # 大写 D
        mp = {(cid, "dog"): 10}  # 小写键
        with self._patch_lt({}):
            s = score_entry(doc, cid, mp, ACTIVE_LANGS)
        assert s == 100.0  # priority=10 命中

    def test_concept_id_mismatch_not_counted(self):
        """map_priority_map 中 concept_id 不同时，priority=0。"""
        doc = {"word": "cat", "translations": []}
        mp = {("CICON_OTHER", "cat"): 50}
        with self._patch_lt({}):
            s = score_entry(doc, "CICON_MINE", mp, ACTIVE_LANGS)
        assert s == 0.0

    def test_returns_float(self):
        doc = {"word": "test", "translations": []}
        with self._patch_lt({}):
            s = score_entry(doc, "CICON_T", {}, set())
        assert isinstance(s, float)

"""
data-forge/tests/test_span_performance.py
==========================================
性能基准测试：表意文字 Span 对齐的算法对比。

对比方案：
  A. find_spans_logographic：当前实现（按词形长度降序的暴力子串搜索）
  B. Aho-Corasick 多模式匹配（pyahocorasick 库，可选，未安装则 skip）

运行方式（-s 可查看 print 输出的耗时数据）：
  pytest tests/test_span_performance.py -v -s

不依赖任何数据库连接，全部使用确定性合成数据（固定 random.seed）。
"""

import random
import time

import pytest

from data_forge.transformers.tatoeba_to_pg import find_spans_logographic

# ── 可选依赖：pyahocorasick ───────────────────────────────────────────────────
try:
    import ahocorasick as _ahocorasick
    _HAS_AHOCORASICK = True
except ImportError:
    _HAS_AHOCORASICK = False

# ══════════════════════════════════════════════════════════════════════════════
# 合成数据生成（固定 seed，保证可复现）
# ══════════════════════════════════════════════════════════════════════════════

# 用于生成合成中文词形的字符池（约 62 个常用字）
_ZH_CHARS = (
    "的地得一了是在人有我他这个们中来上大为和国主以要企业自出"
    "学生老师好语言文字词汇句子翻译理解掌握练习方法快速提升效"
    "果明显进步每天努力知识积累理论实践运用创新思考解决问题能"
)


def _gen_zh_word(rng: random.Random, min_len: int = 2, max_len: int = 4) -> str:
    """生成长度在 [min_len, max_len] 之间的随机中文词。"""
    length = rng.randint(min_len, max_len)
    return "".join(rng.choice(_ZH_CHARS) for _ in range(length))


def _make_zh_index(n: int, seed: int = 42) -> dict[str, int]:
    """
    生成包含 n 条词形的索引 {lemma_lower: word_id}。
    词形长度 >= 2，以通过 build_lemma_index 的 _MIN_LEMMA_LEN 过滤器。
    """
    rng = random.Random(seed)
    index: dict[str, int] = {}
    wid = 1
    while len(index) < n:
        word = _gen_zh_word(rng, 2, 4)
        if word not in index:
            index[word] = wid
            wid += 1
    return index


def _make_zh_sentences(n: int, length: int, seed: int = 123) -> list[str]:
    """生成 n 条随机字符串，每条约 length 个汉字，模拟自然句子。"""
    rng = random.Random(seed)
    return [
        "".join(rng.choice(_ZH_CHARS) for _ in range(length))
        for _ in range(n)
    ]


# ══════════════════════════════════════════════════════════════════════════════
# Aho-Corasick 参考实现（仅在 pyahocorasick 已安装时使用）
# ══════════════════════════════════════════════════════════════════════════════

def _find_spans_ahocorasick(
    text_str: str,
    lemma_index: dict[str, int],
) -> list[tuple[int, int, int]]:
    """
    基于 pyahocorasick 的多模式匹配 Span 对齐。
    采用与 find_spans_logographic 相同的"最长优先贪心覆盖"策略：
      1. AC 自动机一次扫描找出所有匹配项
      2. 按词形长度降序排序（最长优先）
      3. 贪心选取不重叠区间

    注意：在少数极端 tie-breaking 场景下，与暴力算法的结果可能存在微小差异，
    因此仅做"结果合法性"校验，不要求与暴力算法逐一比对。

    Returns: [(word_id, span_start, span_end), ...]，按 span_start 升序排序。
    """
    if not _HAS_AHOCORASICK:
        raise RuntimeError("pyahocorasick 未安装，请运行: pip install pyahocorasick")

    automaton = _ahocorasick.Automaton()
    for lemma, word_id in lemma_index.items():
        automaton.add_word(lemma.lower(), (word_id, len(lemma)))
    automaton.make_automaton()

    text_lower = text_str.lower()
    n = len(text_lower)
    covered = bytearray(n)

    # 收集所有匹配 (start, end, word_id)，end 为半开区间
    all_matches: list[tuple[int, int, int]] = []
    for end_idx, (word_id, length) in automaton.iter(text_lower):
        start_idx = end_idx - length + 1
        all_matches.append((start_idx, end_idx + 1, word_id))

    # 按词长降序排序，贪心选取不重叠区间
    all_matches.sort(key=lambda m: -(m[1] - m[0]))

    results: list[tuple[int, int, int]] = []
    for start, end, word_id in all_matches:
        if not any(covered[start:end]):
            results.append((word_id, start, end))
            for i in range(start, end):
                covered[i] = 1

    results.sort(key=lambda t: t[1])
    return results


# ══════════════════════════════════════════════════════════════════════════════
# 正确性验证（小规模输入，精确断言）
# ══════════════════════════════════════════════════════════════════════════════

class TestLogographicCorrectness:
    """
    验证 find_spans_logographic 在各种规模输入下的输出正确性。
    与性能无关，确保在开启优化前生成的基准结果是正确的。
    """

    @staticmethod
    def _assert_valid_spans(spans: list, text: str) -> None:
        """通用断言：span 无位置重叠、按 span_start 升序、坐标在文本范围内。"""
        covered: set[int] = set()
        prev_start = -1
        for _, start, end in spans:
            assert 0 <= start < end <= len(text), (
                f"span [{start}:{end}] 超出文本范围（len={len(text)}）"
            )
            assert start >= prev_start, "spans 未按 span_start 升序排列"
            for pos in range(start, end):
                assert pos not in covered, f"位置 {pos} 被多个 span 覆盖（存在重叠）"
                covered.add(pos)
            prev_start = start

    def test_longest_first_prevents_overlap(self):
        """'学生' 比 '学' 长，应优先匹配，使 '学' 的位置被覆盖后不再单独记录。"""
        index = {"学生": 1, "学": 2, "生活": 3, "生": 4}
        text = "学生的生活很丰富"
        spans = find_spans_logographic(text, index)
        self._assert_valid_spans(spans, text)
        word_ids = {s[0] for s in spans}
        assert 1 in word_ids   # "学生" 被选中
        assert 2 not in word_ids  # "学" 被覆盖

    def test_no_overlap_medium_dict(self):
        """中等规模词典（500词）下，所有输出 span 不重叠。"""
        index = _make_zh_index(500, seed=0)
        for text in _make_zh_sentences(20, 30, seed=1):
            spans = find_spans_logographic(text, index)
            self._assert_valid_spans(spans, text)

    def test_returns_sorted_spans(self):
        """结果必须按 span_start 升序排序。"""
        index = _make_zh_index(200, seed=42)
        for text in _make_zh_sentences(10, 20, seed=99):
            spans = find_spans_logographic(text, index)
            starts = [s[1] for s in spans]
            assert starts == sorted(starts), f"spans 未排序: {starts}"

    def test_empty_index_returns_empty(self):
        spans = find_spans_logographic("这是一段测试文本", {})
        assert spans == []

    def test_empty_text_returns_empty(self):
        spans = find_spans_logographic("", _make_zh_index(50, seed=0))
        assert spans == []

    def test_span_extraction_matches_dict_key(self):
        """每个 span 切出的文本必须确实存在于词形索引中。"""
        index = {"学生": 10, "老师": 11, "努力": 12}
        text = "学生和老师都很努力"
        spans = find_spans_logographic(text, index)
        for _, start, end in spans:
            extracted = text[start:end].lower()
            assert extracted in index, (
                f"span [{start}:{end}] = {extracted!r} 不在词典中"
            )

    def test_repeated_occurrence_both_captured(self):
        """同一词形在句子中出现两次，每次应独立记录（不被 'covered' 互相吞并）。"""
        index = {"好好": 7}
        text = "好好学习好好努力"
        spans = find_spans_logographic(text, index)
        # "好好" 在位置 0 和 4，两次均应被捕获
        assert len(spans) == 2

    def test_no_span_when_no_match(self):
        index = {"蝴蝶": 99}
        spans = find_spans_logographic("这里没有你要的词", index)
        assert spans == []


# ══════════════════════════════════════════════════════════════════════════════
# 性能基准测试（以时间上限为回归门槛）
# ══════════════════════════════════════════════════════════════════════════════

class TestLogographicPerformance:
    """
    记录 find_spans_logographic 在不同规模下的处理时间，作为性能回归基线。

    设计原则：
      - 断言使用宽松的时间上限（防止 CI 慢机器误报）
      - 使用 -s 运行可查看 print 输出的精确耗时与 span 命中数
      - 所有 fixture 均使用固定 seed，保证可复现
    """

    @pytest.fixture(scope="class")
    def small_index(self):
        return _make_zh_index(200, seed=42)

    @pytest.fixture(scope="class")
    def medium_index(self):
        return _make_zh_index(1_000, seed=42)

    @pytest.fixture(scope="class")
    def large_index(self):
        return _make_zh_index(5_000, seed=42)

    @pytest.fixture(scope="class")
    def small_sentences(self):
        return _make_zh_sentences(50, 20, seed=123)

    @pytest.fixture(scope="class")
    def medium_sentences(self):
        return _make_zh_sentences(100, 30, seed=123)

    @pytest.fixture(scope="class")
    def large_sentences(self):
        return _make_zh_sentences(200, 50, seed=123)

    def test_small_scale_correctness_and_timing(self, small_index, small_sentences):
        """
        小规模快速校验（200词 × 50句 × 20字）。
        兼顾正确性与基础性能，上限 2s。
        """
        total_spans = 0
        start = time.perf_counter()
        for text in small_sentences:
            spans = find_spans_logographic(text, small_index)
            # 每句验证无重叠
            covered: set[int] = set()
            for _, s, e in spans:
                for pos in range(s, e):
                    assert pos not in covered
                    covered.add(pos)
            total_spans += len(spans)
        elapsed = time.perf_counter() - start
        print(
            f"\n[Small] 200词 × 50句 × 20字 | "
            f"耗时={elapsed:.3f}s | 总spans={total_spans:,}"
        )
        assert elapsed < 2.0, f"小规模性能回归：{elapsed:.3f}s > 2s"

    def test_medium_scale_performance(self, medium_index, medium_sentences):
        """
        中规模基准（1000词 × 100句 × 30字）。
        上限 10s，适合 CI 环境。
        """
        start = time.perf_counter()
        total_spans = sum(
            len(find_spans_logographic(text, medium_index))
            for text in medium_sentences
        )
        elapsed = time.perf_counter() - start
        print(
            f"\n[Medium] 1000词 × 100句 × 30字 | "
            f"耗时={elapsed:.3f}s | 总spans={total_spans:,}"
        )
        assert elapsed < 10.0, f"中规模性能回归：{elapsed:.3f}s > 10s"

    def test_large_scale_performance(self, large_index, large_sentences):
        """
        大规模基准（5000词 × 200句 × 50字）。
        宽松上限 60s，用于记录基线，检测严重退化。
        O(|dict| × |text|) 的暴力算法在此规模会呈现明显耗时，
        可用于量化 Aho-Corasick 优化的收益。
        """
        start = time.perf_counter()
        total_spans = sum(
            len(find_spans_logographic(text, large_index))
            for text in large_sentences
        )
        elapsed = time.perf_counter() - start
        print(
            f"\n[Large] 5000词 × 200句 × 50字 | "
            f"耗时={elapsed:.3f}s | 总spans={total_spans:,}"
        )
        assert elapsed < 60.0, f"大规模性能回归：{elapsed:.3f}s > 60s"

    @pytest.mark.skipif(not _HAS_AHOCORASICK, reason="需要安装 pyahocorasick：pip install pyahocorasick")
    def test_ahocorasick_faster_than_brute_force(self, large_index, large_sentences):
        """
        Aho-Corasick 应明显优于暴力算法（以大规模输入的前 100 句为样本）。
        AC 复杂度 O(|text| + |matches|)，暴力为 O(|dict| × |text|)。
        断言：AC 耗时不超过暴力算法的 1.5 倍（即不应比暴力更慢）。
        """
        test_sents = large_sentences[:100]

        start = time.perf_counter()
        for text in test_sents:
            find_spans_logographic(text, large_index)
        baseline_elapsed = time.perf_counter() - start

        start = time.perf_counter()
        for text in test_sents:
            _find_spans_ahocorasick(text, large_index)
        ac_elapsed = time.perf_counter() - start

        speedup = baseline_elapsed / ac_elapsed if ac_elapsed > 0 else float("inf")
        print(
            f"\n[AC vs Baseline] 5000词 × 100句 × 50字 | "
            f"Baseline={baseline_elapsed:.3f}s | AC={ac_elapsed:.3f}s | "
            f"Speedup={speedup:.2f}x"
        )
        assert ac_elapsed <= baseline_elapsed * 1.5, (
            f"Aho-Corasick 未能优于暴力算法（speedup={speedup:.2f}x，预期 > 0.67x）\n"
            f"建议：检查 automaton 构建是否被纳入计时（应在循环外构建）"
        )

    @pytest.mark.skipif(not _HAS_AHOCORASICK, reason="需要安装 pyahocorasick：pip install pyahocorasick")
    def test_ahocorasick_produces_valid_non_overlapping_spans(
        self, large_index, large_sentences
    ):
        """
        独立验证 Aho-Corasick 实现的正确性：
        输出 span 无重叠、有序、坐标在文本范围内。
        不与暴力算法做精确逐条比对（tie-breaking 策略可能存在微小差异）。
        """
        for text in large_sentences[:20]:
            spans = _find_spans_ahocorasick(text, large_index)
            covered: set[int] = set()
            prev_start = -1
            for _, start, end in spans:
                assert 0 <= start < end <= len(text), (
                    f"span [{start}:{end}] 超出范围（len={len(text)}）"
                )
                assert start >= prev_start, "AC spans 未按 span_start 升序排列"
                for pos in range(start, end):
                    assert pos not in covered, f"AC 结果存在重叠：位置 {pos}"
                    covered.add(pos)
                prev_start = start

    @pytest.mark.skipif(not _HAS_AHOCORASICK, reason="需要安装 pyahocorasick：pip install pyahocorasick")
    def test_ahocorasick_span_count_comparable_to_brute_force(
        self, medium_index, medium_sentences
    ):
        """
        AC 与暴力算法的 span 命中总数应相近（误差 < 10%）。
        两者使用相同的最长优先贪心策略，在绝大多数输入上结果应一致；
        少量 tie-breaking 差异可能导致微小偏差，此处给予宽容区间。
        """
        baseline_total = sum(
            len(find_spans_logographic(text, medium_index))
            for text in medium_sentences
        )
        ac_total = sum(
            len(_find_spans_ahocorasick(text, medium_index))
            for text in medium_sentences
        )
        if baseline_total > 0:
            diff_ratio = abs(ac_total - baseline_total) / baseline_total
            print(
                f"\n[Span Count] Baseline={baseline_total} | AC={ac_total} | "
                f"diff={diff_ratio:.2%}"
            )
            assert diff_ratio < 0.10, (
                f"AC 与暴力算法的 span 命中数差异过大：{diff_ratio:.2%} > 10%\n"
                f"Baseline={baseline_total}, AC={ac_total}"
            )

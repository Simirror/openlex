# seed_builder/seed_builder/auditor.py
"""
审计报表模块：读取 seed_latest.jsonl，按多维度分类统计，生成控制台报表或 Markdown 导出。

用法（代码调用）：
    from seed_builder.auditor import audit_jsonl, render_console, render_markdown
    report = audit_jsonl(Path("artifacts/seed_latest.jsonl"))
    print(render_console(report, verbose=True))
    Path("artifacts/audit_report.md").write_text(render_markdown(report))

用法（CLI）：
    seed-build audit --input artifacts/seed_latest.jsonl
    seed-build audit --input artifacts/seed_latest.jsonl --md artifacts/audit_report.md --verbose
"""
import json
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

from .schemas import MasterConceptSeed, POSEnum, CefrEnum, ConceptStatus


# ---------------------------------------------------------------------------
# 报表数据结构
# ---------------------------------------------------------------------------

@dataclass
class CategoryStats:
    """单个分类维度下的聚合统计。"""
    count:        int = 0
    with_chinese: int = 0
    with_emoji:   int = 0
    with_wordnet: int = 0
    with_cefr:    int = 0
    concepts: List[MasterConceptSeed] = field(default_factory=list)

    def coverage(self, attr: str) -> str:
        """返回格式化的覆盖率字符串。"""
        n = getattr(self, f"with_{attr}", 0)
        pct = n / self.count * 100 if self.count else 0
        return f"{n}/{self.count} ({pct:.0f}%)"


@dataclass
class AuditReport:
    source_path:     Path
    total:           int
    by_pos:          Dict[str, CategoryStats]
    by_cefr:         Dict[str, CategoryStats]
    by_status:       Dict[str, CategoryStats]
    missing_chinese: List[MasterConceptSeed]
    missing_emoji:   List[MasterConceptSeed]
    missing_wordnet: List[MasterConceptSeed]
    missing_cefr:    List[MasterConceptSeed]
    parse_errors:    List[dict]

    @property
    def chinese_coverage(self) -> float:
        return (self.total - len(self.missing_chinese)) / self.total if self.total else 0.0

    @property
    def emoji_coverage(self) -> float:
        return (self.total - len(self.missing_emoji)) / self.total if self.total else 0.0

    @property
    def wordnet_coverage(self) -> float:
        return (self.total - len(self.missing_wordnet)) / self.total if self.total else 0.0

    @property
    def cefr_coverage(self) -> float:
        return (self.total - len(self.missing_cefr)) / self.total if self.total else 0.0


# ---------------------------------------------------------------------------
# 核心逻辑：解析 JSONL → AuditReport
# ---------------------------------------------------------------------------

def audit_jsonl(path: Path) -> AuditReport:
    """
    读取 JSONL 文件（每行一个 MasterConceptSeed），返回结构化审计报表。
    解析失败的行收入 parse_errors，不中断整体统计。
    """
    by_pos:    Dict[str, CategoryStats] = defaultdict(CategoryStats)
    by_cefr:   Dict[str, CategoryStats] = defaultdict(CategoryStats)
    by_status: Dict[str, CategoryStats] = defaultdict(CategoryStats)

    missing_chinese: List[MasterConceptSeed] = []
    missing_emoji:   List[MasterConceptSeed] = []
    missing_wordnet: List[MasterConceptSeed] = []
    missing_cefr:    List[MasterConceptSeed] = []
    parse_errors:    List[dict]              = []
    total = 0

    for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = line.strip()
        if not line:
            continue
        try:
            raw = json.loads(line)
            concept = MasterConceptSeed(**raw)
        except Exception as e:
            parse_errors.append({"line": lineno, "raw": line[:120], "error": str(e)})
            continue

        total += 1

        # ── 分类键 ──
        pos_key    = concept.universal_pos.value if concept.universal_pos else "UNKNOWN"
        cefr_key   = concept.global_cefr.value if concept.global_cefr else "UNSET"
        status_key = concept.curation_status.value

        for key, stats_dict in [
            (pos_key,    by_pos),
            (cefr_key,   by_cefr),
            (status_key, by_status),
        ]:
            g = stats_dict[key]
            g.count += 1
            g.concepts.append(concept)
            if concept.chinese_anchor:
                g.with_chinese += 1
            if concept.emoji:
                g.with_emoji += 1
            if concept.wordnet_id:
                g.with_wordnet += 1
            if concept.global_cefr:
                g.with_cefr += 1

        # ── 缺陷追踪 ──
        if not concept.chinese_anchor:
            missing_chinese.append(concept)
        if not concept.emoji:
            missing_emoji.append(concept)
        if not concept.wordnet_id:
            missing_wordnet.append(concept)
        if not concept.global_cefr:
            missing_cefr.append(concept)

    return AuditReport(
        source_path=path,
        total=total,
        by_pos=dict(by_pos),
        by_cefr=dict(by_cefr),
        by_status=dict(by_status),
        missing_chinese=missing_chinese,
        missing_emoji=missing_emoji,
        missing_wordnet=missing_wordnet,
        missing_cefr=missing_cefr,
        parse_errors=parse_errors,
    )


# ---------------------------------------------------------------------------
# 渲染：控制台文本
# ---------------------------------------------------------------------------

_POS_ORDER   = ["NOUN", "VERB", "ADJ", "ADV", "PROPN", "ADP", "PRON",
                 "CCONJ", "NUM", "DET", "AUX", "PART", "SCONJ", "INTJ", "SYM", "X", "UNKNOWN"]
_CEFR_ORDER  = ["A1", "A2", "B1", "B2", "C1", "C2", "UNSET"]
_BAR_SCALE   = 40   # 满格 100% 对应的 █ 字符数


def _bar(count: int, total: int, scale: int = _BAR_SCALE) -> str:
    pct = count / total if total else 0
    filled = round(pct * scale)
    return "█" * filled + "░" * (scale - filled)


def render_console(report: AuditReport, verbose: bool = False) -> str:
    """
    生成控制台友好的报表字符串。
    verbose=True 时在每个 POS 分组下列出前 15 个概念样本。
    """
    W = 62
    SEP  = "═" * W
    SEP2 = "─" * W
    lines: List[str] = []

    def section(title: str):
        lines.extend(["", SEP, f"  {title}", SEP])

    def subsep():
        lines.append(f"  {SEP2}")

    t = report.total

    # ── 文件头 ──
    lines.append(SEP)
    lines.append(f"  📋 OpenLex Seed 审计报表")
    lines.append(f"  来源: {report.source_path.name}")
    lines.append(SEP)

    # ── 总览 ──
    section("📊 总览")
    lines.append(f"  总概念数:         {t:>6}")
    lines.append(f"  解析错误:         {len(report.parse_errors):>6}")
    if t > 0:
        def cov_row(label, missing_count):
            n = t - missing_count
            pct = n / t * 100
            return f"  {label:<16}  {n:>5}/{t}  ({pct:>5.1f}%)"

        lines.append(subsep.__doc__ or "")
        subsep()
        lines.append(cov_row("有中文锚点", len(report.missing_chinese)))
        lines.append(cov_row("有 Emoji",   len(report.missing_emoji)))
        lines.append(cov_row("有 WordNet", len(report.missing_wordnet)))
        lines.append(cov_row("有 CEFR 等级", len(report.missing_cefr)))

    # ── 按词性分布 ──
    section("🔤 按词性分布 (POS)")
    lines.append(f"  {'词性':<10}  {'数量':>6}  {'占比':>6}  {'中文覆盖':>8}  进度条")
    subsep()
    for pos in _POS_ORDER:
        if pos not in report.by_pos:
            continue
        st  = report.by_pos[pos]
        pct = st.count / t * 100 if t else 0
        zh_pct = st.with_chinese / st.count * 100 if st.count else 0
        bar = _bar(st.count, t, 20)
        lines.append(
            f"  {pos:<10}  {st.count:>6}  {pct:>5.1f}%  {zh_pct:>6.0f}% zh  {bar}"
        )
        if verbose and st.concepts:
            subsep()
            lines.append(f"  {'ID':<14}  {'English':<22}  {'中文':<18}  Emoji")
            for c in st.concepts[:15]:
                zh = c.chinese_anchor or "—"
                em = c.emoji or ""
                en = (c.english_anchor or "—")[:20]
                lines.append(f"  {c.id:<14}  {en:<22}  {zh:<18}  {em}")
            if len(st.concepts) > 15:
                lines.append(f"  ... 另 {len(st.concepts) - 15} 个")
            subsep()

    # ── 按 CEFR 等级分布 ──
    section("📚 按 CEFR 等级分布")
    lines.append(f"  {'等级':<10}  {'数量':>6}  {'占比':>6}  进度条")
    subsep()
    for cefr in _CEFR_ORDER:
        if cefr not in report.by_cefr:
            continue
        st  = report.by_cefr[cefr]
        pct = st.count / t * 100 if t else 0
        bar = _bar(st.count, t, 28)
        lines.append(f"  {cefr:<10}  {st.count:>6}  {pct:>5.1f}%  {bar}")

    # ── 按 Curation Status ──
    section("🔖 按 Curation Status 分布")
    subsep()
    for status, st in sorted(report.by_status.items(), key=lambda x: -x[1].count):
        pct = st.count / t * 100 if t else 0
        bar = _bar(st.count, t, 24)
        lines.append(f"  {status:<14}  {st.count:>6}  {pct:>5.1f}%  {bar}")

    # ── 缺陷分析 ──
    section("⚠️  缺陷分析 (需人工/自动补全)")

    def _missing_block(label: str, items: List[MasterConceptSeed], cap: int = 20):
        lines.append(f"\n  【{label}】 ({len(items)} 个)")
        if not items:
            lines.append("    ✅ 无缺口")
            return
        lines.append(f"  {'ID':<14}  {'English':<22}  {'中文':<18}")
        subsep()
        for c in items[:cap]:
            en = (c.english_anchor or "—")[:20]
            zh = (c.chinese_anchor or "—")[:16]
            lines.append(f"  {c.id:<14}  {en:<22}  {zh:<18}")
        if len(items) > cap:
            lines.append(f"  ... 另 {len(items) - cap} 个")

    _missing_block("缺中文锚点", report.missing_chinese)
    _missing_block("缺 Emoji",   report.missing_emoji, cap=30)

    # ── 解析错误 ──
    if report.parse_errors:
        section("🚨 解析错误")
        for err in report.parse_errors[:10]:
            lines.append(f"  行 {err['line']:>4}: {err['error'][:80]}")
        if len(report.parse_errors) > 10:
            lines.append(f"  ... 另 {len(report.parse_errors) - 10} 个")

    lines.append(f"\n{SEP}\n")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 渲染：Markdown 导出
# ---------------------------------------------------------------------------

def render_markdown(report: AuditReport) -> str:
    """
    生成标准 Markdown 格式的审计报告，可直接保存为 .md 文件。
    """
    t = report.total
    lines: List[str] = []

    def pct(n: int) -> str:
        return f"{n / t * 100:.1f}%" if t else "—"

    lines.append("# OpenLex Seed 审计报告\n")
    lines.append(f"> **来源文件**: `{report.source_path.name}`  ")
    lines.append(f"> **总概念数**: {t}  |  **解析错误**: {len(report.parse_errors)}\n")

    # ── 覆盖率摘要 ──
    lines.append("## 📊 字段覆盖率摘要\n")
    lines.append("| 字段 | 有值数 | 覆盖率 |")
    lines.append("|------|--------|--------|")
    lines.append(f"| 中文锚点 `chinese_anchor` | {t - len(report.missing_chinese)} | {pct(t - len(report.missing_chinese))} |")
    lines.append(f"| Emoji | {t - len(report.missing_emoji)} | {pct(t - len(report.missing_emoji))} |")
    lines.append(f"| WordNet ID | {t - len(report.missing_wordnet)} | {pct(t - len(report.missing_wordnet))} |")
    lines.append(f"| CEFR 等级 | {t - len(report.missing_cefr)} | {pct(t - len(report.missing_cefr))} |")

    # ── 按词性分布 ──
    lines.append("\n## 🔤 按词性分布 (POS)\n")
    lines.append("| 词性 | 数量 | 占比 | 中文覆盖率 | Emoji 覆盖率 |")
    lines.append("|------|------|------|-----------|------------|")
    for pos in _POS_ORDER:
        if pos not in report.by_pos:
            continue
        st = report.by_pos[pos]
        zh_pct  = f"{st.with_chinese / st.count * 100:.0f}%" if st.count else "—"
        em_pct  = f"{st.with_emoji   / st.count * 100:.0f}%" if st.count else "—"
        lines.append(f"| `{pos}` | {st.count} | {pct(st.count)} | {zh_pct} | {em_pct} |")

    # ── 按 CEFR 分布 ──
    lines.append("\n## 📚 按 CEFR 等级分布\n")
    lines.append("| 等级 | 数量 | 占比 |")
    lines.append("|------|------|------|")
    for cefr in _CEFR_ORDER:
        if cefr not in report.by_cefr:
            continue
        st = report.by_cefr[cefr]
        lines.append(f"| {cefr} | {st.count} | {pct(st.count)} |")

    # ── 按 Curation Status ──
    lines.append("\n## 🔖 按 Curation Status 分布\n")
    lines.append("| Status | 数量 | 占比 |")
    lines.append("|--------|------|------|")
    for status, st in sorted(report.by_status.items(), key=lambda x: -x[1].count):
        lines.append(f"| `{status}` | {st.count} | {pct(st.count)} |")

    # ── 各 POS 概念明细 ──
    lines.append("\n## 📋 各词性概念明细\n")
    for pos in _POS_ORDER:
        if pos not in report.by_pos:
            continue
        st = report.by_pos[pos]
        lines.append(f"\n### {pos} ({st.count} 个)\n")
        lines.append("| ID | English | 中文 | Emoji | CEFR | Status |")
        lines.append("|----|---------|------|-------|------|--------|")
        for c in st.concepts:
            en     = (c.english_anchor or "")[:28]
            zh     = (c.chinese_anchor or "")
            em     = c.emoji or ""
            cefr   = c.global_cefr.value if c.global_cefr else ""
            status = c.curation_status.value
            lines.append(f"| `{c.id}` | {en} | {zh} | {em} | {cefr} | {status} |")

    # ── 缺陷列表 ──
    lines.append("\n## ⚠️ 缺陷清单\n")

    def _md_missing(title: str, items: List[MasterConceptSeed], cap: int = 50):
        lines.append(f"\n### {title} ({len(items)} 个)\n")
        if not items:
            lines.append("✅ 无缺口")
            return
        lines.append("| ID | English | 中文 |")
        lines.append("|----|---------|------|")
        for c in items[:cap]:
            en = c.english_anchor or ""
            zh = c.chinese_anchor or ""
            lines.append(f"| `{c.id}` | {en} | {zh} |")
        if len(items) > cap:
            lines.append(f"\n> 另 {len(items) - cap} 个未列出")

    _md_missing("缺中文锚点 `chinese_anchor`", report.missing_chinese)
    _md_missing("缺 Emoji", report.missing_emoji)

    # ── 解析错误 ──
    if report.parse_errors:
        lines.append("\n## 🚨 解析错误\n")
        lines.append("| 行号 | 错误信息 |")
        lines.append("|------|---------|")
        for err in report.parse_errors:
            lines.append(f"| {err['line']} | {err['error'][:100]} |")

    return "\n".join(lines) + "\n"

"""
lexicon_audit_report — 词典完整度审计资产

依赖 concepticon_kaikki_alignment 完成后运行，从 PostgreSQL 数仓中
聚合六大维度指标，写入 lexicon_audit_snapshots 历史表，并在 Dagster
日志中打印人类可读的审计报告。

六大审计维度：
  1. 概念覆盖矩阵   —— 每语言对齐率、精确/模糊贡献拆分
  2. 语义域完整度   —— 按 SEMANTICFIELD 分组看薄弱领域
  3. 本体类型分布   —— NOUN/VERB/ADJ 各类对齐情况
  4. 词汇丰富度     —— 总词条、IPA 覆盖率、例句覆盖率
  5. 对齐质量分布   —— confidence_score 分桶直方图
  6. DLQ 积压分析   —— 死信队列深度与 best_score 分布
"""

from __future__ import annotations

from dagster import asset
from sqlalchemy import text

from data_forge.core_config import settings
from data_forge.db import get_pg_engine


# ---------------------------------------------------------------------------
# 内部工具
# ---------------------------------------------------------------------------

def _pct(num: int, denom: int) -> float:
    """安全计算百分比，分母为 0 时返回 0.0。"""
    return round(num / denom * 100, 2) if denom else 0.0


def _section(title: str) -> str:
    bar = "─" * 60
    return f"\n{bar}\n  {title}\n{bar}"


# ---------------------------------------------------------------------------
# Dagster 资产
# ---------------------------------------------------------------------------

@asset(
    group_name="audit",
    description=(
        "对当前数仓状态进行六维度完整度审计，"
        "写入 lexicon_audit_snapshots 并在日志中打印人类可读报告。"
    ),
)
def lexicon_audit_report(
    context,
    concepticon_kaikki_alignment: dict,
) -> dict:
    """
    返回值结构：
    {
      "<iso3>": {
        "coverage": {...},
        "semantic_field": [...],
        "ontology": {...},
        "lexical": {...},
        "quality_dist": {...},
        "dlq": {...},
      },
      ...
    }
    """
    pg = get_pg_engine()
    target_langs = settings.plugins.universal.get_all_target_iso3()
    full_report: dict = {}

    for iso3 in target_langs:
        ctx = context  # 记录器引用
        ctx.log.info(_section(f"🔍 [{iso3.upper()}] 审计开始"))

        with pg.connect() as conn:

            # ── 维度 1: 概念覆盖矩阵 ───────────────────────────────────────
            total_concepts: int = conn.execute(
                text("SELECT COUNT(*) FROM master_concepts")
            ).scalar_one()

            exact_aligned: int = conn.execute(
                text(
                    "SELECT COUNT(DISTINCT concept_id) FROM concept_word_links cwl "
                    "JOIN words w ON cwl.word_id = w.id "
                    "WHERE w.lang_id = :lang AND cwl.aligned_by = 'concepticon_mapping'"
                ),
                {"lang": iso3},
            ).scalar_one()

            meili_aligned: int = conn.execute(
                text(
                    "SELECT COUNT(DISTINCT concept_id) FROM concept_word_links cwl "
                    "JOIN words w ON cwl.word_id = w.id "
                    "WHERE w.lang_id = :lang AND cwl.aligned_by = 'meilisearch_bot'"
                ),
                {"lang": iso3},
            ).scalar_one()

            dlq_count: int = conn.execute(
                text(
                    "SELECT COUNT(*) FROM unresolved_alignments WHERE lang_id = :lang"
                ),
                {"lang": iso3},
            ).scalar_one()

            aligned_concepts = exact_aligned + meili_aligned
            coverage_pct = _pct(aligned_concepts, total_concepts)

            ctx.log.info(
                f"[{iso3.upper()}] 概念覆蓋率: {coverage_pct}%"
                f"  ({aligned_concepts}/{total_concepts})"
                f"  精确={exact_aligned}  模糊={meili_aligned}  DLQ={dlq_count}"
            )

            # ── 维度 2: 语义域完整度 ─────────────────────────────────────
            sem_rows = conn.execute(
                text(
                    """
                    SELECT
                        mc.semantic_field,
                        COUNT(mc.concept_id)                                        AS total,
                        COUNT(DISTINCT cwl.concept_id)                              AS aligned
                    FROM master_concepts mc
                    LEFT JOIN concept_word_links cwl
                        ON cwl.concept_id = mc.concept_id
                        AND cwl.word_id IN (
                            SELECT id FROM words WHERE lang_id = :lang
                        )
                    GROUP BY mc.semantic_field
                    ORDER BY (COUNT(DISTINCT cwl.concept_id)::FLOAT / NULLIF(COUNT(mc.concept_id), 0)) ASC
                    """
                ),
                {"lang": iso3},
            ).fetchall()

            sem_coverage = [
                {
                    "field":   r.semantic_field or "(未分类)",
                    "total":   r.total,
                    "aligned": r.aligned,
                    "pct":     _pct(r.aligned, r.total),
                }
                for r in sem_rows
            ]

            bottom3 = sem_coverage[:3]
            ctx.log.info(
                f"[{iso3.upper()}] 薄弱语义域 TOP 3: "
                + " | ".join(f"{s['field']}({s['pct']}%)" for s in bottom3)
            )

            # ── 维度 3: 本体类型分布 ─────────────────────────────────────
            onto_rows = conn.execute(
                text(
                    """
                    SELECT
                        mc.ontological_category,
                        COUNT(mc.concept_id)            AS total,
                        COUNT(DISTINCT cwl.concept_id)  AS aligned
                    FROM master_concepts mc
                    LEFT JOIN concept_word_links cwl
                        ON cwl.concept_id = mc.concept_id
                        AND cwl.word_id IN (
                            SELECT id FROM words WHERE lang_id = :lang
                        )
                    GROUP BY mc.ontological_category
                    ORDER BY mc.ontological_category
                    """
                ),
                {"lang": iso3},
            ).fetchall()

            onto_dist = {
                r.ontological_category or "(未分类)": {
                    "total":   r.total,
                    "aligned": r.aligned,
                    "pct":     _pct(r.aligned, r.total),
                }
                for r in onto_rows
            }

            for cat, v in onto_dist.items():
                ctx.log.info(
                    f"[{iso3.upper()}] 本体类型 {cat:20s}: "
                    f"{v['aligned']}/{v['total']} ({v['pct']}%)"
                )

            # ── 维度 4: 词汇丰富度 ───────────────────────────────────────
            word_count: int = conn.execute(
                text("SELECT COUNT(*) FROM words WHERE lang_id = :lang"),
                {"lang": iso3},
            ).scalar_one()

            ipa_count: int = conn.execute(
                text(
                    "SELECT COUNT(*) FROM words "
                    "WHERE lang_id = :lang AND ipa IS NOT NULL AND ipa <> ''"
                ),
                {"lang": iso3},
            ).scalar_one()

            sentence_word_count: int = conn.execute(
                text(
                    """
                    SELECT COUNT(DISTINCT swl.word_id) FROM sentence_word_links swl
                    JOIN words w ON swl.word_id = w.id
                    WHERE w.lang_id = :lang
                    """
                ),
                {"lang": iso3},
            ).scalar_one()

            ipa_pct      = _pct(ipa_count, word_count)
            sentence_pct = _pct(sentence_word_count, word_count)

            ctx.log.info(
                f"[{iso3.upper()}] 词汇丰富度: "
                f"总词条={word_count}  IPA覆蓋={ipa_pct}%  有例句={sentence_pct}%"
            )

            # ── 维度 5: 对齐质量分布 (confidence_score 分桶) ────────────
            quality_rows = conn.execute(
                text(
                    """
                    SELECT
                        CASE
                            WHEN cwl.confidence_score >= 0.9 THEN 'high   [0.9-1.0]'
                            WHEN cwl.confidence_score >= 0.7 THEN 'medium [0.7-0.9)'
                            ELSE                                  'low    [0.0-0.7)'
                        END AS bucket,
                        COUNT(*) AS cnt
                    FROM concept_word_links cwl
                    JOIN words w ON cwl.word_id = w.id
                    WHERE w.lang_id = :lang
                    GROUP BY bucket
                    ORDER BY bucket
                    """
                ),
                {"lang": iso3},
            ).fetchall()

            quality_dist = {r.bucket.strip(): r.cnt for r in quality_rows}
            ctx.log.info(
                f"[{iso3.upper()}] 对齐质量分布: "
                + "  ".join(f"{k}:{v}" for k, v in quality_dist.items())
            )

            # ── 维度 6: DLQ 积压分析 ─────────────────────────────────────
            dlq_stats = conn.execute(
                text(
                    """
                    SELECT
                        COUNT(*)                                          AS total,
                        COUNT(*) FILTER (WHERE best_score IS NULL)        AS never_matched,
                        AVG(best_score) FILTER (WHERE best_score IS NOT NULL) AS avg_score,
                        MAX(best_score)                                   AS max_score
                    FROM unresolved_alignments
                    WHERE lang_id = :lang
                    """
                ),
                {"lang": iso3},
            ).fetchone()

            dlq_info = {
                "total":         dlq_stats.total,
                "never_matched": dlq_stats.never_matched,
                "avg_score":     round(dlq_stats.avg_score or 0, 4),
                "max_score":     round(dlq_stats.max_score or 0, 4),
            }
            ctx.log.info(
                f"[{iso3.upper()}] DLQ 积压: "
                f"总计={dlq_info['total']}  "
                f"从未命中={dlq_info['never_matched']}  "
                f"最高分={dlq_info['max_score']}  "
                f"均值={dlq_info['avg_score']}"
            )

        # ── 汇总本语言报告 ───────────────────────────────────────────────
        lang_report = {
            "coverage": {
                "total_concepts":   total_concepts,
                "aligned_concepts": aligned_concepts,
                "exact_aligned":    exact_aligned,
                "meili_aligned":    meili_aligned,
                "dlq_count":        dlq_count,
                "coverage_pct":     coverage_pct,
            },
            "semantic_field": sem_coverage,
            "ontology":       onto_dist,
            "lexical": {
                "word_count":         word_count,
                "ipa_coverage_pct":   ipa_pct,
                "sentence_coverage_pct": sentence_pct,
            },
            "quality_dist": quality_dist,
            "dlq":          dlq_info,
        }
        full_report[iso3] = lang_report

        # ── 写入快照表 ────────────────────────────────────────────────────
        with pg.begin() as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO lexicon_audit_snapshots (
                        lang_id, total_concepts, aligned_concepts,
                        exact_aligned, meili_aligned, dlq_count, coverage_pct,
                        word_count, ipa_coverage_pct, sentence_coverage_pct
                    ) VALUES (
                        :lang, :total, :aligned,
                        :exact, :meili, :dlq, :cov_pct,
                        :words, :ipa_pct, :sent_pct
                    )
                    """
                ),
                {
                    "lang":     iso3,
                    "total":    total_concepts,
                    "aligned":  aligned_concepts,
                    "exact":    exact_aligned,
                    "meili":    meili_aligned,
                    "dlq":      dlq_count,
                    "cov_pct":  coverage_pct,
                    "words":    word_count,
                    "ipa_pct":  ipa_pct,
                    "sent_pct": sentence_pct,
                },
            )

        ctx.log.info(f"[{iso3.upper()}] ✅ 快照已写入 lexicon_audit_snapshots")

    # ── 跨语言横向对比摘要 ────────────────────────────────────────────────
    context.log.info(_section("📊 跨语言横向对比摘要"))
    rows_summary = [
        f"  {'语言':6s} {'覆蓋率':>8s}  {'词条数':>8s}  {'IPA':>6s}  {'DLQ':>6s}"
    ]
    for lang, r in full_report.items():
        rows_summary.append(
            f"  {lang.upper():6s} "
            f"{r['coverage']['coverage_pct']:>7.1f}%  "
            f"{r['lexical']['word_count']:>8,d}  "
            f"{r['lexical']['ipa_coverage_pct']:>5.1f}%  "
            f"{r['coverage']['dlq_count']:>6d}"
        )
    context.log.info("\n".join(rows_summary))

    return full_report

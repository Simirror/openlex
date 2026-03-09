"""
OpenLex v3.2 - 跨语言网络评分 (@asset 轻量编排层)
评分与补全逻辑已迁移到 data_forge.kaikki.network_scorer，此文件仅负责 Dagster 编排。
"""
from sqlalchemy.orm import Session
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
from data_forge.kaikki.word_extractor import load_concept_map
from data_forge.kaikki.network_scorer import (
    build_coverage_from_pg,
    expand_coverage_from_kaikki,
    compute_and_save_scores,
    backfill_missing_langs,
)


@asset(
    group_name="transformers",
    description=(
        "构建跨语言翻译网络，计算每个概念的 cross_lingual_coverage 得分。"
        "同时执行跨语言补全：为缺失覆盖的语言导入词条。"
    ),
    deps=["mongo_to_pg_words"],
)
def compute_cross_lingual_scores(
    context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource
) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    active_lang_ids = {l["lang_id"] for l in active_langs}
    db = mongo.get_db()
    engine = pg.get_engine()

    # Step 1: 从 PG 建初始覆盖矩阵 + 预加载所有 concept_maps
    context.log.info("Step 1: 从 PG word_senses 构建初始覆盖矩阵...")
    with Session(engine) as session:
        coverage = build_coverage_from_pg(session, active_lang_ids)
        context.log.info(f"  PG 中已覆盖概念数: {len(coverage)}")
        all_concept_maps = {
            l["lang_id"]: load_concept_map(session, l["lang_id"])
            for l in active_langs
        }

    # Step 2: 扫描 kaikki translations 扩充覆盖矩阵
    context.log.info("Step 2: 扫描 kaikki translations 扩充跨语言网络...")
    expand_coverage_from_kaikki(
        coverage, active_langs, all_concept_maps, db, active_lang_ids, log=context.log
    )

    # Step 3: 计算得分并写入 PG
    context.log.info("Step 3: 计算 cross_lingual_coverage 并写入 PG...")
    with Session(engine) as session:
        scores, avg_score, fully_covered = compute_and_save_scores(
            coverage, session, active_lang_ids
        )
    context.log.info(
        f"  更新 {len(scores)} 个概念 | 平均覆盖率: {avg_score:.2%} | 全覆盖: {fully_covered}"
    )

    # Step 4: 跨语言补全
    context.log.info("Step 4: 跨语言补全 (Backfill)...")
    backfill_stats = backfill_missing_langs(
        coverage, active_langs, all_concept_maps, db, engine, active_lang_ids, log=context.log
    )
    context.log.info(f"  Backfill 完成: {backfill_stats}")

    return MaterializeResult(
        metadata={
            "total_concepts": len(scores),
            "avg_cross_lingual_coverage": MetadataValue.float(avg_score),
            "fully_covered_concepts": fully_covered,
            "backfill_by_lang": MetadataValue.json(backfill_stats),
        }
    )

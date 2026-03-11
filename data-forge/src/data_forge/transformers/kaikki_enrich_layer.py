"""
OpenLex v3.2 - Kaikki scored 层后处理 (@asset 轻量编排层)

执行顺序: kaikki_prune_layer → kaikki_enrich_layer → mongo_to_pg_words

职责:
  对每种激活语言的 kaikki_scored_{lang_id} 执行原地 (in-place) 后处理：
    Phase 1: 剥离前缀冠词（"the child" → "child"）+ 概念组内去重
    Phase 2a: 日语假名读音提取（写入 _openlex_reading）
    Phase 2b: 从 kaikki_raw_{lang_id} 批量补全缺失 sounds/forms 数据

无新集合产生：kaikki_scored_* 保持为最终消费层，数据在原集合内更新。
"""
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.kaikki.enricher import enrich_lang


@asset(
    group_name="transformers",
    description=(
        "scored 层后处理: "
        "Phase1 剥离前缀冠词+去重，"
        "Phase2a 日语假名读音提取，"
        "Phase2b 从 raw 补全缺失 sounds/forms。"
        "原地更新 kaikki_scored_*，无新集合。"
    ),
    deps=["kaikki_prune_layer"],
)
def kaikki_enrich_layer(
    context: AssetExecutionContext, mongo: MongoResource
) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    db = mongo.get_db()
    available_cols = set(db.list_collection_names())

    all_stats: dict[str, dict] = {}

    for lang_conf in active_langs:
        lang_id = lang_conf["lang_id"]

        scored_name = f"kaikki_scored_{lang_id}"
        raw_name = f"kaikki_raw_{lang_id}"

        if scored_name not in available_cols:
            context.log.warning(
                f"[{lang_id.upper()}] {scored_name} 不存在，跳过。"
                "请先运行 kaikki_prune_layer。"
            )
            continue

        if raw_name not in available_cols:
            context.log.warning(
                f"[{lang_id.upper()}] {raw_name} 不存在，Phase 2b 将无数据填充。"
            )

        context.log.info(f"[{lang_id.upper()}] 开始后处理...")

        scored_col = db[scored_name]
        raw_col = db[raw_name] if raw_name in available_cols else None

        stats = enrich_lang(
            scored_col=scored_col,
            raw_col=raw_col,
            lang_id=lang_id,
            log=context.log,
        )
        all_stats[lang_id] = stats

        context.log.info(
            f"[{lang_id.upper()}] 完成: "
            f"规范化 {stats.get('normalized_count', 0)} 条，"
            f"删除重复 {stats.get('deleted_duplicates', 0)} 条，"
            f"补全 sounds {stats.get('sounds_enriched', 0)} 条"
            + (f"，假名读音 {stats.get('jpn_readings_added', 0)} 条" if lang_id == "jpn" else "")
        )

    total_normalized = sum(s.get("normalized_count", 0) for s in all_stats.values())
    total_deleted = sum(s.get("deleted_duplicates", 0) for s in all_stats.values())
    total_enriched = sum(s.get("sounds_enriched", 0) for s in all_stats.values())

    context.log.info(
        f"✅ 后处理汇总: 规范化 {total_normalized} 条 | "
        f"去重删除 {total_deleted} 条 | "
        f"sounds 补全 {total_enriched} 条"
    )

    return MaterializeResult(
        metadata={
            "stats_by_lang":    MetadataValue.json(all_stats),
            "total_normalized": MetadataValue.int(total_normalized),
            "total_deleted":    MetadataValue.int(total_deleted),
            "total_enriched":   MetadataValue.int(total_enriched),
        }
    )

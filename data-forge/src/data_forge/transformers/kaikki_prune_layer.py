"""
OpenLex v3.2 - Kaikki refine → scored 剪枝层 (@asset 轻量编排层)

执行时机: kaikki_refine_layer 完成之后，mongo_to_pg_words 执行之前。

职责:
  对每种激活语言，从 kaikki_refine_{lang_id} 中
  按 (concept_id, lang_id) 分组评分，取 top-2 词条，
  将结果写入 kaikki_scored_{lang_id}（新集合，refine 保持不变）。

评分公式: map_priority × 10 + translation_connectivity_count
  - map_priority    来自 concepticon-data/mappings/map-*.tsv，Tier-1 CRM ≈ 100
  - connectivity    该词条 translations 覆盖的激活语言数（multiway 网状评分）

完整性保证: 每个 (concept_id, lang_id) 组至少保留 1 个词条。
"""
from sqlalchemy.orm import Session
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
from data_forge.kaikki.word_extractor import load_concept_map
from data_forge.kaikki.pruner import load_map_priority_for_lang, prune_lang
from openlex_core.patches.loader import load_suppressed_concepts


@asset(
    group_name="transformers",
    description=(
        "剪枝层: 对每个 (concept_id, lang_id) 取联通评分 top-2 词条，"
        "写入 kaikki_scored_{lang_id}，供 mongo_to_pg_words 消费。"
        "refine 集合保持不变（非破坏性操作）。"
    ),
    deps=["kaikki_refine_layer", "seed_concepticon_mappings_to_pg"],
)
def kaikki_prune_layer(
    context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource
) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    active_lang_ids = {lc["lang_id"] for lc in active_langs}
    db = mongo.get_db()
    engine = pg.get_engine()

    # 一次性加载屏蔽概念列表，剪枝时整体跳过
    suppressed_concepts = load_suppressed_concepts()
    context.log.info(f"📋 加载屏蔽概念 {len(suppressed_concepts)} 个")

    all_stats: dict[str, dict] = {}

    with Session(engine) as session:
        for lang_conf in active_langs:
            lang_id = lang_conf["lang_id"]

            # 检查 refine 集合是否存在
            refine_col_name = f"kaikki_refine_{lang_id}"
            if refine_col_name not in db.list_collection_names():
                context.log.warning(
                    f"[{lang_id.upper()}] {refine_col_name} 不存在，跳过。"
                    "请先运行 kaikki_refine_layer。"
                )
                continue

            context.log.info(f"[{lang_id.upper()}] 开始剪枝...")

            # 加载 concept_map (word_form_lower → [concept_id, ...])
            # 屏蔽概念已在内部排除
            concept_map = load_concept_map(
                session, lang_id,
                suppressed_concepts=suppressed_concepts,
                log=context.log,
            )
            if not concept_map:
                context.log.warning(
                    f"[{lang_id.upper()}] concept_map 为空，跳过。"
                    "请先运行 seed_concepticon_mappings_to_pg。"
                )
                continue

            # 从 map-*.tsv 加载权威词形 priority 映射
            map_priority_map = load_map_priority_for_lang(lang_id)
            context.log.info(
                f"[{lang_id.upper()}] map priority 条目: {len(map_priority_map):,}"
            )

            refine_col = db[refine_col_name]
            scored_col = db[f"kaikki_scored_{lang_id}"]

            stats = prune_lang(
                refine_col=refine_col,
                scored_col=scored_col,
                concept_map=concept_map,
                map_priority_map=map_priority_map,
                active_lang_ids=active_lang_ids,
                suppressed_concepts=suppressed_concepts,
                top_n=2,
                log=context.log,
            )
            all_stats[lang_id] = stats
            context.log.info(
                f"[{lang_id.upper()}] 剪枝完成: "
                f"保留 {stats['total_kept']}/{stats['total_pruned']} 条 "
                f"({stats['total_concepts']} 个概念组)"
            )

    total_kept = sum(s["total_kept"] for s in all_stats.values())
    total_pruned = sum(s["total_pruned"] for s in all_stats.values())
    prune_ratio = (1 - total_kept / total_pruned) if total_pruned else 0.0

    context.log.info(
        f"🎯 剪枝汇总: 输入 {total_pruned:,} → 保留 {total_kept:,} "
        f"(剪枝率 {prune_ratio:.1%})"
    )

    return MaterializeResult(
        metadata={
            "prune_stats_by_lang": MetadataValue.json(all_stats),
            "total_kept":   MetadataValue.int(total_kept),
            "total_pruned": MetadataValue.int(total_pruned),
            "prune_ratio":  MetadataValue.float(prune_ratio),
        }
    )

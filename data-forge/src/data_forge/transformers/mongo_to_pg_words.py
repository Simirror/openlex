"""
OpenLex v3.2 - Kaikki -> PG 词汇提取 (@asset 轻量编排层)
提取逻辑已迁移到 data_forge.kaikki.word_extractor，此文件仅负责 Dagster 编排。

向后兼容别名（供外部模块直接导入）:
    load_language_concept_map  ->  kaikki.word_extractor.load_concept_map
    _extract_sounds            ->  kaikki.word_extractor.extract_sounds
    _to_simplified             ->  kaikki.word_extractor.to_simplified
    gen_id, _ZHO_LANG_IDS      ->  kaikki.word_extractor
"""
from sqlalchemy.orm import Session
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
from data_forge.kaikki.word_extractor import (
    load_concept_map,
    load_concept_pos_map,
    extract_lang_words,
    cleanup_suppressed_concepts,
    cleanup_suppressed_words,
    # 向后兼容别名
    extract_sounds as _extract_sounds,
    to_simplified as _to_simplified,
    gen_id,
    _ZHO_LANG_IDS,
)
from openlex_core.patches.loader import load_suppressed_concepts, load_suppressed_words

# 向后兼容别名
load_language_concept_map = load_concept_map


@asset(
    group_name="transformers",
    description="榨干 Kaikki JSON 的每一滴价值，提取发音、释义、例句入仓",
    deps=[
        "kaikki_to_mongo", "seed_concepticon_to_pg", "seed_languages_to_pg",
        "seed_concepticon_mappings_to_pg",
        "mine_kaikki_translations_to_pg",
        "kaikki_refine_layer",
        "kaikki_prune_layer",   # 优先使用 scored 集合（剪枝后 top-2 词条）
        "kaikki_enrich_layer",  # scored 已完成后处理（冠词规范化/去重/sounds补全/日语假名）
    ],
)
def mongo_to_pg_words(
    context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource
) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    db = mongo.get_db()
    engine = pg.get_engine()
    stats = {}

    # 一次性加载屏蔽列表
    suppressed_concepts = load_suppressed_concepts()
    suppressed_words_map = load_suppressed_words()   # {lang_id: {lemma_lower}}
    context.log.info(
        f"📋 补丁加载: 屏蔽概念 {len(suppressed_concepts)} 个, "
        f"屏蔽词条 {sum(len(v) for v in suppressed_words_map.values())} 条"
    )

    with Session(engine) as session:
        # 一次性加载概念→词性映射（所有语言共用）
        concept_pos_map = load_concept_pos_map(session)

        # 清理被屏蔽的概念关联（跨语言，只需执行一次）
        cleanup_suppressed_concepts(session, suppressed_concepts, log=context.log)

        # 三级回退逻辑: scored (剪枝后) > refine (Pass2补全) > raw (原始)
        available_cols = set(db.list_collection_names())
        has_scored = {
            lc["lang_id"]
            for lc in active_langs
            if f"kaikki_scored_{lc['lang_id']}" in available_cols
        }
        has_refine = {
            lc["lang_id"]
            for lc in active_langs
            if f"kaikki_refine_{lc['lang_id']}" in available_cols
        }
        if has_scored:
            context.log.info(f"🎯 scored 层已就绪的语言: {sorted(has_scored)}，将优先使用 kaikki_scored_*")
        if has_refine - has_scored:
            context.log.info(f"🔵 refine 层已就绪（无 scored）的语言: {sorted(has_refine - has_scored)}，将使用 kaikki_refine_*")
        if not has_scored and not has_refine:
            context.log.warning("⚠️  未检测到 scored/refine 集合，将回退到 kaikki_raw_*。建议先运行 kaikki_refine_layer 和 kaikki_prune_layer。")

        for lang_conf in active_langs:
            lang_id = lang_conf["lang_id"]
            suppressed_lemmas = suppressed_words_map.get(lang_id, set())

            # 清理该语言被屏蔽的词条
            cleanup_suppressed_words(session, lang_id, suppressed_lemmas, log=context.log)

            concept_map = load_concept_map(
                session, lang_id,
                suppressed_concepts=suppressed_concepts,
                log=context.log,
            )
            if not concept_map:
                context.log.error(
                    f"[{lang_id.upper()}] 概念映射为空！请先执行 seed_concepticon_mappings_to_pg。"
                )
                continue

            # 三级回退: scored (剪枝精选) > refine (Pass2补全) > raw (原始)
            # scored 和 refine 集合内的 Pass2/合成桩文档携带 _openlex_concept_id，
            # 需要 use_refine_pass2=True 才能被 extract_lang_words 的 p2_filter 捕获。
            if lang_id in has_scored:
                source_col = db[f"kaikki_scored_{lang_id}"]
                use_pass2 = True
                context.log.info(f"[{lang_id.upper()}] 数据源: kaikki_scored_{lang_id} (剪枝精选)")
            elif lang_id in has_refine:
                source_col = db[f"kaikki_refine_{lang_id}"]
                use_pass2 = True
                context.log.info(f"[{lang_id.upper()}] 数据源: kaikki_refine_{lang_id} (scored 未就绪)")
            else:
                source_col = db[f"kaikki_raw_{lang_id}"]
                use_pass2 = False
                context.log.info(f"[{lang_id.upper()}] 数据源: kaikki_raw_{lang_id} (refine 未就绪)")

            result = extract_lang_words(
                lang_id, lang_conf, source_col, session, concept_map,
                concept_pos_map=concept_pos_map,
                suppressed_lemmas=suppressed_lemmas,
                use_refine_pass2=use_pass2,
                log=context.log,
            )
            stats[lang_id] = result
            context.log.info(
                f"[{lang_id.upper()}] 完成: {result['inserted_words']} 词条入仓。"
            )

    return MaterializeResult(
        metadata={"extraction_stats": MetadataValue.json(stats)}
    )

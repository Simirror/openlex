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
        "kaikki_refine_layer",  # 优先使用 refine 集合（Pass2 翻译补全词条）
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

        # 检查哪些 kaikki_refine_* 集合已构建（kaikki_refine_layer 运行过才会存在）
        available_cols = set(db.list_collection_names())
        has_refine = {
            lc["lang_id"]
            for lc in active_langs
            if f"kaikki_refine_{lc['lang_id']}" in available_cols
        }
        if has_refine:
            context.log.info(f"🔵 refine 层已就绪的语言: {sorted(has_refine)}，将优先使用 kaikki_refine_*")
        else:
            context.log.warning("⚠️  未检测到任何 kaikki_refine_* 集合，将回退到 kaikki_raw_*。建议先运行 kaikki_refine_layer。")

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

            # 优先使用 refine 集合（包含 Pass 2 翻译补全词条）；不存在则回退到 raw
            if lang_id in has_refine:
                source_col = db[f"kaikki_refine_{lang_id}"]
                context.log.info(f"[{lang_id.upper()}] 数据源: kaikki_refine_{lang_id}")
            else:
                source_col = db[f"kaikki_raw_{lang_id}"]
                context.log.info(f"[{lang_id.upper()}] 数据源: kaikki_raw_{lang_id} (refine 未就绪)")

            result = extract_lang_words(
                lang_id, lang_conf, source_col, session, concept_map,
                concept_pos_map=concept_pos_map,
                suppressed_lemmas=suppressed_lemmas,
                use_refine_pass2=(lang_id in has_refine),
                log=context.log,
            )
            stats[lang_id] = result
            context.log.info(
                f"[{lang_id.upper()}] 完成: {result['inserted_words']} 词条入仓。"
            )

    return MaterializeResult(
        metadata={"extraction_stats": MetadataValue.json(stats)}
    )

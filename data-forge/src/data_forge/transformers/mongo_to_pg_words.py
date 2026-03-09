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
    extract_lang_words,
    # 向后兼容别名
    extract_sounds as _extract_sounds,
    to_simplified as _to_simplified,
    gen_id,
    _ZHO_LANG_IDS,
)

# 向后兼容别名
load_language_concept_map = load_concept_map


@asset(
    group_name="transformers",
    description="榨干 Kaikki JSON 的每一滴价值，提取发音、释义、例句入仓",
    deps=[
        "kaikki_to_mongo", "seed_concepticon_to_pg", "seed_languages_to_pg",
        "seed_concepticon_mappings_to_pg",
        "mine_kaikki_translations_to_pg",
    ],
)
def mongo_to_pg_words(
    context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource
) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    db = mongo.get_db()
    engine = pg.get_engine()
    stats = {}

    with Session(engine) as session:
        for lang_conf in active_langs:
            lang_id = lang_conf["lang_id"]
            concept_map = load_concept_map(session, lang_id, log=context.log)
            if not concept_map:
                context.log.error(
                    f"[{lang_id.upper()}] 概念映射为空！请先执行 seed_concepticon_mappings_to_pg。"
                )
                continue

            source_col = db[f"kaikki_raw_{lang_id}"]
            result = extract_lang_words(
                lang_id, lang_conf, source_col, session, concept_map, log=context.log
            )
            stats[lang_id] = result
            context.log.info(
                f"[{lang_id.upper()}] 完成: {result['inserted_words']} 词条入仓。"
            )

    return MaterializeResult(
        metadata={"extraction_stats": MetadataValue.json(stats)}
    )

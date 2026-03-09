"""
OpenLex v3.2 - Kaikki 翻译挖掘 (@asset 轻量编排层)
挖掘逻辑已迁移到 data_forge.kaikki.translation_miner，此文件仅负责 Dagster 编排。

向后兼容别名:
    _normalize_iso_to_active  →  kaikki.translation_miner.normalize_iso_to_active
"""
from sqlalchemy.orm import Session
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
from data_forge.kaikki.translation_miner import mine_translations, normalize_iso_to_active

# 向后兼容别名
_normalize_iso_to_active = normalize_iso_to_active


@asset(
    group_name="transformers",
    description="解析英文 Kaikki 的 translations，生成多语言对齐映射表",
    deps=["kaikki_to_mongo", "seed_concepticon_to_pg"],
)
def mine_kaikki_translations_to_pg(
    context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource
) -> MaterializeResult:
    active_langs = {l["lang_id"] for l in load_active_sprint_languages()}
    db = mongo.get_db()
    source_col = db["kaikki_raw_eng"]
    engine = pg.get_engine()

    with Session(engine) as session:
        total_mined = mine_translations(source_col, session, active_langs, log=context.log)

    context.log.info(f"🎉 翻译提炼完成！共挖掘 {total_mined:,} 条对齐映射。")
    return MaterializeResult(metadata={"total_translations_mined": total_mined})


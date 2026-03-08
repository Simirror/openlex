"""
OpenLex v3.2 - Language Backbone Seeder
架构师防线：在插入任何单词前，确保冲刺的语言主键已存在于 PostgreSQL 中，以满足外键约束。
"""

from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert
from dagster import asset, AssetExecutionContext, MaterializeResult

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.pg_resource import PostgresResource
from openlex_core.models_pg import Language

@asset(
    group_name="seeders",
    description="从 languages.yaml 读取激活的冲刺语言，播种到 PG 满足外键约束"
)
def seed_languages_to_pg(context: AssetExecutionContext, pg: PostgresResource) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    engine = pg.get_engine()
    
    all_langs_data = [
        {
            "id": lang_conf["lang_id"],
            "native_name": lang_conf.get("native_name", lang_conf["lang_id"]),
            "direction": lang_conf.get("direction", "ltr"),
            "word_boundaries": lang_conf.get("word_boundaries", "space"),
            "tts_locale": lang_conf.get("tts_locale"),
        }
        for lang_conf in active_langs
    ]
    
    inserted = 0
    if all_langs_data:
        with Session(engine) as session:
            stmt = pg_insert(Language).values(all_langs_data).on_conflict_do_nothing(
                index_elements=['id']
            )
            result = session.execute(stmt)
            session.commit()
            inserted = result.rowcount if result.rowcount >= 0 else 0
        
    context.log.info(f"✅ 语言元数据播种完成！新增了 {inserted} 门语言配置。")
    return MaterializeResult(metadata={"inserted_languages": inserted})
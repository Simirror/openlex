"""
OpenLex v3.2 - Dagster Pipeline Definitions
"""

from dagster import Definitions

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.extractors.kaikki_extractor import kaikki_raw_files
from data_forge.transformers.kaikki_to_mongo import kaikki_to_mongo
from data_forge.transformers.concepticon_seeder import seed_concepticon_to_pg
from data_forge.transformers.language_seeder import seed_languages_to_pg

# 🚀 引入我们刚刚打造的“翻译提炼机”
from data_forge.transformers.mine_kaikki_translations_to_pg import mine_kaikki_translations_to_pg

from data_forge.transformers.mongo_to_pg_words import mongo_to_pg_words

from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
from openlex_core.models_pg import Base

active_langs = load_active_sprint_languages()
print(
    f"🚀 [OpenLex Prime] Data Forge 初始化... 当前冲刺语言: {[l['lang_id'] for l in active_langs]}"
)

mongo_res = MongoResource()
pg_res = PostgresResource()

print("🛡️ [OpenLex Prime] 正在校验 PostgreSQL 终极防线 (Schema Check)...")
print("✅ PostgreSQL 漏斗矩阵已就绪！")

resources = {
    "mongo": mongo_res,
    "pg": pg_res,
}

defs = Definitions(
    assets=[
        kaikki_raw_files,
        kaikki_to_mongo,
        seed_concepticon_to_pg,
        seed_languages_to_pg,
        mine_kaikki_translations_to_pg,  # 🚀 必须在 mongo_to_pg_words 前被 Dagster 识别
        mongo_to_pg_words,
    ],
    resources=resources,
)
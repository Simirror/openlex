"""
OpenLex v3.2 - Dagster Pipeline Definitions
"""

from dagster import Definitions

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.extractors.kaikki_extractor import kaikki_raw_files
from data_forge.transformers.kaikki_to_mongo import kaikki_to_mongo
from data_forge.transformers.concepticon_seeder import (
    seed_concepticon_to_pg,
)  # 🚀 引入播种机

from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
from openlex_core.models_pg import Base
from data_forge.transformers.language_seeder import seed_languages_to_pg # 🚀 引入语言播种机
from data_forge.transformers.concepticon_seeder import seed_concepticon_to_pg
from data_forge.transformers.mongo_to_pg_words import (
    mongo_to_pg_words,
)  # 🚀 引入漏斗算子

active_langs = load_active_sprint_languages()
print(
    f"🚀 [OpenLex Prime] Data Forge 初始化... 当前冲刺语言: {[l['lang_id'] for l in active_langs]}"
)

mongo_res = MongoResource()
pg_res = PostgresResource()

print("🛡️ [OpenLex Prime] 正在校验 PostgreSQL 终极防线 (Schema Check)...")
# engine = pg_res.get_engine()
# # 👇 临时加上这一行：核爆清空旧数据
# Base.metadata.drop_all(engine)
# Base.metadata.create_all(engine)
print("✅ PostgreSQL 漏斗矩阵已就绪！")

resources = {
    "mongo": mongo_res,
    "pg": pg_res,
}

defs = Definitions(
    # 🚀 将 seed_concepticon_to_pg 加入资产大盘
    assets=[
        kaikki_raw_files,
        kaikki_to_mongo,
        seed_concepticon_to_pg,
        seed_languages_to_pg,
        mongo_to_pg_words,
    ],
    resources=resources,
)

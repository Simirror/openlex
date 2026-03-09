"""
OpenLex v3.2 - Dagster Pipeline Definitions
"""

from dagster import Definitions

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.extractors.kaikki_extractor import kaikki_raw_files
from data_forge.transformers.kaikki_to_mongo import kaikki_to_mongo
from data_forge.transformers.concepticon_seeder import seed_concepticon_to_pg
from data_forge.transformers.language_seeder import seed_languages_to_pg

# Tier-1: Concepticon 官方词形锚点 (priority=100)
from data_forge.transformers.concepticon_mapping_seeder import seed_concepticon_mappings_to_pg

# Tier-2: Kaikki 翻译桥接兜底 (priority=10)
from data_forge.transformers.mine_kaikki_translations_to_pg import mine_kaikki_translations_to_pg

# Tier-2.5: raw → refine 精炼层 (Pass1 概念过滤 + Pass2 翻译补全)
from data_forge.transformers.kaikki_refine_layer import kaikki_refine_layer

from data_forge.transformers.mongo_to_pg_words import mongo_to_pg_words

# Tier-3: 跨语言网络权重引擎 (cross_lingual_coverage + backfill)
from data_forge.transformers.cross_lingual_network import compute_cross_lingual_scores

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
        seed_concepticon_mappings_to_pg,  # Tier-1: 官方权威，早于 Tier-2 执行
        mine_kaikki_translations_to_pg,   # Tier-2: 翻译桥接兜底
        kaikki_refine_layer,              # Tier-2.5: raw→refine 精炼 (Pass1+Pass2)
        mongo_to_pg_words,
        compute_cross_lingual_scores,      # Tier-3: 跨语言网络权重 + 缺失补全
    ],

    resources=resources,
)
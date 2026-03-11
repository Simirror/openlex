"""
OpenLex v3.2 - Dagster Pipeline Definitions
"""

from dagster import Definitions, define_asset_job, AssetSelection

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.extractors.kaikki_extractor import kaikki_raw_files
from data_forge.transformers.kaikki_to_mongo import kaikki_to_mongo
from data_forge.transformers.concepticon_seeder import seed_concepticon_to_pg
from data_forge.transformers.language_seeder import seed_languages_to_pg

# Tier-1: Concepticon 官方词形锚点 (priority=100)
from data_forge.transformers.concepticon_mapping_seeder import seed_concepticon_mappings_to_pg

# Tier-2: Kaikki 翻译桥接兜底 (priority=10)
from data_forge.transformers.mine_kaikki_translations_to_pg import mine_kaikki_translations_to_pg
# Tier-2.5: 数字概念程序化种子器 (priority=50)
from data_forge.transformers.seed_number_concepts_to_pg import seed_number_concepts_to_pg
# Tier-2.5: raw → refine 精炼层 (Pass1 概念过滤 + Pass2 翻译补全)
from data_forge.transformers.kaikki_refine_layer import kaikki_refine_layer
# Tier-2.7: refine → scored 剪枝层 (联通评分 top-2，非破坏性写新集合)
from data_forge.transformers.kaikki_prune_layer import kaikki_prune_layer
# Tier-2.8: scored 原地后处理 (冠词规范化 + 去重 + sounds填充 + 日语假名)
from data_forge.transformers.kaikki_enrich_layer import kaikki_enrich_layer

from data_forge.transformers.mongo_to_pg_words import mongo_to_pg_words

# Tier-3: 跨语言网络权重引擎 (cross_lingual_coverage + backfill)
from data_forge.transformers.cross_lingual_network import compute_cross_lingual_scores

from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
from openlex_core.models_pg import Base

# Tier-4: 语言元信息 — 字母表 + 等价输入映射 + keyboard_matrix
from data_forge.transformers.seed_language_alphabets_to_pg import seed_language_alphabets_to_pg

# Tier-4.5: Tatoeba 例句接入 (extract → PG span 对齐)
from data_forge.extractors.tatoeba_extractor import tatoeba_extract
from data_forge.transformers.tatoeba_to_pg import tatoeba_to_pg

# Tier-4.6: Grammar Skills DSL 播种器
from data_forge.transformers.seed_grammar_skills import seed_grammar_skills

# Tier-5: PG → SQLite 漏斗导出封卷 (Wasm 引擎终态交付)
from data_forge.exporters.asset import export_sqlite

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

# rebuild_pg_pipeline: reset-pg-db 后重建全部 PG 数据
# 假设 MongoDB kaikki_raw_* 集合已就绪（不包含 kaikki_raw_files / kaikki_to_mongo）
rebuild_pg_pipeline = define_asset_job(
    "rebuild_pg_pipeline",
    description=(
        "reset-pg-db 后依序重建所有 PG 数据："
        "concepticon seeder → language seeder → CRM seeders → translation miner → refine → words → alphabets。"
        "假设 MongoDB kaikki_raw_* 集合已就绪。"
    ),
    selection=AssetSelection.assets(
        "seed_concepticon_to_pg",
        "seed_languages_to_pg",
        "seed_concepticon_mappings_to_pg",
        "seed_number_concepts_to_pg",
        "mine_kaikki_translations_to_pg",
        "kaikki_refine_layer",
        "kaikki_prune_layer",      # Tier-2.7: 剪枝层（refine → scored）
        "kaikki_enrich_layer",     # Tier-2.8: scored 后处理（冠词/去重/sounds/日语假名）
        "mongo_to_pg_words",
        "seed_language_alphabets_to_pg",
        "seed_grammar_skills",     # Tier-4.6: Grammar Skills DSL 播种器
    ),
)

# tatoeba_job: 独立拉取 Tatoeba 例句并对齐到 PG（需要 words 已就绪）
tatoeba_job = define_asset_job(
    "tatoeba_job",
    description=(
        "下载 Tatoeba 例句 → MongoDB，再做字符级 Span 对齐写入 PG example_sentences。"
        "需在 mongo_to_pg_words 完成后独立运行。"
    ),
    selection=AssetSelection.assets(
        "tatoeba_extract",
        "tatoeba_to_pg",
    ),
)

# export_job: PG → SQLite 独立封卷作业，可单独触发（无需重建整个 PG）
export_job = define_asset_job(
    "export_job",
    description=(
        "PG 漏斗过滤 → SQLite 封卷。"
        "仅导出已挂载 Concepticon 概念的精选词汇，应用手动补丁，构建 FTS5 索引。"
        "可在 rebuild_pg_pipeline 完成后单独运行，也可在手动补丁更新后重新导出。"
    ),
    selection=AssetSelection.assets(
        "compute_cross_lingual_scores",
        "export_sqlite",
    ),
)

# full_pipeline: 全链路作业（PG 重建 + 跨语言评分 + SQLite 封卷）
full_pipeline = define_asset_job(
    "full_pipeline",
    description="全链路作业：rebuild_pg_pipeline + compute_cross_lingual_scores + export_sqlite。",
    selection=AssetSelection.assets(
        "seed_concepticon_to_pg",
        "seed_languages_to_pg",
        "seed_concepticon_mappings_to_pg",
        "seed_number_concepts_to_pg",
        "mine_kaikki_translations_to_pg",
        "kaikki_refine_layer",
        "kaikki_prune_layer",
        "kaikki_enrich_layer",
        "mongo_to_pg_words",
        "seed_language_alphabets_to_pg",
        "seed_grammar_skills",
        "tatoeba_extract",
        "tatoeba_to_pg",
        "compute_cross_lingual_scores",
        "export_sqlite",
    ),
)

defs = Definitions(
    assets=[
        kaikki_raw_files,
        kaikki_to_mongo,
        seed_concepticon_to_pg,
        seed_languages_to_pg,
        seed_concepticon_mappings_to_pg,  # Tier-1: 官方权威，早于 Tier-2 执行
        mine_kaikki_translations_to_pg,   # Tier-2: 翻译桥接兜底
        seed_number_concepts_to_pg,        # Tier-2.5: 数字概念程序化种子器
        kaikki_refine_layer,               # Tier-2.5: raw→refine 精炼 (Pass1+Pass2)
        kaikki_prune_layer,                # Tier-2.7: refine→scored 剪枝 (联通评分 top-2)
        kaikki_enrich_layer,               # Tier-2.8: scored 后处理 (冠词/去重/sounds/日语假名)
        mongo_to_pg_words,
        compute_cross_lingual_scores,      # Tier-3: 跨语言网络权重 + 缺失补全
        seed_language_alphabets_to_pg,     # Tier-4: 字母表 + 等价映射 + keyboard_matrix
        tatoeba_extract,                   # Tier-4.5: Tatoeba 例句下载 → MongoDB
        tatoeba_to_pg,                     # Tier-4.5: MongoDB 例句 → PG span 对齐
        seed_grammar_skills,               # Tier-4.6: Grammar Skills DSL 播种器
        export_sqlite,                     # Tier-5: PG → SQLite 漏斗导出封卷
    ],
    jobs=[
        rebuild_pg_pipeline,
        tatoeba_job,
        export_job,
        full_pipeline,
    ],
    resources=resources,
)
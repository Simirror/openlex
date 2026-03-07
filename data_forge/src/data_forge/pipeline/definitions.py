"""
OpenLex v3.2 - Dagster Pipeline Definitions
架构师防线：这是 Data Forge 的心脏，所有的 SDA 资产、资源与 IO 管理器都在此注册。
"""

from dagster import Definitions

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.extractors.kaikki_extractor import kaikki_raw_files
from data_forge.transformers.kaikki_to_mongo import kaikki_to_mongo # 🚀 新增入湖算子
from data_forge.resources.mongo_resource import MongoResource # 🚀 新增数据湖引擎

active_langs = load_active_sprint_languages()
print(f"🚀 [OpenLex Prime] Data Forge 初始化... 当前冲刺语言: {[l['lang_id'] for l in active_langs]}")

# 注册底层资源
resources = {
    "mongo": MongoResource(), # 为所有需要 Mongo 的算子提供单例连接池
}

defs = Definitions(
    assets=[kaikki_raw_files, kaikki_to_mongo], # 挂载提取与入湖算子
    resources=resources,
)
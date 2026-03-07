from pathlib import Path
from dagster import Definitions, load_assets_from_modules, FilesystemIOManager

# 📥 阶段 1 & 2: 提取与入湖 (Extract & Load)
from data_forge.plugins.kaikki import assets_extract as kaikki_extract
from data_forge.plugins.tatoeba import assets_extract as tatoeba_extract

# ⚙️ 阶段 3: 清洗转化入仓 (Transform)
from data_forge.plugins.kaikki import assets_transform as kaikki_transform
from data_forge.plugins.tatoeba import assets_transform as tatoeba_transform

# 🏛️ 阶段 4: Concepticon 概念层 (四阶段: 骨架 → 映射 → 精确对齐 → Meilisearch 模糊补全)
from data_forge.plugins.concepts import assets_seed as concepts_concepticon

# 📊 阶段 5: 词典完整度审计
from data_forge.plugins.audit import assets_audit as audit

# 🛡️ 基建层
from data_forge import assets_init

# 持久化 IO Manager
io_storage_dir = Path("data/dagster_io")
io_storage_dir.mkdir(parents=True, exist_ok=True)
persistent_io_manager = FilesystemIOManager(base_dir=str(io_storage_dir))

all_assets = load_assets_from_modules([
    assets_init,              # infrastructure: pg_warehouse_schema
    kaikki_extract,           # data_lake: kaikki_raw_files, kaikki_mongodb_collection
    tatoeba_extract,          # data_lake: tatoeba_raw_files, tatoeba_mongodb_collection
    kaikki_transform,         # data_warehouse: kaikki_pg_warehouse, kaikki_meili_word_index
    tatoeba_transform,        # data_warehouse: tatoeba_pg_warehouse
    concepts_concepticon,     # knowledge_graph: concepticon_master_concepts,
                              #                  concepticon_lang_seed,
                              #                  concepticon_kaikki_alignment,
                              #                  concepticon_meili_gapfill
    audit,                    # audit: lexicon_audit_report
])

defs = Definitions(
    assets=all_assets,
    resources={"io_manager": persistent_io_manager}
)
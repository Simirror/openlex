"""
OpenLex v3.2 - Kaikki → MongoDB 入湖 (@asset 轻量编排层)
入湖逻辑已提取到 data_forge.kaikki.ingestor，此文件仅负责 Dagster 编排。
"""
from pathlib import Path
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.resources.mongo_resource import MongoResource
from data_forge.kaikki.ingestor import ingest_file

_DATA_FORGE_ROOT = Path(__file__).resolve().parents[3]
_KAIKKI_RAW_DIR = _DATA_FORGE_ROOT / "data_lake" / "raw" / "kaikki"


@asset(
    group_name="transformers",
    description="读取本地 Kaikki JSONL 文件，批量原样灸入 MongoDB 数据湖",
    deps=["kaikki_raw_files"],
)
def kaikki_to_mongo(context: AssetExecutionContext, mongo: MongoResource) -> MaterializeResult:
    if not _KAIKKI_RAW_DIR.exists():
        raise FileNotFoundError(
            f"找不到数据湖目录 [{_KAIKKI_RAW_DIR}]，请先执行 kaikki_raw_files 资产。"
        )

    db = mongo.get_db()
    checkpoints_col = db["etl_checkpoints"]
    ingestion_stats = {}

    for filepath in sorted(_KAIKKI_RAW_DIR.glob("kaikki_*.jsonl*")):
        lang_id = filepath.name.replace("kaikki_", "").split(".")[0]
        target_col = db[f"kaikki_raw_{lang_id}"]
        status = ingest_file(filepath, target_col, checkpoints_col, log=context.log)
        ingestion_stats[lang_id] = status

    return MaterializeResult(
        metadata={"ingestion_status": MetadataValue.json(ingestion_stats)}
    )


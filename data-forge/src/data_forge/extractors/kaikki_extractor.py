"""
OpenLex v3.2 - Kaikki 智能下载器 (@asset 轻量编排层)
下载逻辑已提取到 data_forge.kaikki.downloader，此文件仅负责 Dagster 编排。
"""
from pathlib import Path
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue
from langcode_turner import langcode_turner
from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.kaikki.downloader import download_lang_file

# data-forge 包根目录（绝对路径，消除对 CWD 的依赖）
_DATA_FORGE_ROOT = Path(__file__).resolve().parents[3]
_KAIKKI_RAW_DIR = _DATA_FORGE_ROOT / "data_lake" / "raw" / "kaikki"


@asset(
    group_name="extractors",
    description="智能下载 Kaikki 压缩版 JSONL (支持 GZ 提速与原生维基探测，严格遵守断点续传)",
)
def kaikki_raw_files(context: AssetExecutionContext) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    _KAIKKI_RAW_DIR.mkdir(parents=True, exist_ok=True)

    stats = {}
    downloaded_files = []

    for lang_conf in active_langs:
        lang_id = lang_conf["lang_id"]
        lang_name = langcode_turner(lang_id).ref_name.capitalize()
        file_path = _KAIKKI_RAW_DIR / f"kaikki_{lang_id}.jsonl.gz"

        file_stats = download_lang_file(lang_id, lang_name, file_path, log=context.log)
        stats[lang_id] = file_stats
        downloaded_files.append(str(file_path))

    return MaterializeResult(
        metadata={
            "files_ready": len(downloaded_files),
            "download_stats": MetadataValue.json(stats),
            "storage_path": str(_KAIKKI_RAW_DIR),
        }
    )


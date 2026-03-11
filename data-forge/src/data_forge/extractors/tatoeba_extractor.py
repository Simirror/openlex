"""
data-forge/src/data_forge/extractors/tatoeba_extractor.py
============================================================
Tatoeba 例句提取器（Dagster @asset）

负责：
  1. 下载 Tatoeba 每语言例句 TSV（断点续传 ✅）
  2. 解析后存入 MongoDB `tatoeba_raw_{lang_id}` 集合
  3. 依赖 `mongo_to_pg_words`（需要 words 表已就绪，用于下游 span 对齐）

下载 URL 格式（Tatoeba 官方）：
  https://downloads.tatoeba.org/exports/per_language/{iso639_3}/{iso639_3}_sentences_detailed.tsv.bz2

TSV 列格式（sentences_detailed）：
  sentence_id \\t lang \\t text \\t owner \\t added \\t last_modified
"""

import bz2
import hashlib
import logging
from pathlib import Path
from typing import Any

import requests
from dagster import AssetExecutionContext, MaterializeResult, MetadataValue, asset
from pymongo import InsertOne, UpdateOne

from data_forge.pipeline.config_loader import load_active_sprint_languages

logger = logging.getLogger(__name__)

_DATA_FORGE_ROOT = Path(__file__).resolve().parents[3]
_TATOEBA_RAW_DIR = _DATA_FORGE_ROOT / "data_lake" / "raw" / "tatoeba"
_TATOEBA_BASE_URL = "https://downloads.tatoeba.org/exports/per_language"

# 每语言最多摄入的例句数（MVP 限流，防止撑爆 MongoDB）
_MAX_SENTENCES_PER_LANG = 100_000
_BATCH_SIZE = 5_000

# 连接超时 / 读取流超时（秒）
_HTTP_TIMEOUT = (10, 120)


def _tatoeba_url(lang_id: str) -> str:
    return f"{_TATOEBA_BASE_URL}/{lang_id}/{lang_id}_sentences_detailed.tsv.bz2"


def _file_md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def download_tatoeba_file(lang_id: str, dest_path: Path, log=None) -> dict[str, Any]:
    """
    下载指定语言的 Tatoeba 例句压缩包（支持断点续传）。

    Returns:
        {"status": "downloaded"|"skipped", "size_mb": float}
    """
    def _log(msg: str):
        if log:
            log.info(msg)
        else:
            logger.info(msg)

    if dest_path.exists():
        _log(f"[Tatoeba] {lang_id}: 文件已存在，跳过下载 ({dest_path.stat().st_size / 1e6:.1f} MB)")
        return {"status": "skipped", "size_mb": dest_path.stat().st_size / 1e6}

    url = _tatoeba_url(lang_id)
    _log(f"[Tatoeba] {lang_id}: 下载中 → {url}")

    try:
        with requests.get(url, stream=True, timeout=_HTTP_TIMEOUT) as r:
            r.raise_for_status()
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = dest_path.with_suffix(".tmp")
            with open(tmp_path, "wb") as f:
                for chunk in r.iter_content(chunk_size=65536):
                    f.write(chunk)
            tmp_path.rename(dest_path)
        size_mb = dest_path.stat().st_size / 1e6
        _log(f"[Tatoeba] {lang_id}: 下载完成 ({size_mb:.1f} MB)")
        return {"status": "downloaded", "size_mb": size_mb}

    except requests.HTTPError as e:
        if e.response is not None and e.response.status_code == 404:
            _log(f"[Tatoeba] {lang_id}: 该语言没有 Tatoeba 数据 (404), 跳过")
            return {"status": "not_found", "size_mb": 0}
        raise


def load_tatoeba_to_mongo(
    lang_id: str,
    tsv_bz2_path: Path,
    raw_col,
    log=None,
) -> dict[str, Any]:
    """
    将 Tatoeba 压缩 TSV 解析后写入 MongoDB `tatoeba_raw_{lang_id}` 集合。

    文档结构：
    {
        "_id": tatoeba_sentence_id (int),
        "lang": lang_id (str),
        "text": sentence_text (str),
        "owner": username (str|None),
        "added": ISO date str (str|None),
        "md5": sentence text md5 (用于幂等去重)
    }

    Returns:
        {"inserted": int, "skipped": int, "total": int}
    """
    def _log(msg: str):
        if log:
            log.info(msg)
        else:
            logger.info(msg)

    if not tsv_bz2_path.exists():
        _log(f"[Tatoeba→Mongo] {lang_id}: 文件不存在，跳过")
        return {"inserted": 0, "skipped": 0, "total": 0}

    # 建立 _id 索引用于幂等 upsert
    raw_col.create_index("_id", unique=True)

    inserted = 0
    skipped = 0
    total = 0
    ops: list = []

    _log(f"[Tatoeba→Mongo] {lang_id}: 开始解析 {tsv_bz2_path.name}…")

    with bz2.open(tsv_bz2_path, "rt", encoding="utf-8") as f:
        for line in f:
            if total >= _MAX_SENTENCES_PER_LANG:
                _log(f"[Tatoeba→Mongo] {lang_id}: 达到每语言上限 {_MAX_SENTENCES_PER_LANG:,}，停止")
                break

            line = line.rstrip("\n")
            parts = line.split("\t")
            if len(parts) < 3:
                continue

            try:
                sent_id = int(parts[0])
            except ValueError:
                continue

            text = parts[2].strip()
            if not text:
                continue

            doc = {
                "_id": sent_id,
                "lang": lang_id,
                "text": text,
                "owner": parts[3].strip() if len(parts) > 3 else None,
                "added": parts[4].strip() if len(parts) > 4 else None,
                "md5": hashlib.md5(text.encode("utf-8")).hexdigest(),
            }

            # upsert：已存在不重复写
            ops.append(
                UpdateOne({"_id": sent_id}, {"$setOnInsert": doc}, upsert=True)
            )
            total += 1

            if len(ops) >= _BATCH_SIZE:
                result = raw_col.bulk_write(ops, ordered=False)
                inserted += result.upserted_count
                skipped += len(ops) - result.upserted_count
                ops = []

    if ops:
        result = raw_col.bulk_write(ops, ordered=False)
        inserted += result.upserted_count
        skipped += len(ops) - result.upserted_count

    _log(f"[Tatoeba→Mongo] {lang_id}: 完成 total={total:,} inserted={inserted:,} skipped={skipped:,}")
    return {"inserted": inserted, "skipped": skipped, "total": total}


# ── Dagster @asset ────────────────────────────────────────────────────────────

@asset(
    group_name="extractors",
    required_resource_keys={"mongo"},
    description=(
        "下载 Tatoeba 每语言例句 TSV（断点续传）并摄入 MongoDB tatoeba_raw_* 集合。"
        "上限每语言 100K 句，超出截断。"
    ),
)
def tatoeba_extract(context: AssetExecutionContext) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    _TATOEBA_RAW_DIR.mkdir(parents=True, exist_ok=True)

    mongo_client = context.resources.mongo.get_client()
    db = mongo_client["openlex_lake"]

    all_stats: dict[str, Any] = {}

    for lang_conf in active_langs:
        lang_id = lang_conf["lang_id"]
        dest_path = _TATOEBA_RAW_DIR / f"tatoeba_{lang_id}.tsv.bz2"

        # Step 1: 下载
        dl_stat = download_tatoeba_file(lang_id, dest_path, log=context.log)

        if dl_stat["status"] == "not_found":
            all_stats[lang_id] = {"status": "no_data"}
            continue

        # Step 2: 摄入 MongoDB
        col = db[f"tatoeba_raw_{lang_id}"]
        ingest_stat = load_tatoeba_to_mongo(lang_id, dest_path, col, log=context.log)

        all_stats[lang_id] = {**dl_stat, **ingest_stat}

    total_docs = sum(s.get("total", 0) for s in all_stats.values())

    return MaterializeResult(
        metadata={
            "langs_processed": len(all_stats),
            "total_sentences": total_docs,
            "per_lang_stats": MetadataValue.json(all_stats),
        }
    )

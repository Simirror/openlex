"""
Kaikki → MongoDB 入湖纯逻辑。无 Dagster 依赖，可独立单测。

公开 API:
    calculate_file_hash(filepath) -> str
    ingest_file(filepath, target_col, checkpoints_col, log=None) -> str
"""
import gzip
import hashlib
import json
from pathlib import Path

from pymongo import InsertOne

_BATCH_SIZE = 10_000
_REPORT_EVERY = 50_000


def calculate_file_hash(filepath: Path, chunk_size: int = 8 * 1024 * 1024) -> str:
    """计算文件 SHA-256 指纹，自动兼容 .jsonl 和 .jsonl.gz。"""
    sha256 = hashlib.sha256()
    open_fn = gzip.open if filepath.suffix == ".gz" else open
    with open_fn(filepath, "rb") as f:
        for block in iter(lambda: f.read(chunk_size), b""):
            sha256.update(block)
    return sha256.hexdigest()


def ingest_file(filepath: Path, target_col, checkpoints_col, log=None) -> str:
    """
    将单个 Kaikki JSONL(.gz) 文件原样灌入 MongoDB 集合。

    流程:
    1. SHA-256 Hash 幂等检查 → 若 Hash 命中则跳过
    2. Hash 变更 → 清空旧集合重新灌入
    3. 10000 条/批流式写入，gz 按记录数汇报进度
    4. 幂等建查询索引
    5. 更新 Checkpoint 记录

    Returns:
        'skipped_hash_matched' | '{n}_records_inserted'
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    lang_id = filepath.name.replace("kaikki_", "").split(".")[0]
    _log(f"🔍 [Hash Check] 计算 {filepath.name} 指纹...")
    current_hash = calculate_file_hash(filepath)

    checkpoint = checkpoints_col.find_one({"file_name": filepath.name})
    if checkpoint and checkpoint.get("file_hash") == current_hash:
        _log(f"✅ Hash 命中 ({current_hash[:8]}...)，跳过重复入湖。")
        _ensure_indexes(target_col, lang_id)
        return "skipped_hash_matched"

    if checkpoint:
        _log(f"⚠️ 文件 Hash 已变更，清空旧集合重新灌入...")
        target_col.delete_many({})

    is_gz = filepath.name.endswith(".gz")
    open_fn = gzip.open if is_gz else open
    mode = "rt" if is_gz else "r"

    _log(f"🚀 [{lang_id.upper()}] 开始灌入: {filepath.name}")
    batch: list = []
    total_inserted = 0

    with open_fn(filepath, mode, encoding="utf-8") as f:
        for line in f:
            try:
                doc = json.loads(line)
                doc["_openlex_etl_hash"] = current_hash
                batch.append(InsertOne(doc))
            except (json.JSONDecodeError, Exception):
                continue

            if len(batch) >= _BATCH_SIZE:
                target_col.bulk_write(batch)
                total_inserted += len(batch)
                batch = []
                if total_inserted % _REPORT_EVERY == 0:
                    _log(f"⏳ [{lang_id.upper()}] 入湖中... {total_inserted:,} 条已写入")

    if batch:
        target_col.bulk_write(batch)
        total_inserted += len(batch)

    _log(f"🎉 [{lang_id.upper()}] 入湖完成！共写入 {total_inserted:,} 条原始数据。")
    _ensure_indexes(target_col, lang_id)

    checkpoints_col.update_one(
        {"file_name": filepath.name},
        {"$set": {"file_hash": current_hash, "total_records": total_inserted}},
        upsert=True,
    )
    return f"{total_inserted}_records_inserted"


def _ensure_indexes(target_col, lang_id: str) -> None:
    """幂等建立 MongoDB 查询索引（多次调用安全）。"""
    target_col.create_index(
        [("word", 1), ("pos", 1)], sparse=True, name="idx_word_pos", background=True
    )
    target_col.create_index(
        "lang_code", sparse=True, name="idx_lang_code", background=True
    )
    if lang_id == "eng":
        target_col.create_index(
            "translations", sparse=True, name="idx_translations", background=True
        )

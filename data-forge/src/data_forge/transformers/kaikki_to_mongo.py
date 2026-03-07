"""
OpenLex v3.2 - Kaikki to MongoDB Loader
架构师防线：
1. 原样入湖：将 Kaikki JSONL 原封不动砸入 Mongo，充当宽容的缓冲池。
2. 入湖级幂等性：基于文件 SHA-256 Hash 校验，若文件未变更则跳过 100% 重复 I/O。
3. 性能与可观测性：10000 条/批次极速写入，带百分比进度条。
"""

import os
import json
import hashlib
from pathlib import Path
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue
from pymongo import InsertOne

from data_forge.resources.mongo_resource import MongoResource

def calculate_file_hash(filepath: str, chunk_size: int = 8192 * 1024) -> str:
    """计算大文件的 SHA-256 Hash，内存安全"""
    sha256_hash = hashlib.sha256()
    with open(filepath, "rb") as f:
        for byte_block in iter(lambda: f.read(chunk_size), b""):
            sha256_hash.update(byte_block)
    return sha256_hash.hexdigest()

@asset(
    group_name="transformers",
    description="读取本地 Kaikki JSONL 文件，批量原样灌入 MongoDB 数据湖",
    deps=["kaikki_raw_files"] # 🔌 强依赖：必须在下载完成后执行
)
def kaikki_to_mongo(context: AssetExecutionContext, mongo: MongoResource) -> MaterializeResult:
    # 1. 连接数据湖
    db = mongo.get_db()
    checkpoints_col = db["etl_checkpoints"] # 专门用于记录文件 Hash 的表
    
    # 2. 从上下文中获取刚才下载的文件路径 (利用之前的 metadata)
    # 因为我们在单语种冲刺，这里我们可以直接去目标文件夹找
    PROJECT_ROOT = Path(__file__).resolve().parents[4]
    KAIKKI_RAW_DIR = PROJECT_ROOT / "data-forge" / "data_lake" / "raw" / "kaikki"
    
    if not KAIKKI_RAW_DIR.exists():
        raise FileNotFoundError("找不到 raw 目录，请确认 extractor 是否执行成功。")
        
    ingestion_stats = {}
    
    for filepath in KAIKKI_RAW_DIR.glob("kaikki_*.jsonl"):
        lang_id = filepath.stem.split("_")[1] # 提取 'eng'
        target_collection_name = f"kaikki_raw_{lang_id}"
        
        context.log.info(f"🔍 [Hash Check] 正在计算 {filepath.name} 的指纹...")
        current_hash = calculate_file_hash(str(filepath))
        
        # 3. 幂等性防线：依靠文件 Hash 判断是否重复入湖
        checkpoint = checkpoints_col.find_one({"file_name": filepath.name})
        if checkpoint and checkpoint.get("file_hash") == current_hash:
            context.log.info(f"✅ 命中数据湖 Hash 缓存 ({current_hash[:8]}...)，此文件已灌入 Mongo，跳过 I/O。")
            ingestion_stats[lang_id] = "Skipped (Hash Matched)"
            continue
            
        context.log.info(f"🚀 开始将 {filepath.name} 灌入 MongoDB 集合: {target_collection_name}...")
        target_col = db[target_collection_name]
        
        # 如果 Hash 不匹配（文件更新了），我们需要清空旧池子重新灌入
        if checkpoint:
            context.log.info(f"⚠️ 文件 Hash 已变更，正在清空旧集合 {target_collection_name}...")
            target_col.delete_many({})
            
        # 4. 工业级流式读取与批量写入 (Batch Insert)
        total_size = filepath.stat().st_size
        processed_bytes = 0
        last_logged_percent = 0
        batch_size = 10000
        batch = []
        total_inserted = 0
        
        with open(filepath, 'r', encoding='utf-8') as f:
            for line in f:
                processed_bytes += len(line.encode('utf-8'))
                
                try:
                    doc = json.loads(line)
                    # 补充数据血缘：记录这是哪一次入湖的
                    doc["_openlex_etl_hash"] = current_hash 
                    batch.append(InsertOne(doc))
                except json.JSONDecodeError:
                    continue # 容忍极个别的破损行，数据湖就是这么随性
                    
                if len(batch) >= batch_size:
                    target_col.bulk_write(batch)
                    total_inserted += len(batch)
                    batch = []
                    
                # 5. 进度追踪器 (基于字节的百分比)
                if total_size > 0:
                    percent = int((processed_bytes / total_size) * 100)
                    if percent - last_logged_percent >= 10:
                        context.log.info(f"⏳ [{lang_id.upper()}] 入湖进度: {percent}% ({total_inserted} 条记录已写入 Mongo)")
                        last_logged_percent = percent
                        
        # 扫尾：写入剩余不足一个 batch 的数据
        if batch:
            target_col.bulk_write(batch)
            total_inserted += len(batch)
            
        context.log.info(f"🎉 入湖完成！共向 {target_collection_name} 写入 {total_inserted} 条原始数据。")
        
        # 6. 更新 Checkpoint 记录，焊死防重防线
        checkpoints_col.update_one(
            {"file_name": filepath.name},
            {"$set": {"file_hash": current_hash, "total_records": total_inserted}},
            upsert=True
        )
        ingestion_stats[lang_id] = f"{total_inserted} records inserted"

    return MaterializeResult(
        metadata={
            "ingestion_status": MetadataValue.json(ingestion_stats)
        }
    )
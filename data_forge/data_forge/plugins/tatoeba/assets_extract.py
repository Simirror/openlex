import bz2
import csv
import urllib.request
from pathlib import Path
from dagster import asset, AssetExecutionContext
from pymongo import MongoClient, UpdateOne, ASCENDING
from tqdm import tqdm

from data_forge.core_config import settings

@asset(group_name="data_lake", description="1. 拉取 Tatoeba 语言包 (TSV.bz2)")
def tatoeba_raw_files(context: AssetExecutionContext) -> dict[str, Path]:
    tatoeba_config = settings.plugins.universal.tatoeba
    if not tatoeba_config:
        context.log.info("⏭️ 未配置 Tatoeba 插件，跳过执行。")
        return {}

    downloaded_paths = {}
    base_dir = Path("data/raw/tatoeba")
    base_dir.mkdir(parents=True, exist_ok=True)

    for lang_meta in tatoeba_config.target_languages:
        iso3 = lang_meta.iso_639_3
        if iso3 == "zho":
            iso3 = "cmn"  # Tatoeba 使用 'cmn' 代表中文
        # Tatoeba 官方下载链接规范 (如: eng_sentences.tsv.bz2)
        url = f"https://downloads.tatoeba.org/exports/per_language/{iso3}/{iso3}_sentences.tsv.bz2"
        dest_path = base_dir / f"tatoeba_{iso3}_sentences.tsv.bz2"

        if dest_path.exists() and not tatoeba_config.force_update_download:
            context.log.info(f"⏭️ {iso3.upper()} Tatoeba 文件已存在，跳过下载。")
        else:
            context.log.info(f"⬇️ 开始拉取 {iso3.upper()} 例句库压缩包...")
            # 真实生产中，依然需要挂载带重试机制和 proxy 的 urllib 请求
            urllib.request.urlretrieve(url, filename=dest_path)
            context.log.info(f"✅ 下载落盘成功: {dest_path}")
            
        downloaded_paths[iso3] = dest_path

    return downloaded_paths

@asset(group_name="data_lake", description="2. BZ2 流式解压入 MongoDB (增量拦截版)")
def tatoeba_mongodb_collection(context: AssetExecutionContext, tatoeba_raw_files: dict[str, Path]) -> str:
    client = MongoClient(settings.database.mongo_uri, serverSelectionTimeoutMS=3000)
    db = client["openlex_lake"]
    
    total_inserted = 0
    total_skipped = 0
    
    for iso3, filepath in tatoeba_raw_files.items():
        collection = db[f"tatoeba_raw_{iso3}"]
        
        # 1. 确保唯一索引存在
        collection.create_index([("tatoeba_id", ASCENDING)], unique=True)
        
        # -----------------------------------------------------------
        # 🚀 架构师防线：构建 O(1) 内存哈希集，彻底阻断冗余 I/O
        # -----------------------------------------------------------
        context.log.info(f"🔍 正在扫描数据湖，提取已入库的 {iso3.upper()} 例句 ID...")
        # 仅查询 tatoeba_id 字段，极大节省内存和网络带宽
        existing_ids = {
            doc["tatoeba_id"] for doc in collection.find({}, {"tatoeba_id": 1, "_id": 0})
        }
        context.log.info(f"🛡️ 内存防线建立完毕！已缓存 {len(existing_ids)} 个历史 ID。")

        operations = []
        batch_size = 5000 
        
        context.log.info(f"📦 正在流式解压并增量入湖 {iso3.upper()} 例句...")
        
        with bz2.open(filepath, 'rt', encoding='utf-8') as f:
            reader = csv.reader(f, delimiter='\t', quoting=csv.QUOTE_NONE)
            
            for row in reader:
                if len(row) < 3:
                    continue
                    
                sentence_id, lang_code, text = row[0], row[1], row[2]
                
                # 🚀 核心拦截：如果 ID 已经在湖里，直接放过，不产生任何数据库交互！
                if sentence_id in existing_ids:
                    total_skipped += 1
                    continue
                
                doc = {
                    "tatoeba_id": sentence_id,
                    "text": text,
                    "_source_lang_iso3": iso3
                }
                
                operations.append(
                    UpdateOne(
                        {"tatoeba_id": sentence_id},
                        {"$set": doc},
                        upsert=True
                    )
                )
                
                if len(operations) >= batch_size:
                    collection.bulk_write(operations)
                    total_inserted += len(operations)
                    operations = []
                    
            # 刷入尾部增量数据
            if operations:
                collection.bulk_write(operations)
                total_inserted += len(operations)

        context.log.info(f"🎉 {iso3.upper()} 增量入湖完毕！新写入: {total_inserted} 条，极速跳过: {total_skipped} 条。")

    return "SUCCESS_TATOEBA_INCREMENTAL_INGESTION"
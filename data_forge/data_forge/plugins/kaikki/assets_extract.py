import hashlib
import os
import json
import urllib.request
from pathlib import Path
from dagster import asset, AssetExecutionContext
from pymongo import MongoClient, UpdateOne, ASCENDING
from tqdm import tqdm  # 🚀 引入进度条神器

from data_forge.core_config import settings


def _download_progress_hook(tqdm_instance):
    """闭包生成器：桥接 urllib 和 tqdm 的进度钩子"""
    last_block = [0]

    def update_to(block_num=1, block_size=1, total_size=None):
        if total_size is not None:
            tqdm_instance.total = total_size
        tqdm_instance.update((block_num - last_block[0]) * block_size)
        last_block[0] = block_num

    return update_to


@asset(group_name="data_lake", description="1. 本地化下载 Kaikki JSONL (Local-First)")
def kaikki_raw_files(context: AssetExecutionContext) -> dict[str, Path]:
    kaikki_config = settings.plugins.universal.kaikki
    proxy_url = settings.network.proxy_url

    if proxy_url:
        proxy_handler = urllib.request.ProxyHandler(
            {"http": proxy_url, "https": proxy_url}
        )
        opener = urllib.request.build_opener(proxy_handler)
        urllib.request.install_opener(opener)
        context.log.info(f"🛡️ 已挂载全局下载代理: {proxy_url}")

    downloaded_paths = {}
    base_dir = Path("data/raw/kaikki")
    base_dir.mkdir(parents=True, exist_ok=True)

    # 🚀 遍历标准化后的 TargetLanguage 实体
    for lang_meta in kaikki_config.target_languages:
        iso3 = lang_meta.iso_639_3  # e.g., 'est'
        url_name = lang_meta.ref_name  # e.g., 'Estonian'

        # 请求外网时：必须妥协使用 url_name
        url = f"https://kaikki.org/dictionary/{url_name}/kaikki.org-dictionary-{url_name}.jsonl"
        # 内部落盘时：绝对使用 iso3
        dest_path = base_dir / f"kaikki_{iso3}.jsonl"

        if dest_path.exists() and not kaikki_config.force_update_download:
            context.log.info(f"⏭️ {iso3.upper()} 本地文件已存在，跳过下载: {dest_path}")
        else:
            context.log.info(
                f"⬇️ 开始锁定并下载 {iso3.upper()} ({url_name}) 核心词库..."
            )
            with tqdm(
                unit="B",
                unit_scale=True,
                unit_divisor=1024,
                miniters=1,
                desc=f"DL {iso3.upper()}",
            ) as t:
                urllib.request.urlretrieve(
                    url, filename=dest_path, reporthook=_download_progress_hook(t)
                )
            context.log.info(f"✅ 下载落盘成功: {dest_path}")

        downloaded_paths[iso3] = dest_path

    return downloaded_paths


@asset(group_name="data_lake", description="2. 将本地 JSONL 灌入 MongoDB 数据湖 (指纹防线版)")
def kaikki_mongodb_collection(context: AssetExecutionContext, kaikki_raw_files: dict[str, Path]) -> str:
    client = MongoClient(settings.database.mongo_uri, serverSelectionTimeoutMS=3000)
    db = client["openlex_lake"]
    total_inserted = 0
    total_skipped = 0
    
    for iso3, filepath in kaikki_raw_files.items():
        collection = db[f"kaikki_raw_{iso3}"]
        
        # 🚀 1. 建立基于文档指纹的唯一索引 (替代原来极其缓慢的复合比对)
        collection.create_index([("_doc_hash", ASCENDING)], unique=True)
        
        # -----------------------------------------------------------
        # 🚀 2. 架构师防线：抽取已有哈希，构建 O(1) 内存集
        # -----------------------------------------------------------
        context.log.info(f"🔍 正在扫描数据湖，提取已入库的 {iso3.upper()} 词汇指纹...")
        # 仅查询 _doc_hash 字段，极大节省内存
        existing_hashes = {
            doc["_doc_hash"] for doc in collection.find({"_doc_hash": {"$exists": True}}, {"_doc_hash": 1, "_id": 0})
        }
        context.log.info(f"🛡️ 内存防线建立完毕！已缓存 {len(existing_hashes)} 个历史指纹。")

        operations = []
        batch_size = 5000
        file_size = os.path.getsize(filepath)
        
        with open(filepath, 'r', encoding='utf-8') as f, \
             tqdm(total=file_size, unit='B', unit_scale=True, desc=f"Mongo {iso3.upper()}") as pbar:
             
            for line in f:
                # 记录物理读取进度
                pbar.update(len(line.encode('utf-8')))
                
                # 🚀 核心拦截：计算当前原始文本行的 MD5 指纹
                line_hash = hashlib.md5(line.encode('utf-8')).hexdigest()
                
                # 如果指纹存在，说明这行数据连一个标点符号都没变过，直接放过！
                if line_hash in existing_hashes:
                    total_skipped += 1
                    continue
                
                try:
                    doc = json.loads(line)
                    doc['_source_lang_iso3'] = iso3 
                    doc['_doc_hash'] = line_hash # 烙上唯一指纹
                    
                    operations.append(
                        UpdateOne(
                            {"_doc_hash": line_hash}, # 极速匹配
                            {"$set": doc},
                            upsert=True
                        )
                    )
                    
                    if len(operations) >= batch_size:
                        collection.bulk_write(operations)
                        total_inserted += len(operations)
                        operations = []
                        
                except json.JSONDecodeError:
                    pass # 静默跳过脏格式
                    
        # 处理尾部数据
        if operations:
            collection.bulk_write(operations)
            total_inserted += len(operations)

    context.log.info(f"🎉 Kaikki 增量入湖完毕！新写入: {total_inserted} 条，极速跳过: {total_skipped} 条。")
    return "SUCCESS_KAIKKI_INCREMENTAL_INGESTION"

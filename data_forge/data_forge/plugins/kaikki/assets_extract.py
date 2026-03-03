import os
import json
import urllib.request
from pathlib import Path
from dagster import asset, AssetExecutionContext
from pymongo import MongoClient, UpdateOne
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
    kaikki_config = settings.plugins.get("kaikki")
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


@asset(group_name="data_lake", description="2. 将本地 JSONL 灌入 MongoDB 数据湖")
def kaikki_mongodb_collection(
    context: AssetExecutionContext, kaikki_raw_files: dict[str, Path]
) -> str:
    # 🚀 防御性探针：将超时时间从默认的 30 秒缩短为 3 秒 (Fail-Fast)
    client = MongoClient(settings.database.mongo_uri, serverSelectionTimeoutMS=3000)

    try:
        # 发送 ping 命令测试连接
        client.admin.command("ping")
        context.log.info("🔌 MongoDB 数据湖连接成功，通道已建立。")
    except Exception as e:
        # 🚀 架构级降级策略：打出警告并抛出异常
        context.log.error(f"❌ 无法连接到 MongoDB: {e}")
        context.log.warning(
            "💾 降级生效：数据已安全保留在本地磁盘！等待数据库恢复后，请在 Dagster 中重试本节点。"
        )
        raise  # 必须 raise，让 Dagster 知道这个资产失败了，切断下游传递

    db = client["openlex_lake"]
    total_inserted = 0

    # 这里的 lang 现在是纯粹的 iso3 代码 (如 'est', 'eng')
    for iso3, filepath in kaikki_raw_files.items():
        # 🚀 集合命名绝对标准化：kaikki_raw_est
        collection = db[f"kaikki_raw_{iso3}"]

        operations = []
        batch_size = 5000
        file_size = os.path.getsize(filepath)

        with (
            open(filepath, "r", encoding="utf-8") as f,
            tqdm(
                total=file_size, unit="B", unit_scale=True, desc=f"Mongo {iso3.upper()}"
            ) as pbar,
        ):

            for line_num, line in enumerate(f):
                pbar.update(len(line.encode("utf-8")))

                try:
                    doc = json.loads(line)
                    # 🚀 打上 ISO-639-3 的思想钢印，为后续流转铺平道路
                    doc["_source_lang_iso3"] = iso3

                    operations.append(
                        UpdateOne(
                            {
                                "word": doc.get("word"),
                                "pos": doc.get("pos"),
                                "senses": doc.get("senses"),
                            },
                            {"$set": doc},
                            upsert=True,
                        )
                    )
                    if len(operations) >= batch_size:
                        collection.bulk_write(operations)
                        total_inserted += len(operations)
                        operations = []

                except json.JSONDecodeError:
                    pass  # 静默跳过脏格式

        if operations:
            collection.bulk_write(operations)
            total_inserted += len(operations)

    context.log.info(f"🎉 入湖完毕！总计写入 {total_inserted} 条文档。")
    return "SUCCESS_LAKE_INGESTION"

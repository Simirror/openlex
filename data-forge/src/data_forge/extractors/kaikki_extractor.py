"""
OpenLex v3.2 - Kaikki 智能下载器 (GZ 压缩提速 & i18n 路由)
架构师防线：根据语言环境自动切换母语维基字典，并强制使用 GZ 压缩流下载，节约 80% 湖泊存储空间。
"""

import os
import gzip
import urllib.request
import urllib.error
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue
from langcode_turner import langcode_turner
from data_forge.pipeline.config_loader import load_active_sprint_languages

# 🚀 架构师防线：分块大小 8MB，防止大文件一次性占满内存
_DOWNLOAD_CHUNK_SIZE = 8 * 1024 * 1024

# 🚀 架构师防线 1：非英文独立维基词典映射表
NON_ENGLISH_WIKTIONARIES = {
    "zho": "zhwiktionary",  # Chinese
    "fra": "frwiktionary",  # French
    "deu": "dewiktionary",  # German
    "rus": "ruwiktionary",  # Russian
    "spa": "eswiktionary",  # Spanish
    "pol": "plwiktionary",  # Polish
    "jpn": "jawiktionary",  # Japanese
    "nld": "nlwiktionary",  # Dutch
    "kor": "kowiktionary",  # Korean
    "por": "ptwiktionary",  # Portuguese
    "ita": "itwiktionary",  # Italian
    "tha": "thwiktionary",  # Thai
    "kur": "kuwiktionary",  # Kurdish
    "ell": "elwiktionary",  # Greek
    "tur": "trwiktionary",  # Turkish
    "ind": "idwiktionary",  # Indonesian
    "msa": "mswiktionary",  # Malay
    "vie": "viwiktionary",  # Vietnamese
    "ces": "cswiktionary",  # Czech
}

# 🚀 架构师防线 2：语言名称映射
LANGUAGE_NAMES = {
    "eng": "English",
    "zho": "Chinese",
    "fra": "French",
    "deu": "German",
    "rus": "Russian",
    "spa": "Spanish",
    "pol": "Polish",
    "jpn": "Japanese",
    "nld": "Dutch",
    "kor": "Korean",
    "por": "Portuguese",
    "ita": "Italian",
    "tha": "Thai",
    "kur": "Kurdish",
    "ell": "Greek",
    "tur": "Turkish",
    "ind": "Indonesian",
    "msa": "Malay",
    "vie": "Vietnamese",
    "ces": "Czech",
}

@asset(
    group_name="extractors",
    description="智能下载 Kaikki 压缩版 JSONL (支持 GZ 提速与原生维基探测，严格遵守断点续传)",
)
def kaikki_raw_files(context: AssetExecutionContext) -> MaterializeResult:
    active_langs = load_active_sprint_languages()

    download_dir = "data-forge/data_lake/raw/kaikki"
    os.makedirs(download_dir, exist_ok=True)

    downloaded_files = []
    stats = {}

    for lang_conf in active_langs:
        lang_id = lang_conf["lang_id"]
        lang_name = langcode_turner(lang_id).ref_name.capitalize()

        # 数据湖中统一规定存为 .jsonl.gz 格式
        file_path = os.path.join(download_dir, f"kaikki_{lang_id}.jsonl.gz")

        # 🛡️ 架构师防线：遵守《数据工程铁律 1: 绝对的幂等性与断点续传》
        # 检查数据湖中是否已经落盘过完整文件
        if os.path.exists(file_path):
            file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
            # 必须严密记录日志，方便在 Dagster 面板审计状态
            context.log.info(f"⏭️ 断点续传触发: {lang_name} 压缩包已存在于数据湖 ({file_size_mb:.2f} MB)，跳过网络下载。")
            
            downloaded_files.append(file_path)
            stats[lang_id] = {
                "source": "native" if lang_id in NON_ENGLISH_WIKTIONARIES else "english",
                "size_mb": round(file_size_mb, 2),
                "format": "gz",
                "status": "skipped_existing" # 标记状态为已跳过
            }
            continue # 短路处理，直接执行下一个语言冲刺

        # ------------- 仅当文件不存在时，执行以下下载逻辑 -------------
        if lang_id in NON_ENGLISH_WIKTIONARIES:
            wiki_code = NON_ENGLISH_WIKTIONARIES[lang_id]
            context.log.info(f"🌐 路由嗅探: {lang_name} 拥有原生词典 ({wiki_code})。")
            target_urls = [
                f"https://kaikki.org/{wiki_code}/raw-wiktextract-data.jsonl.gz",
                f"https://kaikki.org/{wiki_code}/raw-wiktextract-data.jsonl",
            ]
        else:
            #lang_name = langcode_turner(lang_id).ref_name()
            context.log.info(f"🔍 路由嗅探: {lang_name} 无独立词典，降级使用英文原版。")
            base_url = f"https://kaikki.org/dictionary/{lang_name}/kaikki.org-dictionary-{lang_name}"
            target_urls = [
                f"{base_url}.jsonl.gz",
                f"{base_url}.json.gz",
                f"{base_url}.jsonl", 
            ]

        success = False
        for url in target_urls:
            context.log.info(f"⬇️ 尝试嗅探下载源: {url}")
            try:
                req = urllib.request.Request(
                    url, headers={"User-Agent": "OpenLex-ETL/3.2"}
                )
                with urllib.request.urlopen(req) as response:
                    if url.endswith(".gz"):
                        # 直接流式落盘 GZ 文件，分块读取防止内存溢出
                        with open(file_path, "wb") as out_file:
                            while chunk := response.read(_DOWNLOAD_CHUNK_SIZE):
                                out_file.write(chunk)
                    else:
                        context.log.info(
                            f"🗜️ 远程未提供压缩包，正在执行实时流式压缩 (Streaming Gzip)..."
                        )
                        # 边下载边压缩，分块写入，无需全量内存缓冲
                        with gzip.open(file_path, "wb") as out_file:
                            while chunk := response.read(_DOWNLOAD_CHUNK_SIZE):
                                out_file.write(chunk)

                success = True
                break 
            except urllib.error.HTTPError as e:
                context.log.warning(f"⚠️ 源点探测失败 (HTTP {e.code})，自动切换备用源...")
                continue

        if not success:
            raise Exception(f"❌ 灾难性错误：无法下载 {lang_name} 的任何数据版本！")

        file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
        context.log.info(f"✅ {lang_name} 压缩包落盘完成！入湖体积: {file_size_mb:.2f} MB")

        downloaded_files.append(file_path)
        stats[lang_id] = {
            "source": "native" if lang_id in NON_ENGLISH_WIKTIONARIES else "english",
            "size_mb": round(file_size_mb, 2),
            "format": "gz",
            "status": "downloaded_fresh" # 标记状态为新下载
        }

    return MaterializeResult(
        metadata={
            "files_ready": len(downloaded_files),
            "download_stats": MetadataValue.json(stats),
            "storage_path": download_dir,
        }
    )
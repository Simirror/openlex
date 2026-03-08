"""
OpenLex v3.2 - Kaikki 智能下载器 (GZ 压缩提速 & i18n 路由)
架构师防线：根据语言环境自动切换母语维基字典，并强制使用 GZ 压缩流下载，节约 80% 湖泊存储空间。
"""

import os
import gzip
import urllib.request
import urllib.error
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages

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
    description="智能下载 Kaikki 压缩版 JSONL (支持 GZ 提速与原生维基探测)",
)
def kaikki_raw_files(context: AssetExecutionContext) -> MaterializeResult:
    active_langs = load_active_sprint_languages()

    download_dir = "data-forge/data_lake/raw/kaikki"
    os.makedirs(download_dir, exist_ok=True)

    downloaded_files = []
    stats = {}

    for lang_conf in active_langs:
        lang_id = lang_conf["lang_id"]
        lang_name = LANGUAGE_NAMES.get(lang_id, lang_id.capitalize())

        if lang_id in NON_ENGLISH_WIKTIONARIES:
            wiki_code = NON_ENGLISH_WIKTIONARIES[lang_id]
            context.log.info(f"🌐 路由嗅探: {lang_name} 拥有原生词典 ({wiki_code})。")

            # 🚀 架构师修正：非英文版由于是 WIP (开发中) 状态，官方直接抛出了统一命名的 raw-dump
            target_urls = [
                f"https://kaikki.org/{wiki_code}/raw-wiktextract-data.jsonl.gz",
                f"https://kaikki.org/{wiki_code}/raw-wiktextract-data.jsonl",  # 降级容错
            ]
        else:
            context.log.info(f"🔍 路由嗅探: {lang_name} 无独立词典，降级使用英文原版。")
            base_url = f"https://kaikki.org/dictionary/{lang_name}/kaikki.org-dictionary-{lang_name}"

            # 英文版的标准多级目录寻址
            target_urls = [
                f"{base_url}.jsonl.gz",
                f"{base_url}.json.gz",
                f"{base_url}.jsonl",
            ]

        # 💡 架构师防线 3：多级容错探测。优先找 .jsonl.gz，找不到找 .json.gz，最后 fallback 到明文
        target_urls = [
            f"{base_url}.jsonl.gz",
            f"{base_url}.json.gz",
            f"{base_url}.jsonl",  # 如果官方只有明文，我们在下载时自己压缩！
        ]

        # 数据湖中统一规定存为 .jsonl.gz 格式
        file_path = os.path.join(download_dir, f"kaikki_{lang_id}.jsonl.gz")

        success = False
        for url in target_urls:
            context.log.info(f"⬇️ 尝试嗅探下载源: {url}")
            try:
                req = urllib.request.Request(
                    url, headers={"User-Agent": "OpenLex-ETL/3.2"}
                )
                with urllib.request.urlopen(req) as response:
                    # 如果远程文件已经是 .gz，直接写入二进制流
                    if url.endswith(".gz"):
                        with open(file_path, "wb") as out_file:
                            out_file.write(response.read())
                    else:
                        # ⚠️ 终极防线：如果远程没有 .gz，我们在内存里接住数据，压缩后再存入硬盘
                        context.log.info(
                            f"🗜️ 远程未提供压缩包，正在执行实时内存流压缩 (Streaming Gzip)..."
                        )
                        with gzip.open(file_path, "wb") as out_file:
                            out_file.write(response.read())

                success = True
                break  # 下载成功，跳出探测循环
            except urllib.error.HTTPError as e:
                context.log.warning(
                    f"⚠️ 源点探测失败 (HTTP {e.code})，自动切换备用源..."
                )
                continue

        if not success:
            raise Exception(f"❌ 灾难性错误：无法下载 {lang_name} 的任何数据版本！")

        file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
        context.log.info(
            f"✅ {lang_name} 压缩包落盘完成！入湖体积: {file_size_mb:.2f} MB"
        )

        downloaded_files.append(file_path)
        stats[lang_id] = {
            "source": "native" if lang_id in NON_ENGLISH_WIKTIONARIES else "english",
            "size_mb": round(file_size_mb, 2),
            "format": "gz",
        }

    return MaterializeResult(
        metadata={
            "files_downloaded": len(downloaded_files),
            "download_stats": MetadataValue.json(stats),
            "storage_path": download_dir,
        }
    )

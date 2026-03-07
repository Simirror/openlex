"""
OpenLex v3.2 - Kaikki Raw Data Extractor
架构师防线：
1. 绝对断点续传：检测到本地已存在同名 .jsonl 文件即跳过。
2. 进度可观测性：实时的百分比与 MB 级下载进度输出。
3. 动态语言推导：利用 langcode_turner 动态生成路由。
"""

import os
import requests
from pathlib import Path
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages
from langcode_turner import langcode_turner

# 统一定义 Data Lake 的物理落盘区
PROJECT_ROOT = Path(__file__).resolve().parents[4]
KAIKKI_RAW_DIR = PROJECT_ROOT / "data-forge" / "data_lake" / "raw" / "kaikki"

@asset(
    group_name="extractors",
    description="从 kaikki.org 增量/断点续传下载当前冲刺语言的离线 JSONL 词库"
)
def kaikki_raw_files(context: AssetExecutionContext) -> MaterializeResult:
    """
    负责将外部 Kaikki 数据安全地拉取到本地的“混沌数据湖”文件夹中。
    """
    KAIKKI_RAW_DIR.mkdir(parents=True, exist_ok=True)
    
    active_langs = load_active_sprint_languages()
    downloaded_paths = {} # ⚠️ 修复：只存纯字符串字典，不存 Metadata 对象
    
    for lang_conf in active_langs:
        lang_id = lang_conf["lang_id"]
        turner = langcode_turner(lang_id)
        kaikki_name = turner.ref_name.title() 
        
        url = f"https://kaikki.org/dictionary/{kaikki_name}/kaikki.org-dictionary-{kaikki_name}.jsonl"
        local_filename = f"kaikki_{lang_id}.jsonl"
        local_filepath = KAIKKI_RAW_DIR / local_filename
        
        context.log.info(f"🔍 正在检查 {lang_id.upper()} (映射名: {kaikki_name}) 的 Kaikki 资产...")
        
        if local_filepath.exists():
            file_size_mb = local_filepath.stat().st_size / (1024 * 1024)
            context.log.info(f"✅ 命中本地缓存: {local_filename} (大小: {file_size_mb:.2f} MB)，跳过下载。")
            downloaded_paths[lang_id] = str(local_filepath)
            continue
            
        context.log.info(f"⬇️ 开始从 {url} 下载...")
        try:
            with requests.get(url, stream=True, timeout=30) as response:
                response.raise_for_status() 
                
                # 🚀 架构师防线：进度追踪器
                total_size = int(response.headers.get('content-length', 0))
                downloaded_size = 0
                last_logged_percent = 0
                
                with open(local_filepath, 'wb') as f:
                    for chunk in response.iter_content(chunk_size=8192 * 1024): # 8MB 块
                        if chunk:
                            f.write(chunk)
                            downloaded_size += len(chunk)
                            
                            # 计算并输出进度
                            if total_size > 0:
                                percent = int((downloaded_size / total_size) * 100)
                                # 每 10% 打印一次，防止日志爆炸
                                if percent - last_logged_percent >= 10:
                                    context.log.info(f"⏳ [{lang_id.upper()}] 下载进度: {percent}% ({downloaded_size/(1024*1024):.1f} MB / {total_size/(1024*1024):.1f} MB)")
                                    last_logged_percent = percent
                            else:
                                # 对于没有 content-length 的服务器，退化为按 MB 播报
                                mb_down = downloaded_size / (1024 * 1024)
                                if mb_down - last_logged_percent >= 50: # 每 50MB 打印
                                    context.log.info(f"⏳ [{lang_id.upper()}] 已下载: {mb_down:.1f} MB...")
                                    last_logged_percent = mb_down
                                    
            file_size_mb = local_filepath.stat().st_size / (1024 * 1024)
            context.log.info(f"🎉 下载完成: {local_filename} (大小: {file_size_mb:.2f} MB)")
            downloaded_paths[lang_id] = str(local_filepath)
            
        except Exception as e:
            context.log.error(f"❌ 下载 {lang_id} 失败: {str(e)}")
            if local_filepath.exists():
                local_filepath.unlink() # 失败则销毁残骸
            raise e

    # ⚠️ 修复：最终用 MetadataValue.json 打包整个原生 Python 字典
    return MaterializeResult(
        metadata={
            "total_files": len(downloaded_paths),
            "file_paths": MetadataValue.json(downloaded_paths)
        }
    )
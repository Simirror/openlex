"""
Kaikki 文件下载器 - URL 路由与流式下载。无 Dagster 依赖，可独立单测。

公开 API:
    build_kaikki_urls(lang_id, lang_name) -> (urls, source_type)
    download_lang_file(lang_id, lang_name, file_path, log=None) -> dict
"""
import gzip
import urllib.request
import urllib.error
from pathlib import Path

_DOWNLOAD_CHUNK_SIZE = 8 * 1024 * 1024

# 拥有独立维基词典站点的语言 → 站点代码映射。
# langcode_turner 提供语言名称，但不提供维基词典站点标识，故此处独立维护。
_NATIVE_WIKI_CODES: dict[str, str] = {
    "zho": "zhwiktionary",
    "fra": "frwiktionary",
    "deu": "dewiktionary",
    "rus": "ruwiktionary",
    "spa": "eswiktionary",
    "pol": "plwiktionary",
    "jpn": "jawiktionary",
    "nld": "nlwiktionary",
    "kor": "kowiktionary",
    "por": "ptwiktionary",
    "ita": "itwiktionary",
    "tha": "thwiktionary",
    "kur": "kuwiktionary",
    "ell": "elwiktionary",
    "tur": "trwiktionary",
    "ind": "idwiktionary",
    "msa": "mswiktionary",
    "vie": "viwiktionary",
    "ces": "cswiktionary",
}


def build_kaikki_urls(lang_id: str, lang_name: str) -> tuple[list[str], str]:
    """
    构建指定语言的 Kaikki 下载 URL 候选列表（按优先级排序）。

    Returns:
        (urls, source_type): URL 候选列表 和 数据源类型 ('native' | 'english')
    """
    wiki_code = _NATIVE_WIKI_CODES.get(lang_id)
    if wiki_code:
        return [
            f"https://kaikki.org/{wiki_code}/raw-wiktextract-data.jsonl.gz",
            f"https://kaikki.org/{wiki_code}/raw-wiktextract-data.jsonl",
        ], "native"
    else:
        base = f"https://kaikki.org/dictionary/{lang_name}/kaikki.org-dictionary-{lang_name}"
        return [
            f"{base}.jsonl.gz",
            f"{base}.json.gz",
            f"{base}.jsonl",
        ], "english"


def download_lang_file(lang_id: str, lang_name: str, file_path: Path, log=None) -> dict:
    """
    下载单个语言的 Kaikki 数据文件到 file_path（已存在则幂等跳过）。
    非 .gz 明文文件会在下载时实时流式压缩为 .gz 落盘。

    Returns:
        stats dict: {source, size_mb, status}
    Raises:
        RuntimeError: 所有候选 URL 均不可访问时
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    if file_path.exists():
        size_mb = file_path.stat().st_size / (1024 * 1024)
        _log(f"⏭️ 断点续传触发: {lang_name} 已存在 ({size_mb:.2f} MB)，跳过下载。")
        return {"source": "cached", "size_mb": round(size_mb, 2), "status": "skipped_existing"}

    urls, source_type = build_kaikki_urls(lang_id, lang_name)
    _log(f"🌐 [{lang_name}] 路由到 {source_type} 数据源，嗅探 {len(urls)} 个候选 URL...")

    for url in urls:
        _log(f"⬇️ 尝试: {url}")
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "OpenLex-ETL/3.2"})
            with urllib.request.urlopen(req) as response:
                if url.endswith(".gz"):
                    with open(file_path, "wb") as out:
                        while chunk := response.read(_DOWNLOAD_CHUNK_SIZE):
                            out.write(chunk)
                else:
                    _log("🗜️ 远程无压缩包，执行实时流式压缩写入...")
                    with gzip.open(file_path, "wb") as out:
                        while chunk := response.read(_DOWNLOAD_CHUNK_SIZE):
                            out.write(chunk)

            size_mb = file_path.stat().st_size / (1024 * 1024)
            _log(f"✅ {lang_name} 落盘完成！体积: {size_mb:.2f} MB")
            return {"source": source_type, "size_mb": round(size_mb, 2), "status": "downloaded_fresh"}

        except urllib.error.HTTPError as e:
            _log(f"⚠️ 探测失败 (HTTP {e.code})，切换备用源...")

    raise RuntimeError(
        f"❌ 无法下载 {lang_name}({lang_id}) 的任何数据版本！所有候选 URL 均不可访问。"
    )

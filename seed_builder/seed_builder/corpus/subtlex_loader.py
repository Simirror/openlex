# seed_builder/seed_builder/corpus/subtlex_loader.py
"""
SUBTLEX-US 词频表加载器。

SUBTLEX-US 是基于美国英语字幕语料库（51 million words）构建的词频表，
是原则 C 的核心数据来源，适用于动词/形容词的候选池排序。

官方下载（免费学术用途）：
    http://crr.ugent.be/databases-and-apps/subtitle-frequency/subtlex-us

标准 SUBTLEX-US CSV 列：
    Word, FREQcount, CDcount, FREQlow, CDlow, SUBTLWF, Lg10WF, SUBTLCD, Lg10CD, Dom_Pos_SUBTLEX

我们只使用：
    Word  →  归一化为小写
    FREQcount  →  原始词频计数，用于计算 frequency_rank（rank 1 = 最高频）

文件不存在时返回空 dict，不阻断流水线。
"""
import csv
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Dict

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SubtlexEntry:
    word: str
    freq_count: int         # 原始出现次数
    frequency_rank: int     # 排名，1 = 最高频


def load_subtlex(
    path: Path,
    word_col:  str = "Word",
    freq_col:  str = "FREQcount",
    encoding:  str = "utf-8-sig",
    delimiter: str = "\t",              # SUBTLEX-US 原始格式为 Tab 分隔
) -> Dict[str, SubtlexEntry]:
    """
    读取 SUBTLEX-US，返回 {word_lower → SubtlexEntry} 字典。
    frequency_rank 在加载时按 freq_count 降序计算（频率最高 rank=1）。

    支持 Tab 分隔（SUBTLEX-US 原格式）和逗号分隔（自定义导出格式）。
    """
    if not path.exists():
        logger.warning("[SUBTLEX] 文件不存在，返回空词频表: %s", path)
        return {}

    raw: list[tuple[str, int]] = []   # (word_lower, freq_count)
    skipped = 0

    with open(path, newline="", encoding=encoding) as f:
        # 自动检测分隔符
        sample = f.read(2048)
        f.seek(0)
        if delimiter not in sample and "," in sample:
            delimiter = ","

        reader = csv.DictReader(f, delimiter=delimiter)
        if reader.fieldnames is None:
            logger.warning("[SUBTLEX] CSV 无列头，跳过: %s", path)
            return {}

        fields_lower = {col.lower().strip(): col for col in reader.fieldnames}
        actual_word = fields_lower.get(word_col.lower())
        actual_freq = fields_lower.get(freq_col.lower())

        if not actual_word or not actual_freq:
            logger.error(
                "[SUBTLEX] 找不到必要列 '%s' 或 '%s'，实际列头: %s",
                word_col, freq_col, list(fields_lower.keys()),
            )
            return {}

        for row in reader:
            word = (row.get(actual_word) or "").strip().lower()
            if not word:
                skipped += 1
                continue
            try:
                freq = int(float(row.get(actual_freq) or "0"))
            except (ValueError, TypeError):
                freq = 0
            raw.append((word, freq))

    # 按词频降序排列并计算 rank
    raw.sort(key=lambda x: -x[1])
    result: Dict[str, SubtlexEntry] = {}
    for rank, (word, freq) in enumerate(raw, start=1):
        if word not in result:           # 保留首次出现（最高频的词形）
            result[word] = SubtlexEntry(word=word, freq_count=freq, frequency_rank=rank)

    logger.info("[SUBTLEX] 加载完成: %d 词条，跳过 %d 行，来源: %s", len(result), skipped, path.name)
    return result


def rank_candidates(
    candidates: list[str],
    subtlex:    Dict[str, SubtlexEntry],
    quota:      int,
    oov_rank:   int = 999_999,           # 词频表外的词给予最差排名
) -> list[str]:
    """
    原则 C 核心函数：
    对候选词列表（通常是 Wikidata Lexeme 词形）做 Left Join，
    按 frequency_rank 升序取前 quota 个。

    Args:
        candidates:  词形字符串列表（小写）
        subtlex:     load_subtlex() 返回的词频字典
        quota:       最终需要的数量
        oov_rank:    表外词的降级排名（放到最末尾）

    Returns:
        排序并截断后的词形列表，长度 ≤ quota
    """
    scored = [
        (word, subtlex[word].frequency_rank if word in subtlex else oov_rank)
        for word in candidates
    ]
    scored.sort(key=lambda x: x[1])
    return [w for w, _ in scored[:quota]]

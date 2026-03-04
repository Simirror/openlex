# seed_builder/seed_builder/corpus/cefr_loader.py
"""
CEFR 词汇列表加载器。

支持常见的开放 CEFR 词表 CSV 格式，通过列名映射适配不同来源：
  - CEFR-J (English Vocabulary Profile 开放子集)
  - EVP 免费导出格式
  - 自定义格式（通过 word_col / level_col 参数指定）

期望 CSV 至少含有 "word" 列和 "cefr" 列（名称可配置）。
若 CSV 还含有 SUBTLEX 词频列，也可一并加载到 frequency_rank。

示例 CSV：
    word,cefr,frequency_rank
    apple,A1,42
    democracy,B2,1850

文件不存在时返回空 dict，不阻断流水线。
"""
import csv
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CefrEntry:
    word: str
    level: str                          # "A1" / "A2" / "B1" / "B2" / "C1" / "C2"
    frequency_rank: Optional[int] = None  # 来自 SUBTLEX 的词频排名，越小越高频


# CEFR 等级排序权重，用于当一个单词在多行出现时取最低等级（保守估计）
_LEVEL_ORDER = {"A1": 0, "A2": 1, "B1": 2, "B2": 3, "C1": 4, "C2": 5}


def load_cefr(
    path: Path,
    word_col:  str = "headword",    # CEFR-J 1.5 列名
    level_col: str = "CEFR",        # CEFR-J 1.5 列名
    rank_col:  str = "frequency_rank",
    encoding:  str = "utf-8-sig",   # utf-8-sig 兼容 Excel 导出的 BOM
) -> Dict[str, CefrEntry]:
    """
    读取 CEFR CSV，返回 {word_lower → CefrEntry} 字典。

    同一单词出现多次时，保留等级最低的那条（即最保守估计）。
    频率列可选；不存在时 frequency_rank=None。
    """
    if not path.exists():
        logger.warning("[CEFR] 文件不存在，返回空语料库: %s", path)
        return {}

    result: Dict[str, CefrEntry] = {}
    skipped = 0

    with open(path, newline="", encoding=encoding) as f:
        reader = csv.DictReader(f)

        if reader.fieldnames is None:
            logger.warning("[CEFR] CSV 无列头，跳过: %s", path)
            return {}

        # 列名不区分大小写
        fields_lower = {col.lower().strip(): col for col in reader.fieldnames}
        actual_word  = fields_lower.get(word_col.lower())
        actual_level = fields_lower.get(level_col.lower())
        actual_rank  = fields_lower.get(rank_col.lower())

        if not actual_word or not actual_level:
            logger.error(
                "[CEFR] 找不到必要列 '%s' 或 '%s'，实际列头: %s",
                word_col, level_col, list(fields_lower.keys()),
            )
            return {}

        for row in reader:
            word  = (row.get(actual_word) or "").strip().lower()
            level = (row.get(actual_level) or "").strip().upper()

            if not word or level not in _LEVEL_ORDER:
                skipped += 1
                continue

            rank: Optional[int] = None
            if actual_rank:
                raw_rank = (row.get(actual_rank) or "").strip()
                try:
                    rank = int(float(raw_rank))
                except (ValueError, TypeError):
                    pass

            existing = result.get(word)
            if existing is None or _LEVEL_ORDER[level] < _LEVEL_ORDER[existing.level]:
                result[word] = CefrEntry(word=word, level=level, frequency_rank=rank)

    logger.info("[CEFR] 加载完成: %d 词条，跳过 %d 行 (来源: %s)", len(result), skipped, path.name)
    return result


def filter_by_levels(
    corpus: Dict[str, CefrEntry],
    levels: list[str],
) -> Dict[str, CefrEntry]:
    """筛选指定 CEFR 等级的词汇子集，用于矩阵合成阶段的候选池构建。"""
    keep = set(levels)
    return {w: e for w, e in corpus.items() if e.level in keep}

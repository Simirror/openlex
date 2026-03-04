# seed_builder/seed_builder/corpus/__init__.py
"""
语料库资源加载包。
提供 CEFR 词级、SUBTLEX 词频、WordNet 3.1 Supersense 三个独立加载器。
所有加载器均在文件缺失时返回空结果而非抛出异常，不影响现有流水线。
"""
from .cefr_loader import load_cefr, CefrEntry
from .subtlex_loader import load_subtlex, SubtlexEntry
from .wordnet_loader import load_wordnet_supersenses, WordnetEntry

__all__ = [
    "load_cefr", "CefrEntry",
    "load_subtlex", "SubtlexEntry",
    "load_wordnet_supersenses", "WordnetEntry",
]

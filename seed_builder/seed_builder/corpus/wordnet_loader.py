# seed_builder/seed_builder/corpus/wordnet_loader.py
"""
WordNet 3.1 Supersense / Lexname 加载器。

WordNet 3.1 的 45 个 Lexname（语义域）是本次升级的核心分类轴。
本模块通过 nltk.corpus.wordnet 访问，返回每个词在 WordNet 中的
所有 Lexname 标签（一个词可以属于多个 Synset，因此可能有多个 Lexname）。

WordNet 3.1 的 45 个 Lexname：
  名词域 (noun.*)：noun.act, noun.animal, noun.artifact, noun.attribute,
                    noun.body, noun.cognition, noun.communication, noun.event,
                    noun.feeling, noun.food, noun.group, noun.location,
                    noun.motive, noun.object, noun.person, noun.phenomenon,
                    noun.plant, noun.possession, noun.process, noun.quantity,
                    noun.relation, noun.shape, noun.state, noun.substance,
                    noun.time, noun.tops
  动词域 (verb.*)：verb.body, verb.change, verb.cognition, verb.communication,
                    verb.competition, verb.consumption, verb.contact, verb.creation,
                    verb.emotion, verb.motion, verb.perception, verb.possession,
                    verb.social, verb.stative, verb.weather
  形容词域 (adj.*)：adj.all, adj.pert, adj.ppl
  副词域 (adv.*)：adv.all

依赖：pip install nltk  +  nltk.download('wordnet')
若 nltk 或语料库未安装，加载器返回空结果，不阻断流水线。
"""
import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set

logger = logging.getLogger(__name__)


@dataclass
class WordnetEntry:
    word: str
    pos_tags: List[str]             # WordNet POS: 'n'/'v'/'a'/'r'
    lexnames: List[str]             # Lexname 列表，如 ['noun.food', 'noun.artifact']
    synset_count: int = 0           # Synset 数量（越多说明词义越丰富）


def _try_import_wordnet():
    """惰性导入 nltk，未安装时返回 None。"""
    try:
        from nltk.corpus import wordnet as wn  # type: ignore[import-untyped]
        # 尝试访问一次，触发 LookupError（语料库未下载）
        _ = wn.synsets("test")
        return wn
    except LookupError:
        logger.warning("[WordNet] nltk 语料库未下载，运行 nltk.download('wordnet') 后重试。返回空结果。")
        return None
    except ImportError:
        logger.warning("[WordNet] nltk 未安装，运行 pip install nltk 后重试。返回空结果。")
        return None


def load_wordnet_supersenses(
    words: Optional[List[str]] = None,
) -> Dict[str, WordnetEntry]:
    """
    为给定词表查询 WordNet Lexname。
    words=None 时返回空字典（调用方可先用 CEFR 词表构造候选池再传入）。

    Returns:
        {word_lower → WordnetEntry}
    """
    wn = _try_import_wordnet()
    if wn is None or not words:
        return {}

    result: Dict[str, WordnetEntry] = {}
    for word in words:
        word_lower = word.strip().lower()
        synsets = wn.synsets(word_lower)
        if not synsets:
            continue

        pos_tags  = list({s.pos() for s in synsets})
        lexnames  = list(dict.fromkeys(s.lexname() for s in synsets))   # 保序去重
        result[word_lower] = WordnetEntry(
            word=word_lower,
            pos_tags=pos_tags,
            lexnames=lexnames,
            synset_count=len(synsets),
        )

    logger.info("[WordNet] 查询完成: 输入 %d 词 → 命中 %d 词", len(words), len(result))
    return result


def build_lexname_index(
    wn_corpus: Dict[str, WordnetEntry],
) -> Dict[str, List[str]]:
    """
    反转索引：{lexname → [words]}，用于矩阵合成阶段计算各 Lexname 的候选词数量。

    示例：
        {'noun.food': ['apple', 'bread', 'coffee', ...],
         'noun.animal': ['dog', 'cat', ...], ...}
    """
    index: Dict[str, List[str]] = {}
    for word, entry in wn_corpus.items():
        for ln in entry.lexnames:
            index.setdefault(ln, []).append(word)
    return index


def compute_quota_from_distribution(
    lexname_index: Dict[str, List[str]],
    total_quota: int,
    min_per_bucket: int = 5,
) -> Dict[str, int]:
    """
    根据 Lexname 在候选池中的词汇分布，按比例计算各 Bucket 的推荐配额。
    至少保留 min_per_bucket 个防止配额为 0。

    Returns:
        {lexname → quota_count}
    """
    total_words = sum(len(v) for v in lexname_index.values())
    if total_words == 0:
        return {}

    raw: Dict[str, float] = {
        ln: len(words) / total_words * total_quota
        for ln, words in lexname_index.items()
    }

    # 向下取整后，把余量分配给分数最大的 Lexname
    quotas = {ln: max(min_per_bucket, int(q)) for ln, q in raw.items()}
    allocated = sum(quotas.values())
    remainder = total_quota - allocated

    if remainder > 0:
        # 按小数部分降序补分
        fractions = sorted(raw.items(), key=lambda x: -(x[1] % 1))
        for ln, _ in fractions[:remainder]:
            quotas[ln] += 1

    return dict(sorted(quotas.items(), key=lambda x: -x[1]))

# seed_builder/seed_builder/scorer.py
"""
三原则评分模块：对 Wikidata 候选池执行差异化排序策略。

原则 A — 跨语言普适度 (wikibase:sitelinks)
    适用：领域 1 专有名词（国家/城市/大洲/语言/国籍）
    机制：已内置于 sparql_discoverer.py 的默认 ORDER BY DESC(?sl)
    本模块无需额外实现，使用默认行为即可。

原则 B — 本体信息丰富度 (wikibase:statements)
    适用：领域 2 具象实体名词（食物/动物/建筑/身体部位等）
    机制：用 wikibase:statements 替换 sitelinks 排序，statements 越多
          说明该概念在知识图谱中越"成熟"，是真正的通用概念而非生僻长尾词。

原则 C — 真实世界语料词频 (SUBTLEX-US frequency_rank)
    适用：领域 4 动词、领域 5 描述词（来自 lexeme_sparql 策略）
    机制：Wikidata Lexeme 带出英文词形 → Left Join SUBTLEX → 按 rank 升序截断。
          动词/形容词在百科上的 sitelinks/statements 极低，必须用字幕词频排序。

用法：
    from seed_builder.scorer import apply_principle_c

    # 在 matrix_runner 中，对 lexeme_sparql bucket 的词形列表调用：
    filtered_lemmas = apply_principle_c(lemma_list, subtlex_data, quota=250)
"""
import logging
from typing import Dict, List, Optional, Tuple

from .corpus.subtlex_loader import SubtlexEntry, rank_candidates
from .corpus.cefr_loader import CefrEntry

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 原则 B 的 SPARQL 排序片段（注入 sparql_discoverer 的 query 模板）
# ---------------------------------------------------------------------------

PRINCIPLE_B_ORDER_CLAUSE = "ORDER BY DESC(?stmts)"
PRINCIPLE_B_OPTIONAL     = "OPTIONAL { ?concept wikibase:statements ?stmts . }"

# 替换 sparql_discoverer._run_sparql 模板中的 sitelinks 占位符时使用
# （见 sparql_discoverer.py 的 PRINCIPLE_B 分支）


# ---------------------------------------------------------------------------
# 原则 C 实现
# ---------------------------------------------------------------------------

def apply_principle_c(
    lemma_pairs: List[Tuple[str, str]],     # [(L-ID, lemma), ...]
    subtlex:     Dict[str, SubtlexEntry],
    quota:       int,
    oov_rank:    int = 999_999,
) -> List[Tuple[str, str]]:
    """
    原则 C：对 Wikidata Lexeme 词形列表，用 SUBTLEX 词频进行降维排序。

    Args:
        lemma_pairs:  来自 discover_lexemes_for_bucket 的 (L-ID, lemma) 列表
        subtlex:      load_subtlex() 返回的词频字典
        quota:        最终需要的词条数量
        oov_rank:     OOV 词的惩罚排名

    Returns:
        按 frequency_rank 升序排列（高频在前）并截断后的 (L-ID, lemma) 列表
    """
    if not subtlex:
        logger.warning(
            "[Scorer-C] SUBTLEX 词频表为空，跳过原则 C 过滤，直接截断前 %d 条", quota
        )
        return lemma_pairs[:quota]

    before = len(lemma_pairs)

    # Left Join：lemma 归一化为小写后查频率
    scored: List[Tuple[int, str, str]] = []
    for lex_id, lemma in lemma_pairs:
        lemma_lower = lemma.lower()
        rank = subtlex[lemma_lower].frequency_rank if lemma_lower in subtlex else oov_rank
        scored.append((rank, lex_id, lemma))

    scored.sort(key=lambda x: x[0])
    result = [(lex_id, lemma) for _, lex_id, lemma in scored[:quota]]

    oov_count   = sum(1 for r, _, _ in scored if r >= oov_rank)
    in_subtlex  = before - oov_count
    logger.info(
        "[Scorer-C] 输入 %d 词 → SUBTLEX 命中 %d，OOV %d → 截断至 %d",
        before, in_subtlex, oov_count, len(result),
    )
    return result


# ---------------------------------------------------------------------------
# CEFR 过滤辅助（用于矩阵合成阶段的候选池构建）
# ---------------------------------------------------------------------------

def filter_candidates_by_cefr(
    words:    List[str],
    cefr:     Dict[str, CefrEntry],
    levels:   Optional[List[str]] = None,
) -> List[str]:
    """
    从词列表中筛选出具有 CEFR 标注的词，可选指定等级范围。

    Args:
        words:   待筛选词列表（小写）
        cefr:    load_cefr() 返回的 CEFR 字典
        levels:  保留的等级列表，如 ["A1","A2","B1","B2"]；None 表示不按等级过滤

    Returns:
        在 CEFR 词表中出现的词列表（保序）
    """
    keep_levels = set(levels) if levels else None
    result = []
    for w in words:
        entry = cefr.get(w.lower())
        if entry is None:
            continue
        if keep_levels and entry.level not in keep_levels:
            continue
        result.append(w)
    return result


def joint_cefr_wordnet(
    words:       List[str],
    cefr:        Dict[str, CefrEntry],
    wordnet:     Dict[str, "WordnetEntry"],          # type: ignore[name-defined]
    cefr_levels: Optional[List[str]] = None,
) -> List[str]:
    """
    矩阵合成碰撞逻辑：执行 CEFR ∩ WordNet Inner Join。

    只有同时在 CEFR 词表（可选指定等级）和 WordNet 中出现的词才进入候选池。
    这是 Asset 3 (Cultivated_Seeds) 的核心过滤函数。

    Args:
        words:       基础词列表（来自 CEFR 词表的所有词，已小写）
        cefr:        CEFR 词典
        wordnet:     WordNet 词典（来自 load_wordnet_supersenses）
        cefr_levels: 过滤等级，如 ["A1","A2","B1","B2"]

    Returns:
        通过双重过滤的词列表
    """
    cefr_passed = filter_candidates_by_cefr(words, cefr, cefr_levels)
    result = [w for w in cefr_passed if w.lower() in wordnet]
    logger.info(
        "[Scorer] Inner Join: 输入 %d → CEFR 过滤 %d → WordNet 命中 %d",
        len(words), len(cefr_passed), len(result),
    )
    return result

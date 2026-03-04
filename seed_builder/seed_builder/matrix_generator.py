# seed_builder/seed_builder/matrix_generator.py
"""
配额矩阵生成器：从 CEFR-J 词汇分布自动计算各 bucket 的配额，输出完整的 quota_matrix YAML。

算法说明
---------
1. 加载 CEFR-J 词表，按词性和等级统计词汇数量。
2. 固定域（专有名词 / 功能词）预置固定词汇预算，不受 CEFR 分布影响。
3. 内容词域（具象名词 / 抽象名词 / 动词 / 描述词）按 CEFR 词性比例分配剩余预算。
4. 域内各 bucket 按预设"权重"均分本域配额。
5. 输出 YAML，total_target 由各域实际之和自动填充。

被设计为"配方 + 比例"双层架构：
  配方（BUCKET_SKELETON）= 每个 Bucket 的 SPARQL / 策略 / 排序原则（固定知识）
  比例（CEFR 分布）     = 各 Bucket 的配额数字（动态计算）
"""
import csv
import logging
import textwrap
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

import yaml

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# CEFR-J POS → UD POS 映射
# ---------------------------------------------------------------------------
_CEFR_TO_UD: Dict[str, str] = {
    "noun":        "NOUN",
    "verb":        "VERB",
    "adjective":   "ADJ",
    "adverb":      "ADV",
    "determiner":  "DET",
    "preposition": "ADP",
    "pronoun":     "PRON",
    "conjunction": "CCONJ",
    "number":      "NUM",
    "interjection":"INTJ",
    "auxiliary":   "AUX",
    "particle":    "PART",
}

# 参与配额分配的"内容词"词性
_CONTENT_POS = {"NOUN", "VERB", "ADJ", "ADV"}


# ---------------------------------------------------------------------------
# 桶骨架：每个 bucket 的静态配方数据
# ---------------------------------------------------------------------------
@dataclass
class BucketSkeleton:
    name:           str
    pos:            str
    strategy:       str
    sparql_base:    Optional[str]  = None
    rank_principle: str            = "A"
    fallback_file:  Optional[str]  = None
    subtlex_file:   Optional[str]  = None
    cefr_file:      Optional[str]  = None
    strict_quota:   bool           = False
    require_emoji:  bool           = False
    # 配额控制
    fixed_quota:    Optional[int]  = None   # 非 None → 固定配额，不受 CEFR 影响
    weight:         float          = 1.0    # 在域内分配时的相对权重
    cefr_pos_group: str            = "NOUN" # 本 bucket 所属的 CEFR 词性组（用于比例计算）


_SUBTLEX = "${WORKSPACE_ROOT}/seed_builder/data/subtlex_us.csv"
_CEFRJ   = "${WORKSPACE_ROOT}/seed_builder/data/cefrj-vocabulary-profile-1.5.csv"
_SEEDS   = "${WORKSPACE_ROOT}/seed_builder/manual_seeds"


# 完整骨架定义（顺序 = YAML 中领域和 bucket 的顺序）
DOMAIN_SKELETONS: Dict[str, List[BucketSkeleton]] = {

    "proper_nouns": [
        BucketSkeleton(
            name="Core Countries", pos="PROPN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 wd:Q6256',
            fixed_quota=50, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Major Cities", pos="PROPN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 wd:Q515',
            fixed_quota=30, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Continents & Oceans", pos="PROPN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type. VALUES ?type { wd:Q5101 wd:Q8162 }',
            fixed_quota=12, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Core Languages", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 wd:Q34770',
            fixed_quota=25, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Nationalities", pos="ADJ", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 wd:Q231002',
            fixed_quota=25, cefr_pos_group="ADJ",
        ),
    ],

    "concrete_entities": [
        BucketSkeleton(
            name="People, Family & Occupations", pos="NOUN", strategy="sparql_shallow",
            rank_principle="B",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q28640 wd:Q12737077 wd:Q4164871 wd:Q842318 }',
            weight=15, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Food & Drinks", pos="NOUN", strategy="sparql_shallow",
            rank_principle="B",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q746549 wd:Q40050 wd:Q11032 }',
            weight=17, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="House & Furniture", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q14745 wd:Q811979 wd:Q220 }',
            weight=13, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Places & Buildings", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q41176 wd:Q4022 wd:Q12280 }',
            weight=8, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Animals", pos="NOUN", strategy="sparql_shallow",
            rank_principle="B",
            sparql_base='?concept wdt:P31 wd:Q16521 . ?concept wdt:P105 wd:Q7432 . ?concept wdt:P1843 ?name . FILTER(lang(?name) = "en")',
            weight=13, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Plants & Trees", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q756 wd:Q8450 wd:Q11004 }',
            weight=3, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Nature & Weather", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q11741 wd:Q2472587 wd:Q55193 }',
            weight=10, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Tech, Education & Office", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q7397 wd:Q3918 wd:Q15621286 }',
            weight=8, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Time & Calendar", pos="NOUN", strategy="hybrid_curation",
            fallback_file=f"{_SEEDS}/time_anchors.json",
            weight=7, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Body Parts & Health", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q4936952 wd:Q12140 wd:Q12147 }',
            weight=7, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Clothing & Accessories", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q11460 wd:Q2111585 }',
            weight=6, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Transport & Travel", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q1361065 wd:Q11436 wd:Q42889 }',
            weight=4, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Sports & Arts", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q349 wd:Q11862829 wd:Q2743 }',
            weight=13, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Musical Instruments & Genres", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q34379 wd:Q188451 }',
            weight=4, cefr_pos_group="NOUN",
        ),
    ],

    "abstract_nouns": [
        BucketSkeleton(
            name="Emotions, Ideas & Society", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P2888 ?wn . FILTER(CONTAINS(STR(?wn), "/wn31/") && STRENDS(STR(?wn), "-n")) . MINUS { ?concept wdt:P487 ?e }',
            weight=46, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Math, Relations & Quantities", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q11563 wd:Q47574 }',
            weight=29, cefr_pos_group="NOUN",
        ),
        BucketSkeleton(
            name="Economy & Work", pos="NOUN", strategy="sparql_shallow",
            sparql_base='?concept wdt:P31 ?type . VALUES ?type { wd:Q8134 wd:Q4830453 }',
            weight=25, cefr_pos_group="NOUN",
        ),
    ],

    "verbs": [
        BucketSkeleton(
            name="L0 Core Verbs", pos="VERB", strategy="hybrid_curation",
            fallback_file=f"{_SEEDS}/l0_verbs.json",
            fixed_quota=10, strict_quota=True, cefr_pos_group="VERB",
        ),
        BucketSkeleton(
            name="L1 Extended Verbs", pos="VERB", strategy="lexeme_sparql",
            rank_principle="C",
            sparql_base="Q24905",
            subtlex_file=_SUBTLEX, cefr_file=_CEFRJ,
            weight=1, cefr_pos_group="VERB",   # 吸收 VERB 域除 L0 之外的全部预算
        ),
    ],

    "descriptions": [
        BucketSkeleton(
            name="Core Adjectives", pos="ADJ", strategy="lexeme_sparql",
            rank_principle="C",
            sparql_base="Q34698",
            subtlex_file=_SUBTLEX, cefr_file=_CEFRJ,
            weight=5, cefr_pos_group="ADJ",
        ),
        BucketSkeleton(
            name="Colors & Shapes", pos="ADJ", strategy="hybrid_curation",
            sparql_base='?concept wdt:P31 wd:Q1075',
            fallback_file=f"{_SEEDS}/colors_shapes.json",
            fixed_quota=50, strict_quota=True, cefr_pos_group="ADJ",
        ),
        BucketSkeleton(
            name="Core Adverbs", pos="ADV", strategy="hybrid_curation",
            fallback_file=f"{_SEEDS}/core_adverbs.json",
            weight=2, cefr_pos_group="ADV",
        ),
    ],

    "function_words": [
        BucketSkeleton(
            name="Prepositions", pos="ADP", strategy="manual_curation",
            fallback_file=f"{_SEEDS}/prepositions.json",
            fixed_quota=6, strict_quota=True, cefr_pos_group="ADP",
        ),
        BucketSkeleton(
            name="Conjunctions & Articles", pos="CCONJ", strategy="manual_curation",
            fallback_file=f"{_SEEDS}/conjunctions_articles.json",
            fixed_quota=6, strict_quota=True, cefr_pos_group="CCONJ",
        ),
        BucketSkeleton(
            name="Pronouns", pos="PRON", strategy="manual_curation",
            fallback_file=f"{_SEEDS}/pronouns.json",
            fixed_quota=10, strict_quota=True, cefr_pos_group="PRON",
        ),
        BucketSkeleton(
            name="Number System", pos="NUM", strategy="script_generated",
            fixed_quota=43, strict_quota=True, cefr_pos_group="NUM",
        ),
    ],
}


# ---------------------------------------------------------------------------
# 主生成算法
# ---------------------------------------------------------------------------
def _load_cefr_counts(
    cefr_path: Path,
    levels: List[str],
    word_col:  str = "headword",
    level_col: str = "CEFR",
    pos_col:   str = "pos",
) -> Dict[str, int]:
    """读取 CEFR-J，返回 {UD_POS → 词条数} 的计数。"""
    counts: Dict[str, int] = defaultdict(int)
    keep = set(lvl.upper() for lvl in levels)

    if not cefr_path.exists():
        logger.warning("[Generator] CEFR 文件不存在: %s，将使用均等分配", cefr_path)
        return {}

    with open(cefr_path, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        fields_lower = {c.lower().strip(): c for c in (reader.fieldnames or [])}

        actual_level = fields_lower.get(level_col.lower())
        actual_pos   = fields_lower.get(pos_col.lower())

        if not actual_level or not actual_pos:
            logger.warning("[Generator] CEFR CSV 缺少必要列 '%s'/'%s'", level_col, pos_col)
            return {}

        for row in reader:
            lvl = (row.get(actual_level) or "").strip().upper()
            pos = (row.get(actual_pos) or "").strip().lower()
            if lvl not in keep:
                continue
            ud = _CEFR_TO_UD.get(pos)
            if ud:
                counts[ud] += 1

    logger.info("[Generator] CEFR 词性计数 (等级 %s): %s", levels, dict(counts))
    return dict(counts)


def _proportional_split(
    total_budget: int,
    weights: List[float],
    min_val: int = 5,
) -> List[int]:
    """按权重比例将 total_budget 分配到 N 个 slot，保证每个 >= min_val。"""
    if not weights or total_budget <= 0:
        return [min_val] * len(weights)

    total_w = sum(weights)
    raw = [total_budget * w / total_w for w in weights]
    floored = [max(min_val, int(v)) for v in raw]

    # 补余量给小数最大的 slot
    diff = total_budget - sum(floored)
    if diff > 0:
        remainders = sorted(
            range(len(raw)), key=lambda i: -(raw[i] % 1)
        )
        for i in remainders[:diff]:
            floored[i] += 1

    return floored


def generate_matrix(
    cefr_path:    Path,
    total_target: int  = 3000,
    levels:       Optional[List[str]] = None,
    version:      str  = "auto",
) -> Dict:
    """
    核心生成函数：返回可直接序列化为 YAML 的 dict。

    Args:
        cefr_path:    CEFR-J CSV 文件路径
        total_target: 期望的总词条数（默认 3000）
        levels:       纳入计算的 CEFR 等级列表（默认 ["A1","A2","B1","B2"]）
        version:      矩阵版本字符串
    """
    if levels is None:
        levels = ["A1", "A2", "B1", "B2"]

    # ── 步骤 1：CEFR 词性计数 ──────────────────────────────────────────────
    cefr_counts = _load_cefr_counts(cefr_path, levels)

    # 若无数据（文件缺失），使用预设比例模拟典型分布
    if not cefr_counts:
        cefr_counts = {"NOUN": 1200, "VERB": 600, "ADJ": 400, "ADV": 200}

    noun_count = cefr_counts.get("NOUN", 1)
    verb_count = cefr_counts.get("VERB", 1)
    adj_count  = cefr_counts.get("ADJ",  1)
    adv_count  = cefr_counts.get("ADV",  1)
    content_total = noun_count + verb_count + adj_count + adv_count

    # ── 步骤 2：固定域预算 ─────────────────────────────────────────────────
    fixed_proper   = sum(
        s.fixed_quota for s in DOMAIN_SKELETONS["proper_nouns"]
        if s.fixed_quota is not None
    )
    fixed_function = sum(
        s.fixed_quota for s in DOMAIN_SKELETONS["function_words"]
        if s.fixed_quota is not None
    )
    fixed_colors   = sum(
        s.fixed_quota for s in DOMAIN_SKELETONS["descriptions"]
        if s.fixed_quota is not None
    )
    fixed_l0_verbs = sum(
        s.fixed_quota for s in DOMAIN_SKELETONS["verbs"]
        if s.fixed_quota is not None
    )

    total_fixed = fixed_proper + fixed_function + fixed_colors + fixed_l0_verbs
    content_budget = max(0, total_target - total_fixed)

    # ── 步骤 3：内容词域分配 ───────────────────────────────────────────────
    # 名词域（具象 60% + 抽象 40%）
    noun_share  = noun_count / content_total
    verb_share  = verb_count / content_total
    adj_share   = adj_count  / content_total
    adv_share   = adv_count  / content_total

    noun_budget = round(content_budget * noun_share)
    verb_budget = round(content_budget * verb_share) - fixed_l0_verbs
    adj_budget  = round(content_budget * adj_share)  - fixed_colors
    adv_budget  = round(content_budget * adv_share)

    concrete_budget = max(0, round(noun_budget * 0.6))
    abstract_budget = max(0, noun_budget - concrete_budget)

    logger.info(
        "[Generator] 预算分配: 固定=%d, 具象名词=%d, 抽象名词=%d, 动词=%d, 形容词=%d, 副词=%d",
        total_fixed, concrete_budget, abstract_budget, verb_budget, adj_budget, adv_budget,
    )

    # ── 步骤 4：域内 bucket 配额分配 ──────────────────────────────────────
    domain_budgets = {
        "proper_nouns":    None,    # 全固定，不参与比例计算
        "concrete_entities": concrete_budget,
        "abstract_nouns":  abstract_budget,
        "verbs":           verb_budget,
        "descriptions":    adj_budget + adv_budget,
        "function_words":  None,    # 全固定
    }

    # 辅助：对一个域骨架按权重计算 quota
    def _assign_quotas(skeletons: List[BucketSkeleton], budget: Optional[int]) -> List[int]:
        if budget is None:
            return [s.fixed_quota or 0 for s in skeletons]

        variable_idx     = [i for i, s in enumerate(skeletons) if s.fixed_quota is None]
        variable_weights = [skeletons[i].weight for i in variable_idx]
        variable_total   = budget - sum(s.fixed_quota for s in skeletons if s.fixed_quota is not None)
        variable_quotas  = _proportional_split(max(0, variable_total), variable_weights)

        result: List[int] = []
        vi = 0
        for s in skeletons:
            if s.fixed_quota is not None:
                result.append(s.fixed_quota)
            else:
                result.append(variable_quotas[vi])
                vi += 1
        return result

    # ── 步骤 5：组装输出 dict ──────────────────────────────────────────────
    domains_out: Dict = {}
    actual_total = 0

    for domain_key, skeletons in DOMAIN_SKELETONS.items():
        budget = domain_budgets.get(domain_key)
        quotas = _assign_quotas(skeletons, budget)

        buckets_out = []
        for s, q in zip(skeletons, quotas):
            b: Dict = {
                "name":     s.name,
                "quota":    max(1, q),
                "pos":      s.pos,
                "strategy": s.strategy,
            }
            if s.rank_principle != "A":
                b["rank_principle"] = s.rank_principle
            if s.sparql_base:
                b["sparql_base"] = s.sparql_base
            if s.fallback_file:
                b["fallback_file"] = s.fallback_file

            # 对所有 sparql_shallow / hybrid_curation 策略自动注入 subtlex_file
            # 使 SUBTLEX 标签重排对所有名词桶生效（非词汇语料库文件则沿用 skeleton 配置）
            effective_subtlex = s.subtlex_file or (
                _SUBTLEX
                if s.strategy in ("sparql_shallow", "hybrid_curation") and s.sparql_base
                else None
            )
            if effective_subtlex:
                b["subtlex_file"] = effective_subtlex
            if s.cefr_file:
                b["cefr_file"] = s.cefr_file
            if s.strict_quota:
                b["strict_quota"] = True
            if s.require_emoji:
                b["require_emoji"] = True

            buckets_out.append(b)
            actual_total += max(1, q)

        domains_out[domain_key] = {"buckets": buckets_out}

    return {
        "version":      version,
        "total_target": actual_total,
        "_generated_from": {
            "cefr_file": str(cefr_path),
            "cefr_levels": levels,
            "requested_total": total_target,
        },
        "_cefr_distribution": {
            pos: cnt for pos, cnt in cefr_counts.items() if pos in _CONTENT_POS
        },
        "domains": domains_out,
    }


def write_matrix_yaml(matrix_dict: Dict, output_path: Path) -> None:
    """将 generate_matrix() 返回的 dict 序列化并写入 YAML 文件。"""
    header = textwrap.dedent("""\
        # OpenLex Quota Matrix — 由 generate-matrix 命令自动生成，请勿手工修改
        # 原则说明 (rank_principle)
        #   A = wikibase:sitelinks 降序  （专有名词，默认）
        #   B = wikibase:statements 降序 （具象实体名词）
        #   C = SUBTLEX-US 词频排序       （动词/形容词）
        #
    """)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    body = yaml.dump(
        matrix_dict,
        allow_unicode=True,
        default_flow_style=False,
        sort_keys=False,
        indent=2,
        width=120,
    )

    output_path.write_text(header + body, encoding="utf-8")
    logger.info("[Generator] 矩阵已写入: %s", output_path)

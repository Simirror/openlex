"""
corrector.py
对 MISMATCH / INVALID 条目，通过 Wikidata wbsearchentities API 搜索正确 QID，
自动更正并标记置信度。

置信度等级：
  HIGH    - 搜索首结果与 CSV 英文标签精确/高度匹配，自动采用
  MEDIUM  - 关键词交集 ≥ 2 且排名前 3，自动采用
  LOW     - 弱匹配，填入候选 QID 但标记为需人工确认
  FAILED  - 搜索无结果，保持原 QID 并标记 NEEDS_MANUAL
"""

import re
import time
import httpx
from tqdm import tqdm

SEARCH_URL = "https://www.wikidata.org/w/api.php"
SEARCH_HEADERS = {
    "User-Agent": "SiimConceptCorrector/1.0 (openlex-project; contact@openlex.dev)"
}
RETRY = 3
RETRY_DELAY = 2.0
REQUEST_INTERVAL = 0.25  # 礼貌性限速（秒）

_STOPWORDS = {
    "a", "an", "the", "of", "in", "on", "to", "for", "by", "or", "and",
    "is", "as", "at", "be", "it", "its",
}


# ─────────────────────────────────────────────────────────────────────────────
# 文本处理工具
# ─────────────────────────────────────────────────────────────────────────────

def _strip_parens(text: str) -> str:
    """去掉括号内容。"""
    return re.sub(r"\(.*?\)", "", text).strip()


def _normalize(text: str) -> str:
    """归一化：去括号、标点转空格、转小写。"""
    text = _strip_parens(text)
    text = re.sub(r"[/,;|·•\-–—]", " ", text)
    return text.lower().strip()


def _keywords(text: str) -> set[str]:
    """提取有意义的关键词 (长度≥3, 非停用词)。"""
    words = _normalize(text).split()
    return {w for w in words if len(w) >= 3 and w not in _STOPWORDS}


def _core_search_term(en_concept: str) -> str:
    """从英文概念中提取搜索词（括号前的主词，取第一个斜杠分隔项）。"""
    core = _strip_parens(en_concept).split("/")[0].strip()
    return core if core else en_concept


# ─────────────────────────────────────────────────────────────────────────────
# Wikidata 搜索 API
# ─────────────────────────────────────────────────────────────────────────────

def _search_entities(term: str, lang: str = "en", limit: int = 5) -> list[dict]:
    """
    调用 wbsearchentities 返回候选列表。
    每项包含: qid, label, description, aliases
    """
    params = {
        "action": "wbsearchentities",
        "search": term,
        "language": lang,
        "format": "json",
        "limit": limit,
    }
    for attempt in range(1, RETRY + 1):
        try:
            with httpx.Client(timeout=30.0) as client:
                resp = client.get(SEARCH_URL, params=params, headers=SEARCH_HEADERS)
                resp.raise_for_status()
                data = resp.json()
            results = []
            for item in data.get("search", []):
                results.append({
                    "qid": item.get("id", ""),
                    "label": item.get("label", ""),
                    "description": item.get("description", ""),
                    "aliases": [a for a in item.get("aliases", [])],
                })
            return results
        except (httpx.HTTPStatusError, httpx.RequestError, httpx.TimeoutException) as e:
            if attempt == RETRY:
                return []
            time.sleep(RETRY_DELAY * attempt)
    return []


# ─────────────────────────────────────────────────────────────────────────────
# 候选评分
# ─────────────────────────────────────────────────────────────────────────────

def _score_candidate(candidate: dict, csv_en: str, csv_zh: str) -> tuple[int, str]:
    """
    对单个候选打分，返回 (score, confidence)。

    评分要素:
      - 核心词精确匹配：100
      - 候选标签（多词）包含核心词但短于核心词的1.5倍：60
      - 关键词完全覆盖（CSV keys ⊆ cand keys）：55
      - 关键词交集 ≥ 2：40
      - 关键词交集 ≥ 1：20
    惩罚:
      - 候选标签词数 > CSV核心词词数 + 1：-20（防止"river mouth"胜过"mouth"）
    """
    cand_label = candidate.get("label", "")
    cand_aliases = candidate.get("aliases", [])
    all_cand_texts = [cand_label] + cand_aliases

    csv_keys = _keywords(csv_en)
    core_term = _normalize(_core_search_term(csv_en))
    core_word_count = len(core_term.split()) if core_term else 1

    # 精确匹配（核心词 == 候选标签）
    cand_norm = _normalize(cand_label)
    cand_word_count = len(cand_norm.split()) if cand_norm else 1

    if core_term and (core_term == cand_norm):
        return 100, "HIGH"

    # 候选标签被核心词包含（候选是核心词的子串，候选更短/更精确）
    if core_term and cand_norm and cand_norm in core_term and len(cand_norm) >= 3:
        return 80, "HIGH"

    # 候选别名精确等于核心词
    for alias in cand_aliases:
        alias_norm = _normalize(alias)
        if core_term and alias_norm == core_term:
            return 90, "HIGH"

    # 关键词交集评分
    cand_keys: set[str] = set()
    for t in all_cand_texts:
        cand_keys |= _keywords(t)

    intersection = csv_keys & cand_keys
    if not csv_keys:
        return 0, "LOW"

    coverage = len(intersection) / len(csv_keys)

    # 候选词数超标惩罚：候选词数多于核心词就扣分，防止 "river mouth" 胜 "mouth"
    excess_words = max(0, cand_word_count - core_word_count)
    penalty = excess_words * 20

    if coverage >= 1.0 and len(intersection) >= 2:
        score = max(0, 55 - penalty)
        return score, "HIGH" if score >= 40 else "MEDIUM"
    elif len(intersection) >= 2:
        score = max(0, 40 - penalty)
        return score, "HIGH" if score >= 35 else "MEDIUM"
    elif len(intersection) >= 1:
        score = max(0, 20 - penalty)
        return score, "MEDIUM" if score >= 15 else "LOW"
    else:
        return 0, "LOW"


def _find_best_candidate(en_concept: str, zh_concept: str) -> dict | None:
    """
    综合英文和中文搜索，选出最佳候选 QID。

    策略（按优先级）：
    1. 中文搜索：若某候选的 zh 标签与 csv_zh 完全一致 → 直接返回（置信度 HIGH）
    2. 英文搜索精确匹配（core term == label）→ HIGH
    3. 关键词得分综合排名 → MEDIUM / LOW
    """
    core_en = _core_search_term(en_concept)
    zh_core = zh_concept.split("/")[0].split("、")[0].strip() if zh_concept else ""

    candidates: dict[str, dict] = {}  # qid → candidate（去重）
    zh_results: list[dict] = []
    en_results: list[dict] = []

    # ── 1. 中文搜索（优先！） ────────────────────────────────────
    if zh_core:
        zh_results = _search_entities(zh_core, lang="zh", limit=5)
        for r in zh_results:
            candidates[r["qid"]] = r
        time.sleep(REQUEST_INTERVAL)

        # 中文标签精确命中 → 立即返回
        for r in zh_results:
            if r.get("label", "").strip() == zh_core:
                return {
                    "qid": r["qid"],
                    "label": r["label"],
                    "description": r.get("description", ""),
                    "confidence": "HIGH",
                    "score": 100,
                }

    # ── 2. 英文搜索 ──────────────────────────────────────────────
    en_results = _search_entities(core_en, lang="en", limit=5)
    for r in en_results:
        candidates.setdefault(r["qid"], r)  # 不覆盖中文搜索已有的候选
    time.sleep(REQUEST_INTERVAL)

    if not candidates:
        return None

    # ── 3. 对所有候选打分 ─────────────────────────────────────────
    scored = []
    # 保留原始搜索的排名信息（中文搜索排名靠前加分）  
    zh_rank = {r["qid"]: i for i, r in enumerate(zh_results if zh_core else [])}
    en_rank = {r["qid"]: i for i, r in enumerate(en_results)}

    for cand in candidates.values():
        qid = cand["qid"]
        score, conf = _score_candidate(cand, en_concept, zh_concept)

        # 中文标签部分匹配加分
        cand_zh_label = cand.get("label", "") if cand.get("label", "")[:1].isascii() is False else ""
        # 注：wbsearchentities lang=zh 返回的 label 是中文
        # 通过 zh 搜索得到的结果 label 就是中文
        if zh_core and cand.get("label", "") and zh_core in cand.get("label", ""):
            score += 30

        # 搜索排名加分
        zh_bonus = max(0, (5 - zh_rank.get(qid, 5)) * 4)
        en_bonus = max(0, (5 - en_rank.get(qid, 5)) * 2)
        score += zh_bonus + en_bonus

        scored.append((score, conf, cand))

    scored.sort(key=lambda x: x[0], reverse=True)
    best_score, best_conf, best_cand = scored[0]

    if best_score <= 0:
        return None

    # 评分档位映射
    if best_score >= 50:
        final_conf = "HIGH"
    elif best_score >= 25:
        final_conf = "MEDIUM"
    else:
        final_conf = "LOW"

    return {
        "qid": best_cand["qid"],
        "label": best_cand["label"],
        "description": best_cand.get("description", ""),
        "confidence": final_conf,
        "score": best_score,
    }


# ─────────────────────────────────────────────────────────────────────────────
# 主修正函数
# ─────────────────────────────────────────────────────────────────────────────

def run_correction(df_full, df_audit):
    """
    对 df_audit 中 label_status 为 MISMATCH 或 INVALID 的条目搜索正确 QID，
    将修正结果合并回 df_full。

    新增列（在 df_full 中）：
      corrected_qid      - 修正后的 QID（若未修正则等于原 Wikidata_ID）
      correction_status  - CORRECTED_HIGH / CORRECTED_MEDIUM / CORRECTED_LOW /
                           NEEDS_MANUAL / KEPT（标签本身OK或NO_ZH_LABEL的情况）
      corrected_en_label - 修正后 QID 的 Wikidata 英文标签
      corrected_desc     - 修正后 QID 的 Wikidata 描述
    """
    import pandas as pd

    # 只对 MISMATCH 和 INVALID 进行自动搜索修正
    to_fix_mask = df_audit["label_status"].isin(["MISMATCH", "INVALID"])
    to_fix = df_audit[to_fix_mask].copy()

    # 对每个唯一 (Wikidata_ID, 英文概念) 组合只搜索一次
    correction_map: dict[tuple[str, str], dict] = {}
    unique_pairs = to_fix[["Wikidata_ID", "英文概念", "中文概念"]].drop_duplicates()

    with tqdm(
        total=len(unique_pairs),
        desc="[修正] 搜索正确 QID",
        unit="条",
    ) as pbar:
        for _, row in unique_pairs.iterrows():
            key = (row["Wikidata_ID"], row["英文概念"])
            result = _find_best_candidate(row["英文概念"], row["中文概念"])
            correction_map[key] = result
            pbar.update(1)

    # 将修正结果写回 df_full
    df_full = df_full.copy()
    df_full["corrected_qid"] = df_full["Wikidata_ID"]
    df_full["correction_status"] = "KEPT"
    df_full["corrected_en_label"] = df_full["wikidata_en_label"]
    df_full["corrected_desc"] = ""

    # 先标记 audit 中非修正条目的状态
    kept_statuses = {"OK": "KEPT", "NO_ZH_LABEL": "KEPT"}
    for idx, row in df_full.iterrows():
        status = row.get("label_status", "OK")
        if status not in ("MISMATCH", "INVALID"):
            df_full.at[idx, "correction_status"] = kept_statuses.get(status, "KEPT")

    # 应用修正
    corrected_high = corrected_med = corrected_low = needs_manual = 0
    for idx, row in df_full.iterrows():
        if row["label_status"] not in ("MISMATCH", "INVALID"):
            continue
        key = (row["Wikidata_ID"], row["英文概念"])
        result = correction_map.get(key)
        if result is None:
            df_full.at[idx, "correction_status"] = "NEEDS_MANUAL"
            needs_manual += 1
        else:
            conf = result["confidence"]
            df_full.at[idx, "corrected_qid"]    = result["qid"]
            df_full.at[idx, "corrected_en_label"] = result["label"]
            df_full.at[idx, "corrected_desc"]   = result["description"]
            df_full.at[idx, "correction_status"] = f"CORRECTED_{conf}"
            if conf == "HIGH":
                corrected_high += 1
            elif conf == "MEDIUM":
                corrected_med += 1
            else:
                corrected_low += 1

    print(
        f"[Corrector] 自动修正 HIGH={corrected_high}  MEDIUM={corrected_med}  "
        f"LOW={corrected_low}  NEEDS_MANUAL={needs_manual}"
    )
    return df_full

"""
validator.py
将 CSV 中的标签与 Wikidata 返回的真实标签进行比对，输出验证状态。

验证状态:
  OK          - Wikidata 英文标签或别名能匹配 CSV 英文概念（关键词包含）
  MISMATCH    - QID 存在，但标签差异较大，需人工复查
  NO_ZH_LABEL - QID 有效，英文可匹配，但 Wikidata 上没有中文标签
  INVALID     - QID 在 Wikidata 查询中未返回任何结果（不存在或已删除）
"""

import re
import pandas as pd
from tqdm import tqdm
from sparql import query_labels, BATCH_SIZE


_STOPWORDS = {
    "a", "an", "the", "of", "in", "on", "to", "for", "by", "or", "and",
    "is", "as", "at", "be", "it", "its",
}


def _normalize(text: str) -> str:
    """去掉括号注释、标点，转小写，便于模糊匹配。"""
    text = re.sub(r"\(.*?\)", "", text)          # 去括号内容
    text = re.sub(r"[/,;|·•\-–—]", " ", text)  # 标点转空格
    return text.lower().strip()


def _keywords(text: str) -> set[str]:
    """提取有意义的关键词（长度≥3 且不是停用词）。"""
    words = _normalize(text).split()
    return {w for w in words if len(w) >= 3 and w not in _STOPWORDS}


def _labels_match(csv_en: str, wd_en_label: str, wd_aliases: list[str]) -> bool:
    """
    判断 CSV 英文概念 与 Wikidata 标签/别名 是否匹配。

    匹配策略（任意一条满足即为匹配）：
    1. 归一化文本完全相等
    2. Wikidata 标签/别名 是 CSV 文本的子串，或反之
    3. CSV 的任意关键词 出现在 Wikidata 标签/别名的关键词集合中（交集非空）
    """
    csv_norm = _normalize(csv_en)
    csv_keys = _keywords(csv_en)

    candidates_norm = [_normalize(wd_en_label)] + [_normalize(a) for a in wd_aliases]
    candidates_keys = [_keywords(wd_en_label)] + [_keywords(a) for a in wd_aliases]

    for norm, keys in zip(candidates_norm, candidates_keys):
        if not norm:
            continue
        # 1. 完全匹配
        if csv_norm == norm:
            return True
        # 2. 子串包含（双向，取较短者作关键字）
        if len(csv_norm) >= 3 and len(norm) >= 3:
            if csv_norm in norm or norm in csv_norm:
                return True
        # 3. 关键词交集（至少 1 个有效词共同出现）
        if csv_keys and keys and csv_keys & keys:
            return True
    return False


def run_validation(df: pd.DataFrame) -> pd.DataFrame:
    """
    对 df 中所有 QID 向 Wikidata 查询标签，写回验证结果列。

    新增列:
      wikidata_en_label, wikidata_zh_label, wikidata_en_aliases,
      label_status
    """
    all_qids = df["Wikidata_ID"].tolist()
    unique_qids = list(dict.fromkeys(all_qids))  # 去重，保序

    # 分批查询，带 tqdm 进度条
    label_data: dict[str, dict] = {}
    batches = [unique_qids[i : i + BATCH_SIZE] for i in range(0, len(unique_qids), BATCH_SIZE)]

    with tqdm(total=len(batches), desc="[1/3] 查询 Wikidata 标签", unit="批") as pbar:
        for batch in batches:
            label_data.update(query_labels(batch))
            pbar.update(1)

    # 逐行判断验证状态
    rows_en_label = []
    rows_zh_label = []
    rows_aliases  = []
    rows_status   = []

    for _, row in tqdm(df.iterrows(), total=len(df), desc="[1/3] 逐行比对标签", unit="条", leave=False):
        qid = row["Wikidata_ID"]
        info = label_data.get(qid)

        if not info or (not info["en_label"] and not info["zh_label"]):
            rows_en_label.append("")
            rows_zh_label.append("")
            rows_aliases.append("")
            rows_status.append("INVALID")
            continue

        en_label  = info["en_label"]
        zh_label  = info["zh_label"]
        aliases   = info["en_aliases"]

        rows_en_label.append(en_label)
        rows_zh_label.append(zh_label)
        rows_aliases.append(" | ".join(aliases))

        matched = _labels_match(row["英文概念"], en_label, aliases)
        if not matched:
            rows_status.append("MISMATCH")
        elif not zh_label:
            rows_status.append("NO_ZH_LABEL")
        else:
            rows_status.append("OK")

    df = df.copy()
    df["wikidata_en_label"]  = rows_en_label
    df["wikidata_zh_label"]  = rows_zh_label
    df["wikidata_en_aliases"] = rows_aliases
    df["label_status"]       = rows_status

    ok = (df["label_status"] == "OK").sum()
    mismatch = (df["label_status"] == "MISMATCH").sum()
    invalid  = (df["label_status"] == "INVALID").sum()
    no_zh    = (df["label_status"] == "NO_ZH_LABEL").sum()
    print(f"[Validator] OK={ok}  MISMATCH={mismatch}  NO_ZH_LABEL={no_zh}  INVALID={invalid}")
    return df

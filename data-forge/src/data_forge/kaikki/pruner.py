"""
Kaikki refine → scored 剪枝纯逻辑。无 Dagster 依赖，可独立单测。

算法概述：
  对每个 (concept_id, lang_id) 分组，从 kaikki_refine_{lang_id} 中：
    1. 从 map-*.tsv 查询 (concept_id, word_form) → priority（无记录则 0）
    2. 计算 translation_connectivity_count = |active_lang_ids ∩ doc.translations|
    3. final_score = map_priority × 10 + connectivity_count
    4. 排序取 top_n（默认 2），完整性保证: floor=1
  结果写入 kaikki_scored_{lang_id}，并注入 _openlex_concept_id / _openlex_final_score。

公开 API:
    load_map_priority_for_lang(lang_id) -> dict[tuple[str, str], int]
    calc_connectivity(doc, active_lang_ids) -> int
    score_entry(doc, concept_id, map_priority_map, active_lang_ids) -> float
    prune_lang(refine_col, scored_col, concept_map, map_priority_map,
               active_lang_ids, suppressed_concepts, top_n, log) -> dict

拓展接口 (Tatoeba 预留):
    calc_connectivity 内部预留了 TODO(tatoeba) 注释，
    未来可在此叠加例句语言覆盖数，无需修改评分公式主结构。
"""
import csv
from collections import defaultdict
from pathlib import Path

from pymongo import InsertOne

from langcode_turner import langcode_turner

# map-*.tsv 所在目录（Git Submodule）
_MAPPINGS_DIR = Path(__file__).resolve().parents[4] / "concepticon-data" / "mappings"

_BATCH_SIZE = 2_000

# 宏语言归一化（与 refiner.py / translation_miner.py 保持一致）
_MACRO_LANG_MAP: dict[str, str] = {
    "cmn": "zho", "yue": "zho", "wuu": "zho", "nan": "zho", "hak": "zho",
    "nbr": "por",
    "pes": "fas", "prs": "fas",
    "zsm": "msa",
}


# ── 1. Map Priority 加载 ───────────────────────────────────────────────────────

def load_map_priority_for_lang(lang_id: str) -> dict[tuple[str, str], int]:
    """
    从 concepticon-data/mappings/map-{iso639-1}.tsv 构建该语言的词形优先级映射。

    返回: {(concept_id, word_form_lower): priority}
      - priority 来自 TSV 的 PRIORITY 列，Tier-1 CRM 通常为 100；缺失默认 1。
      - 同一 (concept_id, word_form) 若出现多行，取最高 priority。
      - 若该语言无对应 TSV 文件，返回空字典。

    注:
      - 被屏蔽的概念由调用方 (prune_lang) 过滤，此函数不读屏蔽列表。
      - Concepticon GLOSS 格式: "CONCEPT_GLOSS///word_form(注释)"，截断括号前内容。
    """
    tsv_path: Path | None = None
    for tsv_file in _MAPPINGS_DIR.glob("map-*.tsv"):
        iso1 = tsv_file.stem.replace("map-", "")
        try:
            if langcode_turner(iso1).iso_639_3 == lang_id:
                tsv_path = tsv_file
                break
        except Exception:
            continue

    if tsv_path is None:
        return {}

    result: dict[tuple[str, str], int] = {}
    with open(tsv_path, encoding="utf-8") as f:
        for row in csv.DictReader(f, delimiter="\t"):
            raw_id = row.get("ID", "").strip()
            gloss_field = row.get("GLOSS", "")
            # GLOSS 格式: "CONCEPT_GLOSS///word_form"，没有 '///' 则跳过
            if not raw_id or "///" not in gloss_field:
                continue

            raw_wf = gloss_field.split("///", 1)[1]
            # 截断第一个括号（全角/半角）前的内容
            for br in ("(", "（"):
                idx = raw_wf.find(br)
                if idx > 0:
                    raw_wf = raw_wf[:idx]
            wf = raw_wf.strip().lower()
            if not wf:
                continue

            try:
                priority = int(row.get("PRIORITY", "1").strip())
            except ValueError:
                priority = 1

            key = (f"CICON_{raw_id}", wf)
            if key not in result or result[key] < priority:
                result[key] = priority

    return result


# ── 2. 翻译联通度计算 ─────────────────────────────────────────────────────────

def _iter_doc_translations(doc: dict):
    """迭代文档所有翻译字段（顶层 + senses[].translations）。"""
    for t in doc.get("translations") or []:
        yield t
    for sense in doc.get("senses") or []:
        for t in sense.get("translations") or []:
            yield t


def calc_connectivity(doc: dict, active_lang_ids: set[str]) -> int:
    """
    计算词条 translations 字段覆盖的 active_lang_ids 数量。

    合成桩 (_openlex_synthetic=True) 的 translations=[]，自然返回 0。

    评分设计:
      - 命中 active_lang 的每个唯一语言计 1 分，满分 = len(active_lang_ids)
      - 宏语言归一化：Kaikki 中的 code 可能是方言代码，需映射到激活集

    TODO(tatoeba): 未来 Tatoeba 接入后，可在此追加例句覆盖语言数:
      # connectivity += len(tatoeba_covered_langs(doc, active_lang_ids))
    """
    covered: set[str] = set()
    for t in _iter_doc_translations(doc):
        code = t.get("code")
        if not code:
            continue
        try:
            iso3 = langcode_turner(code).iso_639_3
        except Exception:
            continue
        normalized = iso3 if iso3 in active_lang_ids else _MACRO_LANG_MAP.get(iso3)
        if normalized and normalized in active_lang_ids:
            covered.add(normalized)
    return len(covered)


def score_entry(
    doc: dict,
    concept_id: str,
    map_priority_map: dict[tuple[str, str], int],
    active_lang_ids: set[str],
) -> float:
    """
    计算单个词条针对特定概念的综合评分。

    公式: map_priority × 10 + translation_connectivity_count

    权重设计:
      - map_priority × 10：让官方 Tier-1 CRM (priority=100) 以 1000 分强制领先
        翻译联通分最多 ~7（当前激活语言数），差距足够大以体现权威性
      - translation_connectivity_count：细粒度排序，决定同等权威词形间的优先级
    """
    wf = doc.get("word", "").lower()
    map_priority = map_priority_map.get((concept_id, wf), 0)
    connectivity = calc_connectivity(doc, active_lang_ids)
    return float(map_priority * 10 + connectivity)


# ── 3. 概念分组（一次扫描）────────────────────────────────────────────────────

def _build_concept_groups(
    refine_col,
    concept_map: dict[str, list[str]],
) -> dict[str, list[dict]]:
    """
    一次全量扫描 refine 集合，按 concept_id 将候选文档分组。

    分组规则:
      - 带 _openlex_concept_id 的文档（合成桩 Pass1b/Pass2b + Pass2 真实词条）
        → 归入其明确标注的概念，不再做词形查找
      - 不带 _openlex_concept_id 的 Pass1 真实词条
        → 通过 concept_map[word_lower] 归入所有匹配概念（多义词分流）

    多义词行为：
      一个真实词条可出现在多个概念组中，各自独立参与评分和剪枝。
      这是正确的设计——"bank"（银行/河岸）在两个概念下各自竞争。
    """
    groups: dict[str, list[dict]] = defaultdict(list)

    # 投影：只拉取评分和写入 scored 所需的字段
    projection = {
        "_id": 1,
        "word": 1,
        "pos": 1,
        "lang_code": 1,
        "translations": 1,
        "senses": 1,
        "sounds": 1,
        "forms": 1,
        "_openlex_concept_id": 1,
        "_openlex_synthetic": 1,
        "_openlex_refine_pass": 1,
        "_openlex_etl_hash": 1,
        "etymology_text": 1,
        "categories": 1,
        "tags": 1,
    }

    cursor = refine_col.find({}, projection, no_cursor_timeout=True, batch_size=5_000)
    try:
        for doc in cursor:
            explicit_cid = doc.get("_openlex_concept_id")
            if explicit_cid:
                # 合成桩 / Pass2 词条：归入明确概念
                groups[explicit_cid].append(doc)
            else:
                # Pass1 真实词条：通过 concept_map 归入所有匹配概念
                wf = doc.get("word", "").lower()
                for cid in concept_map.get(wf, []):
                    groups[cid].append(doc)
    finally:
        cursor.close()

    return dict(groups)


# ── 4. 核心剪枝函数 ───────────────────────────────────────────────────────────

def prune_lang(
    refine_col,
    scored_col,
    concept_map: dict[str, list[str]],
    map_priority_map: dict[tuple[str, str], int],
    active_lang_ids: set[str],
    suppressed_concepts: set[str],
    top_n: int = 2,
    log=None,
) -> dict:
    """
    为单个语言执行剪枝，将 kaikki_refine_{lang_id} 的 top_n 词条写入 kaikki_scored_{lang_id}。

    完整性保证：
      - 每个有候选的 (concept_id, lang_id) 组至少保留 1 个词条（floor=1），
        保证剪枝不会导致任何语言在某概念下从"有"变"无"。
      - 被屏蔽的概念整体跳过（suppressed_concepts），该组所有词条均不写入 scored。

    scored 文档新增字段:
      - _openlex_concept_id: 该词条所属概念（所有 scored 文档均携带）
      - _openlex_final_score: 评分值（供 Audit Dashboard 展示与调试）

    Args:
        refine_col:         kaikki_refine_{lang_id} MongoDB 集合
        scored_col:         kaikki_scored_{lang_id} MongoDB 集合（会先清空）
        concept_map:        word_form_lower → [concept_id, ...]（load_concept_map 的输出）
        map_priority_map:   (concept_id, word_form_lower) → priority
        active_lang_ids:    翻译联通度计算所用的激活语言 ID 集合
        suppressed_concepts: 被屏蔽的概念 ID 集合
        top_n:              每个概念最多保留的词条数（默认 2）
        log:                Dagster 日志对象（可选）

    Returns:
        统计字典:
          total_concepts, total_pruned, total_kept, skipped_suppressed
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    _log("[Prune] 扫描 refine 集合并构建概念分组...")
    groups = _build_concept_groups(refine_col, concept_map)
    _log(f"[Prune] 共得到 {len(groups)} 个概念组")

    # 幂等重建：清空 scored 集合
    scored_col.delete_many({})

    batch: list = []
    stats = {
        "total_concepts":     0,
        "total_pruned":       0,
        "total_kept":         0,
        "skipped_suppressed": 0,
    }

    for concept_id, candidates in groups.items():
        # 跳过被屏蔽的概念
        if concept_id in suppressed_concepts:
            stats["skipped_suppressed"] += 1
            continue

        stats["total_concepts"] += 1
        stats["total_pruned"] += len(candidates)

        # 评分 + 排序
        scored = sorted(
            candidates,
            key=lambda d: score_entry(d, concept_id, map_priority_map, active_lang_ids),
            reverse=True,
        )

        # 取 top_n，完整性保证: 至少保留 1 个
        winners = scored[:max(top_n, 1)]
        stats["total_kept"] += len(winners)

        for doc in winners:
            # 浅拷贝再入队：同一个 doc 对象可能被多个 concept 组引用（多义词），
            # 若直接 InsertOne(doc)，bulk_write 写入第一条时 MongoDB 会在原始 dict
            # 上原地写入 _id，第二条同对象再入队时携带相同 _id → E11000 重复键错误。
            out = {k: v for k, v in doc.items() if k != "_id"}
            # 所有 scored 文档统一注入 concept_id 和评分
            out["_openlex_concept_id"] = concept_id
            out["_openlex_final_score"] = score_entry(
                out, concept_id, map_priority_map, active_lang_ids
            )
            batch.append(InsertOne(out))

            if len(batch) >= _BATCH_SIZE:
                scored_col.bulk_write(batch, ordered=False)
                batch = []

    if batch:
        scored_col.bulk_write(batch, ordered=False)

    # 创建索引，便于 mongo_to_pg_words 的 $in 查询和 _openlex_concept_id 回退路径
    scored_col.create_index("word", background=True)
    scored_col.create_index("_openlex_concept_id", background=True)
    scored_col.create_index("_openlex_refine_pass", background=True)
    scored_col.create_index(
        [("word", 1), ("_openlex_concept_id", 1)], background=True
    )

    _log(
        f"[Prune] 完成: {stats['total_concepts']} 概念组 | "
        f"输入 {stats['total_pruned']} → 保留 {stats['total_kept']} | "
        f"跳过屏蔽概念 {stats['skipped_suppressed']} 个"
    )
    return stats

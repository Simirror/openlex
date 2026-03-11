"""
Kaikki raw -> refine ===================================

refine ======================= Two-pass  kaikki_refine_{lang_id} 

Pass 1: word in concept_map.keys()  raw  refine  _openlex_refine_pass=1
Pass 2:  eng refine  Pass 1  translations  raw  refine  _openlex_refine_pass=2

API:
    build_pass1(raw_col, refine_col, concept_map, lang_conf,
                concept_pos_map=None, log=None) -> int        # 含 Pass1b 合成桩
    build_pass2_from_eng(eng_refine_col, raw_cols, refine_cols, active_langs,
                         eng_concept_map=None, lang_code_map=None, log=None) -> dict
"""
from pymongo import InsertOne

from langcode_turner import langcode_turner
from data_forge.kaikki.translation_miner import _expand_trans_word, _iter_translations

_BATCH_SIZE = 5_000
_REDIRECT_POS = ["soft-redirect", "redirect"]

#  Kaikki   lang_id 
_MACRO_LANG_MAP: dict[str, str] = {
    "cmn": "zho", "yue": "zho", "wuu": "zho", "nan": "zho", "hak": "zho",
    "nbr": "por",
    "pes": "fas", "prs": "fas",
    "zsm": "msa",
}


def build_pass1(
    raw_col,
    refine_col,
    concept_map: dict,
    lang_conf: dict,
    concept_pos_map: dict | None = None,
    log=None,
) -> int:
    """
    Pass 1: raw 中 word in concept_map.keys() 的文档复制到 refine。

    Pass 1b（内置）：concept_map 中有但 kaikki_raw 没有的词形，
    直接用 CRM 信息创建合成桩 (_openlex_synthetic=True) 写入 refine。
    这解决了稀疏语言（如爱沙尼亚语）大量官方词形在 Kaikki 中完全缺失的问题。

    Returns:
        写入 refine 的文档总数（真实 + 合成桩）
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    query_forms = list(concept_map.keys())
    filt: dict = {
        "word": {"$in": query_forms},
        "pos": {"$nin": _REDIRECT_POS},
    }
    kaikki_codes = lang_conf.get("kaikki_lang_codes", [])
    primary_lang_code = kaikki_codes[0] if kaikki_codes else lang_conf.get("lang_id", "")[:2]
    if kaikki_codes:
        filt["lang_code"] = {"$in": kaikki_codes}

    # 清空 refine 集合（Pass1 重建）
    refine_col.delete_many({})

    total = raw_col.count_documents(filt)
    _log(f"[Pass 1] {total:,} 条匹配文档写入 refine...")

    cursor = raw_col.find(filt, no_cursor_timeout=True, batch_size=5_000)
    batch: list = []
    inserted = 0
    found_in_raw: set[str] = set()  # 追踪 kaikki_raw 中已找到的词形（小写）

    try:
        for doc in cursor:
            doc.pop("_id", None)
            doc["_openlex_refine_pass"] = 1
            found_in_raw.add(doc.get("word", "").lower())
            batch.append(InsertOne(doc))

            if len(batch) >= _BATCH_SIZE:
                refine_col.bulk_write(batch, ordered=False)
                inserted += len(batch)
                batch = []
    finally:
        cursor.close()

    if batch:
        refine_col.bulk_write(batch, ordered=False)
        inserted += len(batch)
        batch = []

    # ── Pass 1b：为 kaikki_raw 中缺失的词形创建合成桩 ─────────────────────
    # 这些词有官方 CRM 映射（p100），但 Kaikki 词典没有收录。
    # 多义词（如中文"正确" → ADJ概念+VERB概念）需要按每个 concept_id 的词性
    # 各建一个独立桩，否则词性过滤会误杀非第一义项的概念。
    synth_count = 0
    _UPOS_TO_KAIKKI = {"NOUN": "noun", "VERB": "verb", "ADJ": "adj", "NUM": "num", "X": "noun"}

    for form_lower, cids in concept_map.items():
        if form_lower in found_in_raw or not cids:
            continue

        for cid in cids:
            if concept_pos_map:
                kaikki_pos = _UPOS_TO_KAIKKI.get(concept_pos_map.get(cid, "NOUN"), "noun")
            else:
                kaikki_pos = "noun"

            stub = {
                "word": form_lower,
                "pos": kaikki_pos,
                "lang_code": primary_lang_code,
                "_openlex_refine_pass": 1,
                "_openlex_synthetic": True,
                "_openlex_concept_id": cid,  # 每个桩只携带自己的 concept_id
                "senses": [],
                "forms": [],
                "sounds": [],
                "translations": [],
            }
            batch.append(InsertOne(stub))
            synth_count += 1

            if len(batch) >= _BATCH_SIZE:
                refine_col.bulk_write(batch, ordered=False)
                inserted += len(batch)
                batch = []

        if len(batch) >= _BATCH_SIZE:
            refine_col.bulk_write(batch, ordered=False)
            inserted += len(batch)
            batch = []

    if batch:
        refine_col.bulk_write(batch, ordered=False)
        inserted += len(batch)

    _ensure_refine_indexes(refine_col)
    _log(f"[Pass 1] 完成: 真实={inserted - synth_count}，合成桩={synth_count}，共 {inserted} 条写入 refine")
    return inserted


def build_pass2_from_eng(
    eng_refine_col,
    raw_cols: dict,
    refine_cols: dict,
    active_langs: set[str],
    eng_concept_map: dict | None = None,
    lang_code_map: dict[str, list[str]] | None = None,
    log=None,
) -> dict[str, int]:
    """
    Pass 2: kaikki_refine_eng (Pass 1) 的 translations → active_langs 的 raw/refine。

    分两个子阶段：
      2a. 从 eng raw 中直接 copy 词条（即该词在目标语 kaikki_raw_* 中存在）。
      2b. 对于翻译候选词在 kaikki_raw_* 中 **不存在** 的情况，创建合成桩文档
          (_openlex_synthetic=True)，直接写入 kaikki_refine_*，使下游
          extract_lang_words 可通过 _openlex_concept_id 正确建立 WordSense。

    eng_concept_map: word_lower → [concept_id, ...] (来自英文 load_concept_map)
    lang_code_map:   lang_id → kaikki_lang_codes (用于合成文档的 lang_code 字段)

    Returns:
        {lang_id: 新写入 refine 文档数（包括合成文档）}
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    _log("[Pass 2] 扫描 kaikki_refine_eng translations...")

    # lang_id -> {word_lower -> list[{"concept_id": str, "pos": str, "word": str}]}
    # 每个词形可携带多个概念关联（多义词），同 Pass1b 的处理方式对称
    candidates: dict[str, dict[str, list[dict]]] = {
        lang: {} for lang in active_langs if lang != "eng"
    }

    # 收集各语言 refine 中已有的词形（Pass1 已写入的不重复写）
    already_in_refine: dict[str, set[str]] = {}
    for lang_id, col in refine_cols.items():
        if lang_id == "eng":
            continue
        already_in_refine[lang_id] = {
            doc["word"].lower()
            for doc in col.find(
                {"word": {"$exists": True}},
                {"word": 1, "_id": 0},
                no_cursor_timeout=True,
            )
        }

    # 扫描 eng refine (Pass 1)，同时命中顶层 translations 和 senses[].translations
    cursor = eng_refine_col.find(
        {"$or": [
            {"translations": {"$exists": True, "$ne": []}},
            {"senses.translations": {"$exists": True}},
        ]},
        {"word": 1, "pos": 1, "translations": 1, "senses": 1, "_id": 0},
        no_cursor_timeout=True,
        batch_size=2_000,
    )
    try:
        for doc in cursor:
            eng_word = doc.get("word", "")
            eng_pos = doc.get("pos", "noun")  # 以英文词的词性作为目标语合成桩的词性提示
            concept_id = next(iter((eng_concept_map or {}).get(eng_word.lower()) or []), "")

            for trans in _iter_translations(doc):
                code = trans.get("code")
                word = trans.get("word")
                if not code or not word:
                    continue

                try:
                    iso = langcode_turner(code).iso_639_3
                except Exception:
                    continue

                normalized = iso if iso in active_langs else _MACRO_LANG_MAP.get(iso)
                if not normalized or normalized not in active_langs or normalized == "eng":
                    continue

                for wf in _expand_trans_word(word, normalized):
                    wl = wf.lower()
                    if wl not in already_in_refine.get(normalized, set()):
                        # 累积同一词形的所有概念关联（多义词），避免"第一个概念优先"导致漏掉其余义项
                        entry = {"concept_id": concept_id, "pos": eng_pos, "word": wf}
                        existing = candidates[normalized].setdefault(wl, [])
                        if concept_id and not any(e["concept_id"] == concept_id for e in existing):
                            existing.append(entry)
                        elif not existing:
                            existing.append(entry)  # 无 concept_id 时至少确保有一个占位
    finally:
        cursor.close()

    total_candidates = sum(len(d) for d in candidates.values())
    _log(f"[Pass 2] 找到候选词 {total_candidates:,} 个（覆盖 {len(candidates)} 语言）")

    results: dict[str, int] = {}

    for lang_id, word_dict in candidates.items():
        if not word_dict:
            results[lang_id] = 0
            continue

        raw_col = raw_cols.get(lang_id)
        refine_col = refine_cols.get(lang_id)
        if raw_col is None or refine_col is None:
            results[lang_id] = 0
            continue

        # 取该语言的第一个 kaikki_lang_code，用于合成桩的 lang_code 字段
        lc_list = (lang_code_map or {}).get(lang_id) or []
        primary_lang_code = lc_list[0] if lc_list else lang_id[:2]

        word_list = list(word_dict.keys())
        filt = {
            "word": {"$in": word_list},
            "pos": {"$nin": _REDIRECT_POS},
        }

        # ── 阶段 2a：从 kaikki_raw_* 复制真实文档 ─────────────────────
        found_in_raw: set[str] = set()
        batch: list = []
        inserted = 0

        cursor = raw_col.find(filt, no_cursor_timeout=True, batch_size=5_000)
        try:
            for doc in cursor:
                wl = doc.get("word", "").lower()
                found_in_raw.add(wl)
                doc.pop("_id", None)
                doc["_openlex_refine_pass"] = 2
                # 取第一个关联概念作为 hint（word_extractor 优先用 CRM，此处仅作 fallback）
                infos = word_dict.get(wl, [])
                cid = infos[0]["concept_id"] if infos else ""
                if cid:
                    doc["_openlex_concept_id"] = cid
                batch.append(InsertOne(doc))

                if len(batch) >= _BATCH_SIZE:
                    refine_col.bulk_write(batch, ordered=False)
                    inserted += len(batch)
                    batch = []
        finally:
            cursor.close()

        if batch:
            refine_col.bulk_write(batch, ordered=False)
            inserted += len(batch)
            batch = []

        # ── 阶段 2b：为 kaikki_raw_* 中不存在的词创建合成桩文档 ────────
        # 多义词：每个 concept_id 各建一个桩，与 Pass1b 的处理方式对称
        synth_count = 0
        for wl, infos in word_dict.items():
            if wl in found_in_raw:
                continue  # 真实文档已写入
            for info in infos:
                cid = info["concept_id"]
                if not cid:
                    continue  # 无法关联概念，跳过
                stub = {
                    "word": info["word"],       # 保留原始大小写
                    "pos": info["pos"],         # 继承英文词性
                    "lang_code": primary_lang_code,
                    "_openlex_refine_pass": 2,
                    "_openlex_synthetic": True,  # 标记为合成文档，便于审计
                    "_openlex_concept_id": cid,  # 每个桩只携带对应的 concept_id
                    "senses": [],
                    "forms": [],
                    "sounds": [],
                    "translations": [],
                }
                batch.append(InsertOne(stub))
                synth_count += 1

                if len(batch) >= _BATCH_SIZE:
                    refine_col.bulk_write(batch, ordered=False)
                    inserted += len(batch)
                    batch = []

        if batch:
            refine_col.bulk_write(batch, ordered=False)
            inserted += len(batch)

        results[lang_id] = inserted
        if inserted > 0:
            _log(
                f"[Pass 2] [{lang_id.upper()}] 写入 {inserted:,} 条"
                f"（真实={inserted - synth_count}，合成桩={synth_count}）"
            )

    return results


def _ensure_refine_indexes(refine_col) -> None:
    """Pass 2 /  word.lower()  """
    refine_col.create_index("word", background=True)
    refine_col.create_index("pos", background=True)
    refine_col.create_index("_openlex_refine_pass", background=True)

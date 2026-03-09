"""
Kaikki raw -> refine ===================================

refine ======================= Two-pass  kaikki_refine_{lang_id} 

Pass 1: word in concept_map.keys()  raw  refine  _openlex_refine_pass=1
Pass 2:  eng refine  Pass 1  translations  raw  refine  _openlex_refine_pass=2

API:
    build_pass1(raw_col, refine_col, concept_map, lang_conf, log=None) -> int
    build_pass2_from_eng(eng_refine_col, raw_cols, refine_cols, active_langs, log=None) -> dict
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
    log=None,
) -> int:
    """
    Pass 1: raw  word in concept_map.keys()  refine 

     raw  _id  refine  _openlex_refine_pass=1
     kaikki_raw  ETL hash 

    Returns:
        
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
    if kaikki_codes:
        filt["lang_code"] = {"$in": kaikki_codes}

    #  refine 
    refine_col.delete_many({})

    total = raw_col.count_documents(filt)
    _log(f"[Pass 1]  {total:,}  refine...")

    cursor = raw_col.find(filt, no_cursor_timeout=True, batch_size=5_000)
    batch: list = []
    inserted = 0

    try:
        for doc in cursor:
            doc.pop("_id", None)       # MongoDB  _id  refine  _id
            doc["_openlex_refine_pass"] = 1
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

    _ensure_refine_indexes(refine_col)
    _log(f"[Pass 1]  {inserted:,}  refine ")
    return inserted


def build_pass2_from_eng(
    eng_refine_col,
    raw_cols: dict,
    refine_cols: dict,
    active_langs: set[str],
    eng_concept_map: dict | None = None,
    log=None,
) -> dict[str, int]:
    """
    Pass 2:  kaikki_refine_eng  Pass 1  translations 
             active_langs  raw   refine 

     eng Wiktionary  translations  
    Pass 2   eng  refine   -> 

    eng_concept_map: word_lower → concept_id（来自英文 load_concept_map）。
    传入后，每个 Pass 2 文档会携带 _openlex_concept_id，使 extract_lang_words
    可以在目标语言无 Concepticon 映射时仍能正确关联概念。

    Returns:
        {lang_id: }
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    _log("[Pass 2]  kaikki_refine_eng translations...")

    # lang_id -> {word_form_lower -> concept_id}
    # 用 dict 替代 set，以便携带从英文词推导出的 concept_id
    candidates: dict[str, dict[str, str]] = {lang: {} for lang in active_langs if lang != "eng"}

    #  refine  word  (  )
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

    #  eng refine  Pass 1  translations
    # 必须投影 word 字段，才能查询 eng_concept_map 获取 concept_id
    # 同时命中顶层 translations 与 senses[].translations 两种路径
    cursor = eng_refine_col.find(
        {"$or": [
            {"translations": {"$exists": True, "$ne": []}},
            {"senses.translations": {"$exists": True}},
        ]},
        {"word": 1, "translations": 1, "senses": 1, "_id": 0},
        no_cursor_timeout=True,
        batch_size=2_000,
    )
    try:
        for doc in cursor:
            eng_word = doc.get("word", "")
            concept_id = (eng_concept_map or {}).get(eng_word.lower(), "") if eng_concept_map else ""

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
                        # 若该词已有 concept_id（若多个英文词映射同一目标词，保留第一个）
                        if wl not in candidates[normalized]:
                            candidates[normalized][wl] = concept_id
    finally:
        cursor.close()

    total_candidates = sum(len(d) for d in candidates.values())
    _log(f"[Pass 2]  {total_candidates:,}  {len(candidates)} ")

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

        word_list = list(word_dict.keys())
        filt = {
            "word": {"$in": word_list},
            "pos": {"$nin": _REDIRECT_POS},
        }

        cursor = raw_col.find(filt, no_cursor_timeout=True, batch_size=5_000)
        batch: list = []
        inserted = 0

        try:
            for doc in cursor:
                doc.pop("_id", None)
                doc["_openlex_refine_pass"] = 2
                # 嵌入 concept_id，使下游无需目标语 concept_map 也能关联概念
                cid = word_dict.get(doc.get("word", "").lower(), "")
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

        results[lang_id] = inserted
        if inserted > 0:
            _log(f"[Pass 2] [{lang_id.upper()}]  {inserted:,} ")

    return results


def _ensure_refine_indexes(refine_col) -> None:
    """Pass 2 /  word.lower()  """
    refine_col.create_index("word", background=True)
    refine_col.create_index("pos", background=True)
    refine_col.create_index("_openlex_refine_pass", background=True)

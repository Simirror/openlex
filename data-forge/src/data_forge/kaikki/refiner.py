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
    log=None,
) -> dict[str, int]:
    """
    Pass 2:  kaikki_refine_eng  Pass 1  translations 
             active_langs  raw   refine 

     eng Wiktionary  translations  
    Pass 2   eng  refine   -> 

    Returns:
        {lang_id: }
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    _log("[Pass 2]  kaikki_refine_eng translations...")

    #  lang_id -> {word_form_lower}
    candidates: dict[str, set[str]] = {lang: set() for lang in active_langs if lang != "eng"}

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
    cursor = eng_refine_col.find(
        {"translations": {"$exists": True, "$ne": []}},
        {"translations": 1, "_id": 0},
        no_cursor_timeout=True,
        batch_size=2_000,
    )
    try:
        for doc in cursor:
            for trans in doc.get("translations", []):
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

                if word.lower() not in already_in_refine.get(normalized, set()):
                    candidates[normalized].add(word.lower())
    finally:
        cursor.close()

    total_candidates = sum(len(s) for s in candidates.values())
    _log(f"[Pass 2]  {total_candidates:,}  {len(candidates)} ")

    results: dict[str, int] = {}

    for lang_id, word_set in candidates.items():
        if not word_set:
            results[lang_id] = 0
            continue

        raw_col = raw_cols.get(lang_id)
        refine_col = refine_cols.get(lang_id)
        if not raw_col or not refine_col:
            results[lang_id] = 0
            continue

        word_list = list(word_set)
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

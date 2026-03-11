"""
Kaikki scored 层后处理：词形规范化 + 缺失数据填充

两阶段处理，对 kaikki_scored_{lang_id} 执行原地 (in-place) 更新：

  Phase 1 - 规范化 + 去重 (normalize_and_dedup):
    1. 剥离前缀冠词 ("the child" → "child"，"l'enfant" → "enfant")
    2. 同一 concept_id 组内，规范化后词形重复的文档：
       保留 richness score 更高的，删除冗余的

  Phase 2a - 日语假名读音 (extract_jpn_readings):
    从已有 forms 数据的日语文档提取 hiragana/katakana 读音，
    写入 _openlex_reading 字段（word_extractor 会将其存入 words.romanization）

  Phase 2b - 数据填充 (enrich_sounds_from_raw):
    1. 批量查询 kaikki_raw_{lang_id}，为合成桩 (synthetic stub) 或
       sounds=[] 的文档补全 sounds/forms 字段
    2. 日语: 顺带从补全的 forms 中提取假名读音

公开 API:
    normalize_word(word, lang_id) -> str
    enrich_lang(scored_col, raw_col, lang_id, log) -> dict

预留扩展接口 (Tatoeba):
    enrich_sounds_from_raw 中预留了 TODO(tatoeba) 注释，
    未来可在此叠加例句数据，无需修改整体结构。
"""
import csv
from collections import defaultdict
from pathlib import Path

# ── 1. 前缀冠词映射 ────────────────────────────────────────────────────────────

# 各语言需要剥离的前缀冠词集合（小写匹配）
_ARTICLES_BY_LANG: dict[str, frozenset[str]] = {
    "eng": frozenset({"the", "a", "an"}),
    "fra": frozenset({"le", "la", "les", "un", "une", "des", "du"}),
    "spa": frozenset({"el", "la", "los", "las", "un", "una", "unos", "unas"}),
    "por": frozenset({"o", "a", "os", "as", "um", "uma"}),
    "deu": frozenset({"der", "die", "das", "ein", "eine"}),
    "ita": frozenset({"il", "lo", "la", "gli", "i", "le", "un", "uno", "una"}),
    "nld": frozenset({"de", "het", "een"}),
    "swe": frozenset({"en", "ett"}),
    "nor": frozenset({"en", "ei", "et"}),
    "cat": frozenset({"el", "la", "els", "les", "un", "una"}),
}


def normalize_word(word: str, lang_id: str) -> str:
    """
    剥离词形的前缀冠词，返回规范化词形。

    处理两类格式：
      1. 空格分隔: "the child" → "child"，"le chat" → "chat"
      2. 法语缩写: "l'enfant" → "enfant"，"l'eau" → "eau"

    若无可识别的冠词前缀，原样返回。
    """
    # 法语 l' 缩写（无空格，直接截断）
    if lang_id == "fra":
        wl = word.lower()
        for prefix in ("l\u2019", "l'"):      # l' (直引号) 和 l' (弯引号)
            if wl.startswith(prefix):
                stripped = word[len(prefix):]
                if stripped:
                    return stripped

    articles = _ARTICLES_BY_LANG.get(lang_id)
    if not articles:
        return word

    parts = word.split(None, 1)  # 按第一个空白符切割
    if len(parts) == 2 and parts[0].lower() in articles:
        return parts[1]

    return word


# ── 2. 文档丰富度评分 ──────────────────────────────────────────────────────────

def _richness_score(doc: dict) -> int:
    """
    对文档的数据完整度进行评分（分数越高越好）。
    用于同一词形出现重复时，决定保留哪一条。

    评分维度：
      - 有 IPA: +10
      - 有音频 URL: +10
      - sounds 数量: +1/条
      - 有 forms 数据: +2
      - 非合成桩 (真实 Kaikki 词条): +5
      - Pass 1 文档（CRM 直接命中）: +3
    """
    score = 0
    sounds = doc.get("sounds") or []
    if any("ipa" in s for s in sounds):
        score += 10
    if any(s.get("mp3_url") or s.get("ogg_url") for s in sounds):
        score += 10
    score += len(sounds)
    if doc.get("forms"):
        score += 2
    if not doc.get("_openlex_synthetic"):
        score += 5
    if doc.get("_openlex_refine_pass") == 1:
        score += 3
    return score


# ── 3. Phase 1: 词形规范化 + 去重 ─────────────────────────────────────────────

def normalize_and_dedup(scored_col, lang_id: str, log=None) -> dict:
    """
    Phase 1: 批量规范化词形并删除因规范化产生的组内重复词条。

    处理流程:
      1. 全量加载 scored 集合（7000 条以内内存完全可承受）
      2. 按 _openlex_concept_id 分组
      3. 对每组内每个词形做 normalize_word
      4. 若规范化后出现重复 → 保留 richness 更高的文档，删除其余

    更新策略:
      - update_one: 更新 word 字段（词形规范化）
      - delete_many: 批量删除组内重复
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    # 全量加载，投影仅取评分和分组所需字段
    all_docs = list(scored_col.find(
        {},
        {
            "_id": 1, "word": 1, "_openlex_concept_id": 1,
            "_openlex_synthetic": 1, "_openlex_refine_pass": 1,
            "sounds": 1, "forms": 1,
        },
    ))
    _log(f"[Normalize] 加载 {len(all_docs)} 条文档")

    # 按 concept_id 分组
    groups: dict[str, list[dict]] = defaultdict(list)
    for doc in all_docs:
        cid = doc.get("_openlex_concept_id")
        if cid:
            groups[cid].append(doc)

    # norm_lower → (richness, doc) 用于组内最优选取
    updates: dict = {}       # _id → new_word（需要更新 word 字段的文档）
    deletes: set = set()     # 需要删除的 _id 集合

    for cid, docs in groups.items():
        best: dict[str, tuple[int, dict]] = {}   # norm_lower → (score, doc)

        for doc in docs:
            orig = doc.get("word", "")
            norm = normalize_word(orig, lang_id)
            norm_lower = norm.lower()
            richness = _richness_score(doc)

            if norm_lower in best:
                existing_richness, existing_doc = best[norm_lower]
                if richness > existing_richness:
                    # 当前文档更好 → 删除旧文档（同时撤销旧文档的 update 请求）
                    deletes.add(existing_doc["_id"])
                    updates.pop(existing_doc["_id"], None)
                    best[norm_lower] = (richness, doc)
                    if norm != orig:
                        updates[doc["_id"]] = norm
                else:
                    # 旧文档更好 → 删除当前文档
                    deletes.add(doc["_id"])
                    updates.pop(doc["_id"], None)
            else:
                best[norm_lower] = (richness, doc)
                if norm != orig:
                    updates[doc["_id"]] = norm

    # 执行更新（word 规范化）：跳过已标记为删除的文档
    for doc_id, new_word in updates.items():
        if doc_id not in deletes:
            scored_col.update_one(
                {"_id": doc_id},
                {"$set": {"word": new_word, "_openlex_word_normalized": True}},
            )

    # 批量删除组内重复
    if deletes:
        scored_col.delete_many({"_id": {"$in": list(deletes)}})

    stats = {
        "normalized_count": len([i for i in updates if i not in deletes]),
        "deleted_duplicates": len(deletes),
    }
    _log(
        f"[Normalize] 规范化 {stats['normalized_count']} 条，"
        f"删除重复 {stats['deleted_duplicates']} 条"
    )
    return stats


# ── 4. Phase 2a: 日语假名读音提取 ─────────────────────────────────────────────

def _extract_jpn_reading(forms: list, sounds: list) -> str | None:
    """
    从 Kaikki 日语词条的 forms / sounds 字段提取假名读音。

    优先级: hiragana > katakana > romanization（Hepburn）

    Wiktextract 日语 forms 字段格式示例:
      {"form": "こども", "tags": ["hiragana"]}
      {"form": "コドモ", "tags": ["katakana"]}
      {"form": "kodomo", "tags": ["romanization", "Hepburn"]}
    """
    hiragana = katakana = romaji = None

    for form in forms:
        tags = set(form.get("tags") or [])
        f = form.get("form", "").strip()
        if not f:
            continue
        if "hiragana" in tags and hiragana is None:
            hiragana = f
        elif "katakana" in tags and katakana is None:
            katakana = f
        elif "romanization" in tags and romaji is None:
            romaji = f

    if hiragana:
        return hiragana
    if katakana:
        return katakana

    # sounds 中有时也会携带 Hepburn romanization
    for s in sounds:
        if "romanization" in s:
            r = s["romanization"].strip()
            if r:
                return r

    return romaji


def extract_jpn_readings(scored_col, log=None) -> dict:
    """
    日语专项 Phase 2a: 为已有 forms 数据的文档提取假名读音。

    仅处理 scored 文档自身已有 forms 字段但尚未注入 _openlex_reading 的情况。
    enrich_sounds_from_raw 会在此之后再处理 forms 缺失的文档。
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    docs = list(scored_col.find(
        {
            "forms": {"$exists": True, "$not": {"$size": 0}},
            "_openlex_reading": {"$exists": False},
        },
        {"_id": 1, "forms": 1, "sounds": 1},
    ))

    if not docs:
        _log("[JPN] 所有文档已有假名读音，或 forms 为空")
        return {"jpn_readings_added": 0}

    updated = 0
    for doc in docs:
        reading = _extract_jpn_reading(
            doc.get("forms") or [], doc.get("sounds") or []
        )
        if reading:
            scored_col.update_one(
                {"_id": doc["_id"]},
                {"$set": {"_openlex_reading": reading}},
            )
            updated += 1

    _log(f"[JPN] 从已有 forms 提取假名读音: {updated} 条")
    return {"jpn_readings_added": updated}


# ── 5. Phase 2b: 从 raw 批量补全 sounds/forms ─────────────────────────────────

def enrich_sounds_from_raw(scored_col, raw_col, lang_id: str, log=None) -> dict:
    """
    Phase 2b: 为 sounds=[] 或合成桩文档批量补全来自 kaikki_raw 的数据。

    批量策略：
      1. 收集所有待填充词形 → 一次 $in 查询 → 逐词更新（避免 N+1）
      2. 同一词形在 raw 中有多条记录时，取 richness score 最高的
      3. 日语: 同时提取假名读音写入 _openlex_reading

    TODO(tatoeba): 未来 Tatoeba 接入后，可在此追加例句数据补全逻辑，
                   在 update_many 的 $set 中加入 _openlex_examples 字段。
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    # 找出需要填充的文档（合成桩 + sounds 为空）
    needs_enrich = list(scored_col.find(
        {"$or": [
            {"_openlex_synthetic": True},
            {"sounds": {"$in": [None, []]}},
        ]},
        {"_id": 1, "word": 1},
    ))

    if not needs_enrich:
        _log("[Enrich] 所有文档 sounds 完整，无需填充")
        return {"sounds_enriched": 0, "raw_hits": 0}

    _log(f"[Enrich] {len(needs_enrich)} 条文档需要填充 sounds")

    # 词形 → scored _id 列表映射
    word_to_ids: dict[str, list] = defaultdict(list)
    for doc in needs_enrich:
        w = doc.get("word")
        if w:
            word_to_ids[w].append(doc["_id"])

    # 一次批量查询 raw（$in）
    raw_by_word: dict[str, dict] = {}
    cursor = raw_col.find(
        {"word": {"$in": list(word_to_ids.keys())}},
        {"word": 1, "sounds": 1, "forms": 1, "_id": 0},
        no_cursor_timeout=True,
        batch_size=5_000,
    )
    try:
        for rdoc in cursor:
            w = rdoc.get("word", "")
            if w not in raw_by_word or _richness_score(rdoc) > _richness_score(raw_by_word[w]):
                raw_by_word[w] = rdoc
    finally:
        cursor.close()

    _log(f"[Enrich] raw 命中 {len(raw_by_word)} / {len(word_to_ids)} 个词形")

    enriched = 0
    for word, ids in word_to_ids.items():
        rdoc = raw_by_word.get(word)
        if not rdoc:
            continue

        set_fields: dict = {}
        raw_sounds = rdoc.get("sounds") or []
        raw_forms = rdoc.get("forms") or []

        if raw_sounds:
            set_fields["sounds"] = raw_sounds
        if raw_forms:
            set_fields["forms"] = raw_forms

        if not set_fields:
            continue

        # 日语: 从补全的 forms 中顺带提取假名读音
        if lang_id == "jpn" and raw_forms:
            reading = _extract_jpn_reading(raw_forms, raw_sounds)
            if reading:
                set_fields["_openlex_reading"] = reading

        scored_col.update_many({"_id": {"$in": ids}}, {"$set": set_fields})
        enriched += len(ids)

    _log(f"[Enrich] 填充完成: {enriched} 条文档已更新")
    return {"sounds_enriched": enriched, "raw_hits": len(raw_by_word)}


# ── 6. 主入口 ────────────────────────────────────────────────────────────────

def enrich_lang(scored_col, raw_col, lang_id: str, log=None) -> dict:
    """
    对单个语言的 kaikki_scored_{lang_id} 执行全量后处理。

    Phase 1  → normalize_and_dedup:   剥离冠词 + 去重
    Phase 2a → extract_jpn_readings:  日语假名（仅 jpn）
    Phase 2b → enrich_sounds_from_raw: 从 raw 补全缺失数据
    """
    stats: dict = {"lang_id": lang_id}

    # Phase 1
    p1 = normalize_and_dedup(scored_col, lang_id, log=log)
    stats.update(p1)

    # Phase 2a: 日语专项（先处理已有 forms 的文档）
    if lang_id == "jpn":
        jpn_stats = extract_jpn_readings(scored_col, log=log)
        stats.update(jpn_stats)

    # Phase 2b: 从 raw 补全缺失数据（同时再处理无 forms 的日语文档）
    p2 = enrich_sounds_from_raw(scored_col, raw_col, lang_id, log=log)
    stats.update(p2)

    return stats

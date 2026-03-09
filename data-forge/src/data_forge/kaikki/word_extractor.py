"""
Kaikki → PG 词汇提取纯逻辑。无 Dagster 依赖，可独立单测。

公开 API:
    _ZHO_LANG_IDS           : frozenset[str]
    to_simplified(text)     -> str | None
    extract_sounds(sounds, lang_id) -> (ipa, romanization, audio_url)
    gen_id(*args)           -> int
    flush_batches(session, batches)
    load_concept_map(session, lang_id, log=None) -> dict
    extract_lang_words(lang_id, lang_conf, source_col, session, concept_map, log=None) -> dict
"""
import hashlib
from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert
from pydantic import ValidationError

from openlex_core.models_pg import (
    Concept, Word, WordSense, ConceptDefinition,
    ExampleSentence, SentenceWordLink, UnresolvedAlignment, ConcepticonRawMapping,
    WordInflection,
)
from openlex_core.models_pydantic import (
    WordSchema, WordSenseSchema, ConceptDefinitionSchema,
    ExampleSentenceSchema, SentenceWordLinkSchema, UnresolvedAlignmentSchema,
    WordInflectionSchema,
)
from data_forge.transformers.concepticon_mapping_seeder import (
    _build_iso3_to_file_map, _parse_mapping_file,
)

# 需要特殊处理发音字段的中文系语言集合
_ZHO_LANG_IDS: frozenset[str] = frozenset({"zho", "cmn", "yue", "wuu"})

# 模块加载时扫描一次 TSV 文件并缓存，无需每次调用重建
_ISO3_TO_MAPPING_FILE: dict = _build_iso3_to_file_map()

try:
    import opencc as _opencc
    _T2S = _opencc.OpenCC("t2s")
except ImportError:
    _T2S = None


def to_simplified(text: str | None) -> str | None:
    """繁体中文转简体，非中文或 None 原样返回。"""
    if text and _T2S:
        return _T2S.convert(text)
    return text


def extract_sounds(
    sounds: list, lang_id: str
) -> tuple[str | None, str | None, str | None]:
    """
    从 Kaikki sounds 数组提取 (ipa, romanization, audio_url)。

    中文系语言:
      ipa          = Sinological-IPA (宽式音标)
      romanization = Standard-Chinese Pinyin (普通话拼音)
    其他语言:
      ipa          = 首个 ipa 字段值
    audio_url:
      优先 mp3_url > ogg_url，忽略仅为文件名的 audio 字段。
    """
    ipa_val = romanization_val = audio_url = None
    is_chinese = lang_id in _ZHO_LANG_IDS

    for s in sounds:
        if "audio" in s and audio_url is None:
            audio_url = s.get("mp3_url") or s.get("ogg_url")
        tags = set(s.get("tags", []))
        if is_chinese:
            if (
                ipa_val is None
                and "ipa" in s
                and "Standard-Chinese" in tags
                and "Sinological-IPA" in tags
            ):
                ipa_val = s["ipa"]
            if (
                romanization_val is None
                and "zh_pron" in s
                and "Pinyin" in tags
                and "Standard-Chinese" in tags
            ):
                zh_pron = s["zh_pron"]
                if zh_pron and zh_pron[0].islower():
                    romanization_val = zh_pron
        else:
            if ipa_val is None and "ipa" in s:
                ipa_val = s.get("ipa")

    return ipa_val, romanization_val, audio_url


def gen_id(*args) -> int:
    """MD5 确定性 i64 主键，跨进程、跨机器绝对稳定。"""
    s = "_".join(map(str, args)).encode("utf-8")
    return int(hashlib.md5(s).hexdigest()[:15], 16) & ((1 << 63) - 1)


def flush_batches(session: Session, batches: dict) -> None:
    """按表依赖顺序批量 upsert，执行后清空各 batch list。"""
    write_order = [
        (Word,                "words",       ["lang_id", "lemma", "pos"]),
        (WordSense,           "senses",      ["word_id", "concept_id"]),
        (ConceptDefinition,   "defs",        ["id"]),
        (ExampleSentence,     "sentences",   ["id"]),
        (SentenceWordLink,    "links",       ["sentence_id", "word_id", "span_start"]),
        (WordInflection,      "inflections", None),   # autoincrement PK，无冲突索引
        (UnresolvedAlignment, "dlq",         ["concept_id", "lang_id", "failed_word_form"]),
    ]
    for ModelClass, key, index_elements in write_order:
        data = batches.get(key, [])
        if data:
            stmt = pg_insert(ModelClass).values(data)
            if index_elements:
                stmt = stmt.on_conflict_do_nothing(index_elements=index_elements)
            else:
                stmt = stmt.on_conflict_do_nothing()
            session.execute(stmt)
            data.clear()
    session.commit()


def load_concept_map(session: Session, lang_id: str, log=None) -> dict:
    """
    加载 word_form.lower() → concept_id 映射。

    优先从 PG concepticon_raw_mappings 读取（按 priority asc 排序，高优先级覆盖低）；
    DB 为空时自动从官方 Concepticon TSV 内联加载（自愈兜底）。
    """
    mappings = (
        session.query(ConcepticonRawMapping)
        .filter(ConcepticonRawMapping.lang_id == lang_id)
        .order_by(ConcepticonRawMapping.priority.asc())
        .all()
    )
    if mappings:
        return {m.word_form.lower(): m.concept_id for m in mappings}

    tsv_path = _ISO3_TO_MAPPING_FILE.get(lang_id)
    if tsv_path:
        if log:
            log.warning(
                f"⚠️ [{lang_id.upper()}] DB 无概念映射，从 TSV 内联加载 ({tsv_path.name})。"
                f"建议先执行 seed_concepticon_mappings_to_pg 以提升性能。"
            )
        existing_ids = {row[0] for row in session.query(Concept.id).all()}
        raw_entries = _parse_mapping_file(tsv_path, lang_id)
        return {
            e["word_form"].lower(): e["concept_id"]
            for e in raw_entries
            if e["concept_id"] in existing_ids
        }

    if log:
        log.warning(f"⚠️ [{lang_id.upper()}] 无官方 Concepticon mapping 且 DB 无数据。")
    return {}


def extract_lang_words(
    lang_id: str,
    lang_conf: dict,
    source_col,
    session: Session,
    concept_map: dict,
    log=None,
) -> dict:
    """
    从单个语言的 MongoDB 集合提取词汇、释义、例句，批量写入 PG。

    关键设计:
    - concept_map 驱动 $in 过滤，跳过绝大多数无关文档（理论提速 400x+）
    - 每 5000 条 flush 一次，防止内存积压
    - ValidationError 自动踢入 DLQ，主流程不中断

    Returns:
        {"lang_id": str, "inserted_words": int, "total_docs": int}
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    _REDIRECT_POS = ["soft-redirect", "redirect"]
    query_forms = list(concept_map.keys())
    concept_filter: dict = {
        "word": {"$in": query_forms},
        "pos": {"$nin": _REDIRECT_POS},
    }
    kaikki_codes = lang_conf.get("kaikki_lang_codes", [])
    if kaikki_codes:
        concept_filter["lang_code"] = {"$in": kaikki_codes}

    total_docs = source_col.count_documents(concept_filter)
    cursor = source_col.find(concept_filter, no_cursor_timeout=True, batch_size=5000)
    inserted_words = 0
    batches: dict = {
        "words": [], "senses": [], "defs": [],
        "sentences": [], "links": [], "inflections": [], "dlq": [],
    }

    try:
        for idx, doc in enumerate(cursor):
            lemma = doc.get("word")
            word_pos = doc.get("pos")
            if not lemma or not word_pos:
                continue

            matched_concept_id = concept_map.get(lemma.lower())
            if not matched_concept_id:
                continue

            if lang_id in _ZHO_LANG_IDS:
                lemma = to_simplified(lemma) or lemma

            try:
                ipa, romanization, audio_url = extract_sounds(doc.get("sounds", []), lang_id)
                word_id = gen_id(lang_id, lemma, word_pos)
                word_hash = doc.get("_openlex_etl_hash", "unknown")

                # 词源/类别/标签 -> traits JSON
                traits: dict | None = None
                etymology = doc.get("etymology_text")
                categories = [c.get("name") for c in doc.get("categories", []) if c.get("name")]
                top_tags = doc.get("tags", [])
                if etymology or categories or top_tags:
                    traits = {}
                    if etymology:
                        traits["etymology"] = etymology[:500]
                    if categories:
                        traits["categories"] = categories[:20]
                    if top_tags:
                        traits["tags"] = top_tags[:30]

                valid_word = WordSchema.model_validate({
                    "id": word_id, "lang_id": lang_id, "lemma": lemma,
                    "pos": word_pos[:50],
                    "ipa": ipa[:255] if ipa else None,
                    "romanization": romanization[:255] if romanization else None,
                    "audio_url": audio_url[:1000] if audio_url else None,
                    "traits": traits,
                    "source_name": "Kaikki", "source_reference": word_hash,
                })
                batches["words"].append(valid_word.model_dump())

                # forms -> WordInflection
                for form_entry in doc.get("forms", []):
                    form_str = form_entry.get("form") or form_entry.get("word")
                    if not form_str or form_str == lemma:
                        continue
                    form_tags = form_entry.get("tags", [])
                    try:
                        valid_infl = WordInflectionSchema.model_validate({
                            "word_id": word_id,
                            "inflected_form": form_str[:255],
                            "ud_features": {"tags": form_tags} if form_tags else {},
                            "source_reference": word_hash,
                        })
                        batches["inflections"].append(valid_infl.model_dump())
                    except Exception:
                        pass

                sense_id = gen_id("sense", word_id, matched_concept_id)
                valid_sense = WordSenseSchema.model_validate({
                    "id": sense_id, "word_id": word_id,
                    "concept_id": matched_concept_id, "is_primary": True,
                })
                batches["senses"].append(valid_sense.model_dump())

                for s in doc.get("senses", []):
                    for g in s.get("glosses", []):
                        if not g:
                            continue
                        def_id = gen_id("def", sense_id, g[:50])
                        def_text = to_simplified(g) if lang_id in _ZHO_LANG_IDS else g
                        valid_def = ConceptDefinitionSchema.model_validate({
                            "id": def_id, "word_sense_id": sense_id, "lang_id": lang_id,
                            "definition_text": def_text, "source_reference": word_hash,
                        })
                        batches["defs"].append(valid_def.model_dump())

                    for ex in s.get("examples", []):
                        text = ex.get("text")
                        if not text:
                            continue
                        sentence_id = gen_id("sent", lang_id, text[:50])
                        valid_sent = ExampleSentenceSchema.model_validate({
                            "id": sentence_id, "lang_id": lang_id, "text": text,
                            "translation_text": ex.get("english"),
                            "source_reference": word_hash,
                        })
                        batches["sentences"].append(valid_sent.model_dump())

                        # 字符级 span 定位：精确匹配 > 大小写不敏感 > 回落首位
                        char_pos = text.find(lemma)
                        if char_pos == -1:
                            char_pos = text.lower().find(lemma.lower())
                        span_start = char_pos if char_pos != -1 else 0
                        span_end = (char_pos + len(lemma)) if char_pos != -1 else len(lemma)
                        valid_link = SentenceWordLinkSchema.model_validate({
                            "sentence_id": sentence_id, "word_id": word_id,
                            "span_start": span_start, "span_end": span_end,
                        })
                        batches["links"].append(valid_link.model_dump())

                inserted_words += 1

            except ValidationError:
                batches["dlq"].append(
                    UnresolvedAlignmentSchema.model_validate({
                        "concept_id": matched_concept_id, "lang_id": lang_id,
                        "failed_word_form": lemma, "gloss": lemma,
                        "source_reference": doc.get("_openlex_etl_hash", "unknown"),
                    }).model_dump()
                )

            if sum(len(v) for v in batches.values()) >= 5000:
                flush_batches(session, batches)
                _log(f"⏳ [{lang_id.upper()}] 深度抽取中... {idx}/{total_docs}")

        flush_batches(session, batches)

    finally:
        cursor.close()

    return {"lang_id": lang_id, "inserted_words": inserted_words, "total_docs": total_docs}

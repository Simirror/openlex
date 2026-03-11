"""
Kaikki 跨语言网络评分与补全纯逻辑。无 Dagster 依赖，可独立单测。

Step 1: 从 PG word_senses 建立概念 → 覆盖语言集矩阵
Step 2: 扫描 kaikki translations 扩充覆盖矩阵
Step 3: 计算 cross_lingual_coverage 并写入 PG
Step 4: Backfill 跨语言补全（缺失词条从翻译网络反向导入）

公开 API:
    build_coverage_from_pg(session, active_lang_ids) -> dict
    expand_coverage_from_kaikki(coverage, active_langs, all_concept_maps, db, active_lang_ids, log=None)
    compute_and_save_scores(coverage, session, active_lang_ids) -> (scores, avg_score, fully_covered)
    backfill_missing_langs(coverage, active_langs, all_concept_maps, db, engine, active_lang_ids, log=None) -> dict
"""
from collections import defaultdict
from sqlalchemy.orm import Session
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from pydantic import ValidationError

from openlex_core.models_pg import Concept, Word, WordSense, ConceptDefinition
from openlex_core.models_pydantic import WordSchema, WordSenseSchema, ConceptDefinitionSchema
from data_forge.kaikki.word_extractor import (
    extract_sounds, to_simplified, gen_id, _ZHO_LANG_IDS,
)
from data_forge.kaikki.translation_miner import normalize_iso_to_active

try:
    from langcode_turner import langcode_turner as _lct
except ImportError:
    _lct = None


def _iso3_from_code(raw_code: str, active_lang_ids: set[str]) -> str | None:
    """将 kaikki translations 中任意语言代码归一化为活跃 ISO 639-3 lang_id。"""
    if not _lct or not raw_code:
        return None
    try:
        iso3 = _lct(raw_code).iso_639_3
    except Exception:
        return None
    return normalize_iso_to_active(iso3, active_lang_ids)


def build_coverage_from_pg(
    session: Session, active_lang_ids: set[str]
) -> dict[str, set[str]]:
    """
    Step 1: 从 PG word_senses 构建 concept_id → {lang_id} 初始覆盖矩阵。
    仅统计 active_lang_ids 中激活的语言。
    """
    coverage: dict[str, set[str]] = defaultdict(set)
    stmt = (
        select(WordSense.concept_id, Word.lang_id)
        .join(Word, Word.id == WordSense.word_id)
        .where(WordSense.concept_id.isnot(None))
    )
    for concept_id, lang_id in session.execute(stmt):
        if lang_id in active_lang_ids:
            coverage[concept_id].add(lang_id)
    return coverage


def expand_coverage_from_kaikki(
    coverage: dict[str, set[str]],
    active_langs: list[dict],
    all_concept_maps: dict[str, dict],
    db,
    active_lang_ids: set[str],
    log=None,
) -> None:
    """
    Step 2: 扫描所有活跃语言的 kaikki translations，扩充覆盖矩阵（原地修改）。
    不需要 DB session，只读 MongoDB。
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    for lang_conf in active_langs:
        lang_id = lang_conf["lang_id"]
        concept_map = all_concept_maps.get(lang_id, {})
        if not concept_map:
            continue

        kaikki_codes = lang_conf.get("kaikki_lang_codes", [])
        col = db[f"kaikki_raw_{lang_id}"]
        trans_filter: dict = {
            "word": {"$in": list(concept_map.keys())},
            "translations": {"$exists": True, "$ne": []},
        }
        if kaikki_codes:
            trans_filter["lang_code"] = {"$in": kaikki_codes}

        cursor = col.find(trans_filter, {"word": 1, "translations": 1}, batch_size=2000)
        try:
            for doc in cursor:
                # concept_map 现返回 list[str]，一词可对应多个概念
                concept_ids = concept_map.get(doc.get("word", "").lower()) or []
                if not concept_ids:
                    continue
                for trans in doc.get("translations", []):
                    raw_code = trans.get("code") or trans.get("lang")
                    active_id = _iso3_from_code(raw_code, active_lang_ids)
                    if active_id:
                        for concept_id in concept_ids:
                            coverage[concept_id].add(active_id)
        finally:
            cursor.close()

        _log(f"  [{lang_id.upper()}] translations 扫描完成。")


def compute_and_save_scores(
    coverage: dict[str, set[str]],
    session: Session,
    active_lang_ids: set[str],
) -> tuple[dict, float, int]:
    """
    Step 3: 为所有 Concept 计算 cross_lingual_coverage = covered/total，写入 PG。

    Returns:
        (scores dict, avg_score float, fully_covered_count int)
    """
    total_active = len(active_lang_ids)
    concepts = session.query(Concept).all()
    scores: dict[str, float] = {}

    for concept in concepts:
        covered = len(coverage.get(concept.id, set()) & active_lang_ids)
        score = covered / total_active if total_active > 0 else 0.0
        concept.cross_lingual_coverage = score
        scores[concept.id] = score

    session.commit()

    avg_score = sum(scores.values()) / len(scores) if scores else 0.0
    fully_covered = sum(1 for s in scores.values() if s >= 1.0)
    return scores, avg_score, fully_covered


def backfill_missing_langs(
    coverage: dict[str, set[str]],
    active_langs: list[dict],
    all_concept_maps: dict[str, dict],
    db,
    engine,
    active_lang_ids: set[str],
    log=None,
) -> dict[str, int]:
    """
    Step 4: 跨语言补全（Backfill）。

    对覆盖率 < 1.0 的概念，从其他语言的 kaikki translations 中找到缺失语言的词形候选，
    若候选词形存在于目标语言的 kaikki_raw 中，则导入为 source_name='CrossLingual'。

    🚀 性能优化：将每个目标语言的所有候选词形合并为一次 MongoDB $in 批量查询，
    替代原来的 N×M 次 find_one 调用。

    Returns:
        backfill_stats: {lang_id → 补全词条数}
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    backfill_stats: dict[str, int] = defaultdict(int)

    # 建立每个活跃语言的缺失概念集
    missing: dict[str, set[str]] = defaultdict(set)
    for concept_id, covered_langs in coverage.items():
        for lang_id in active_lang_ids:
            if lang_id not in covered_langs:
                missing[lang_id].add(concept_id)

    _log("  缺失分布: " + " | ".join(f"{l}={len(c)}" for l, c in missing.items()))

    with Session(engine) as session:
        for target_lang_conf in active_langs:
            target_lang = target_lang_conf["lang_id"]
            missing_concepts = missing.get(target_lang, set())
            if not missing_concepts:
                continue

            target_col = db[f"kaikki_raw_{target_lang}"]
            target_kaikki_codes = target_lang_conf.get("kaikki_lang_codes", [])

            # 从其他语言的 translations 收集目标语言词形候选
            candidates: dict[str, set[str]] = defaultdict(set)  # concept_id → {word_form}

            for src_lang_conf in active_langs:
                if src_lang_conf["lang_id"] == target_lang:
                    continue
                src_lang = src_lang_conf["lang_id"]
                src_concept_map = all_concept_maps.get(src_lang, {})
                if not src_concept_map:
                    continue

                src_kaikki_codes = src_lang_conf.get("kaikki_lang_codes", [])
                flt: dict = {
                    "word": {"$in": list(src_concept_map.keys())},
                    "translations": {"$exists": True, "$ne": []},
                }
                if src_kaikki_codes:
                    flt["lang_code"] = {"$in": src_kaikki_codes}

                cursor = db[f"kaikki_raw_{src_lang}"].find(
                    flt, {"word": 1, "translations": 1}, batch_size=2000
                )
                try:
                    for doc in cursor:
                        # concept_map 返回 list[str]，取全部匹配概念
                        concept_ids_here = src_concept_map.get(doc.get("word", "").lower()) or []
                        matched_missing = [cid for cid in concept_ids_here if cid in missing_concepts]
                        if not matched_missing:
                            continue
                        for trans in doc.get("translations", []):
                            raw_code = trans.get("code") or trans.get("lang")
                            if _iso3_from_code(raw_code, active_lang_ids) == target_lang:
                                wf = trans.get("word", "").strip()
                                if wf:
                                    for concept_id in matched_missing:
                                        candidates[concept_id].add(wf)
                finally:
                    cursor.close()

            if not candidates:
                continue

            # 🚀 批量查询：合并所有候选词形为一次 $in 查询，替代 N×M 次 find_one
            all_forms = {wf for forms in candidates.values() for wf in forms}
            batch_q: dict = {
                "word": {"$in": list(all_forms)},
                "pos": {"$nin": ["soft-redirect", "redirect"]},
            }
            if target_kaikki_codes:
                batch_q["lang_code"] = {"$in": target_kaikki_codes}

            # word_form → 首个匹配文档（保留 first-match）
            form_to_doc: dict[str, dict] = {}
            for doc in target_col.find(batch_q):
                wf = doc.get("word", "")
                if wf not in form_to_doc:
                    form_to_doc[wf] = doc

            # 处理候选词形，构建写入批次
            words_batch: list = []
            senses_batch: list = []
            defs_batch: list = []

            for concept_id, word_forms in candidates.items():
                for wf in word_forms:
                    doc = form_to_doc.get(wf)
                    if not doc:
                        continue

                    word_pos = doc.get("pos", "noun")
                    lemma = wf
                    if target_lang in _ZHO_LANG_IDS:
                        lemma = to_simplified(lemma) or lemma

                    ipa, romanization, audio_url = extract_sounds(
                        doc.get("sounds", []), target_lang
                    )
                    word_id = gen_id(target_lang, lemma, word_pos)
                    word_hash = doc.get("_openlex_etl_hash", "crosslingual")

                    try:
                        valid_word = WordSchema.model_validate({
                            "id": word_id, "lang_id": target_lang, "lemma": lemma,
                            "pos": word_pos[:50],
                            "ipa": ipa[:255] if ipa else None,
                            "romanization": romanization[:255] if romanization else None,
                            "audio_url": audio_url[:1000] if audio_url else None,
                            "source_name": "CrossLingual",
                            "source_reference": word_hash,
                        })
                    except ValidationError:
                        continue

                    sense_id = gen_id("sense", word_id, concept_id)
                    try:
                        valid_sense = WordSenseSchema.model_validate({
                            "id": sense_id, "word_id": word_id,
                            "concept_id": concept_id, "is_primary": True,
                        })
                    except ValidationError:
                        continue

                    words_batch.append(valid_word.model_dump())
                    senses_batch.append(valid_sense.model_dump())

                    for s in doc.get("senses", []):
                        for g in s.get("glosses", []):
                            if not g:
                                continue
                            def_text = to_simplified(g) if target_lang in _ZHO_LANG_IDS else g
                            def_id = gen_id("def", sense_id, g[:50])
                            try:
                                valid_def = ConceptDefinitionSchema.model_validate({
                                    "id": def_id, "word_sense_id": sense_id,
                                    "lang_id": target_lang, "definition_text": def_text,
                                    "source_name": "CrossLingual",
                                    "source_reference": word_hash,
                                })
                                defs_batch.append(valid_def.model_dump())
                            except ValidationError:
                                continue

                    backfill_stats[target_lang] += 1

            # 批量写入 PG
            if words_batch:
                session.execute(
                    pg_insert(Word).values(words_batch)
                    .on_conflict_do_nothing(index_elements=["lang_id", "lemma", "pos"])
                )
            if senses_batch:
                session.execute(
                    pg_insert(WordSense).values(senses_batch)
                    .on_conflict_do_nothing(index_elements=["word_id", "concept_id"])
                )
            if defs_batch:
                session.execute(
                    pg_insert(ConceptDefinition).values(defs_batch)
                    .on_conflict_do_nothing(index_elements=["id"])
                )
            session.commit()
            _log(f"  [{target_lang.upper()}] Backfill: {backfill_stats.get(target_lang, 0)} 条词条导入")

    return dict(backfill_stats)

"""
OpenLex v3.2 - Cross-Lingual Network Scorer (跨语言网络权重引擎)

核心思想：
  每个 Concept（如 APPLE）在多个语言的 Kaikki 词条中都有翻译数组（translations）。
  把这些翻译关系看作一张多语言图：节点是语言，边是"该概念在两种语言间的互译关系"。
  图越密（即概念被越多活跃语言覆盖），说明该词的跨语言性越强，权重越高。

输出：
  concepts.cross_lingual_coverage = covered_active_langs / total_active_langs ∈ [0.0, 1.0]

补全机制 (Backfill)：
  若活跃语言 L 对概念 C 无任何覆盖，则从其他已覆盖语言的 kaikki translations 中
  查找 L 的对应词形，若该词形存在于 kaikki_raw_L 集合中，则导入为
  source_name='CrossLingual' 的词条，作为网络密度补全。

依赖顺序：
  mongo_to_pg_words → compute_cross_lingual_scores
"""

from collections import defaultdict
from sqlalchemy.orm import Session
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue
from pydantic import ValidationError

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
from data_forge.transformers.mongo_to_pg_words import (
    load_language_concept_map, _extract_sounds, _to_simplified, _ZHO_LANG_IDS, gen_id
)
from data_forge.transformers.mine_kaikki_translations_to_pg import _normalize_iso_to_active
from openlex_core.models_pg import Concept, Word, WordSense, ConceptDefinition
from openlex_core.models_pydantic import WordSchema, WordSenseSchema, ConceptDefinitionSchema

try:
    from langcode_turner import langcode_turner as _lct
except ImportError:
    _lct = None


def _iso3_from_code(raw_code: str, active_lang_ids: set[str]) -> str | None:
    """将 kaikki translations 中的任意语言代码归一化为活跃 ISO 639-3 lang_id."""
    if not _lct or not raw_code:
        return None
    try:
        iso3 = _lct(raw_code).iso_639_3
    except Exception:
        return None
    return _normalize_iso_to_active(iso3, active_lang_ids)


@asset(
    group_name="transformers",
    description=(
        "构建跨语言翻译网络，计算每个概念的 cross_lingual_coverage 得分。"
        "网络越密（概念被越多活跃语言覆盖）得分越高。"
        "同时执行跨语言补全：基于翻译网络为缺失覆盖的语言导入词条。"
    ),
    deps=["mongo_to_pg_words"],
)
def compute_cross_lingual_scores(
    context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource
) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    active_lang_ids = {l["lang_id"] for l in active_langs}
    total_active = len(active_lang_ids)
    db = mongo.get_db()
    engine = pg.get_engine()

    # ──────────────────────────────────────────────────────────────────
    # STEP 1: 从 PG word_senses 建立概念 → 已覆盖语言集合
    # ──────────────────────────────────────────────────────────────────
    context.log.info("📡 Step 1: 从 PG word_senses 构建初始覆盖矩阵...")
    coverage: dict[str, set[str]] = defaultdict(set)  # concept_id → {lang_id, ...}

    with Session(engine) as session:
        stmt = (
            select(WordSense.concept_id, Word.lang_id)
            .join(Word, Word.id == WordSense.word_id)
            .where(WordSense.concept_id.isnot(None))
        )
        for concept_id, lang_id in session.execute(stmt):
            coverage[concept_id].add(lang_id)

    context.log.info(f"  PG 中已有覆盖的概念数: {len(coverage)}")

    # ──────────────────────────────────────────────────────────────────
    # STEP 2: 扫描所有活跃语言的 kaikki translations，扩充覆盖矩阵
    # ──────────────────────────────────────────────────────────────────
    context.log.info("🌐 Step 2: 扫描 kaikki translations 扩充跨语言网络...")

    with Session(engine) as session:
        for lang_conf in active_langs:
            lang_id = lang_conf["lang_id"]
            concept_map = load_language_concept_map(session, lang_id)
            if not concept_map:
                continue

            kaikki_lang_codes = lang_conf.get("kaikki_lang_codes", [])
            col = db[f"kaikki_raw_{lang_id}"]
            query_forms = list(concept_map.keys())

            trans_filter: dict = {
                "word": {"$in": query_forms},
                "translations": {"$exists": True, "$ne": []},
            }
            if kaikki_lang_codes:
                trans_filter["lang_code"] = {"$in": kaikki_lang_codes}

            cursor = col.find(trans_filter, {"word": 1, "translations": 1}, batch_size=2000)
            try:
                for doc in cursor:
                    lemma_lower = doc.get("word", "").lower()
                    concept_id = concept_map.get(lemma_lower)
                    if not concept_id:
                        continue
                    for trans in doc.get("translations", []):
                        raw_code = trans.get("code") or trans.get("lang")
                        active_id = _iso3_from_code(raw_code, active_lang_ids)
                        if active_id:
                            coverage[concept_id].add(active_id)
            finally:
                cursor.close()

            context.log.info(f"  [{lang_id.upper()}] translations 扫描完成。")

    # ──────────────────────────────────────────────────────────────────
    # STEP 3: 计算得分并批量更新 PG
    # ──────────────────────────────────────────────────────────────────
    context.log.info("📊 Step 3: 计算 cross_lingual_coverage 并写入 PG...")

    with Session(engine) as session:
        concepts = session.query(Concept).all()
        scores: dict = {}
        for concept in concepts:
            covered_active = len(coverage.get(concept.id, set()) & active_lang_ids)
            score = covered_active / total_active if total_active > 0 else 0.0
            concept.cross_lingual_coverage = score
            scores[concept.id] = score
        session.commit()
    avg_score = sum(scores.values()) / len(scores) if scores else 0.0
    fully_covered = sum(1 for s in scores.values() if s and s >= 1.0)
    context.log.info(
        f"  ✅ 更新 {len(scores)} 个概念 | 平均覆盖率: {avg_score:.2%} | 全覆盖: {fully_covered}"
    )

    # ──────────────────────────────────────────────────────────────────
    # STEP 4: 跨语言补全 (Backfill)
    # 对覆盖率 < 1.0 的概念，从 translations 网络找到缺失语言的词形，
    # 若该词形存在于对应语言的 kaikki_raw 中，则导入为 source_name='CrossLingual'
    # ──────────────────────────────────────────────────────────────────
    context.log.info("🔧 Step 4: 跨语言补全 (Backfill from translation network)...")
    backfill_stats: dict[str, int] = defaultdict(int)

    with Session(engine) as session:
        # 找出每个活跃语言缺失哪些概念
        missing: dict[str, set[str]] = defaultdict(set)  # lang_id → {concept_id, ...}
        for concept_id, covered_langs in coverage.items():
            for lang_id in active_lang_ids:
                if lang_id not in covered_langs:
                    missing[lang_id].add(concept_id)

        context.log.info(
            "  缺失分布: " + " | ".join(
                f"{lang}={len(cids)}" for lang, cids in missing.items()
            )
        )

        for target_lang_conf in active_langs:
            target_lang = target_lang_conf["lang_id"]
            missing_concepts = missing.get(target_lang, set())
            if not missing_concepts:
                continue

            target_col = db[f"kaikki_raw_{target_lang}"]
            target_kaikki_codes = target_lang_conf.get("kaikki_lang_codes", [])
            target_concept_map = load_language_concept_map(session, target_lang)

            # 反向查找：从其他语言的 translations 中收集目标语言的词形候选
            # candidate: concept_id → {word_form, ...}
            candidates: dict[str, set[str]] = defaultdict(set)

            for src_lang_conf in active_langs:
                if src_lang_conf["lang_id"] == target_lang:
                    continue
                src_lang = src_lang_conf["lang_id"]
                src_col = db[f"kaikki_raw_{src_lang}"]
                src_concept_map = load_language_concept_map(session, src_lang)
                if not src_concept_map:
                    continue

                src_query_forms = list(src_concept_map.keys())
                src_kaikki_codes = src_lang_conf.get("kaikki_lang_codes", [])
                flt: dict = {
                    "word": {"$in": src_query_forms},
                    "translations": {"$exists": True, "$ne": []},
                }
                if src_kaikki_codes:
                    flt["lang_code"] = {"$in": src_kaikki_codes}

                cursor = src_col.find(flt, {"word": 1, "translations": 1}, batch_size=2000)
                try:
                    for doc in cursor:
                        src_lemma_lower = doc.get("word", "").lower()
                        concept_id = src_concept_map.get(src_lemma_lower)
                        if not concept_id or concept_id not in missing_concepts:
                            continue
                        for trans in doc.get("translations", []):
                            raw_code = trans.get("code") or trans.get("lang")
                            active_id = _iso3_from_code(raw_code, active_lang_ids)
                            if active_id == target_lang:
                                word_form = trans.get("word", "").strip()
                                if word_form:
                                    candidates[concept_id].add(word_form)
                finally:
                    cursor.close()

            # 对每个候选词形，验证它在目标语言 kaikki 中是否存在
            batches: dict[str, list] = {"words": [], "senses": [], "defs": []}
            for concept_id, word_forms in candidates.items():
                for wf in word_forms:
                    wf_query = {"word": wf, "pos": {"$nin": ["soft-redirect", "redirect"]}}
                    if target_kaikki_codes:
                        wf_query["lang_code"] = {"$in": target_kaikki_codes}
                    doc = target_col.find_one(wf_query)
                    if not doc:
                        continue

                    pos = doc.get("pos", "noun")
                    lemma = wf
                    if target_lang in _ZHO_LANG_IDS:
                        lemma = _to_simplified(lemma) or lemma

                    ipa, romanization, audio_url = _extract_sounds(doc.get("sounds", []), target_lang)
                    word_id = gen_id(target_lang, lemma, pos)
                    try:
                        valid_word = WordSchema.model_validate({
                            "id": word_id, "lang_id": target_lang, "lemma": lemma,
                            "pos": pos[:50],
                            "ipa": ipa[:255] if ipa else None,
                            "romanization": romanization[:255] if romanization else None,
                            "audio_url": audio_url[:1000] if audio_url else None,
                            "source_name": "CrossLingual",
                            "source_reference": doc.get("_openlex_etl_hash"),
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

                    batches["words"].append(valid_word.model_dump())
                    batches["senses"].append(valid_sense.model_dump())

                    # 释义
                    word_hash = doc.get("_openlex_etl_hash", "crosslingual")
                    for s in doc.get("senses", []):
                        for g in s.get("glosses", []):
                            if not g:
                                continue
                            def_text = _to_simplified(g) if target_lang in _ZHO_LANG_IDS else g
                            def_id = gen_id("def", sense_id, g[:50])
                            try:
                                valid_def = ConceptDefinitionSchema.model_validate({
                                    "id": def_id, "word_sense_id": sense_id,
                                    "lang_id": target_lang, "definition_text": def_text,
                                    "source_name": "CrossLingual", "source_reference": word_hash,
                                })
                                batches["defs"].append(valid_def.model_dump())
                            except ValidationError:
                                continue

                    backfill_stats[target_lang] += 1

            # 写入 PG
            if batches["words"]:
                session.execute(
                    pg_insert(Word).values(batches["words"])
                    .on_conflict_do_nothing(index_elements=["lang_id", "lemma", "pos"])
                )
            if batches["senses"]:
                session.execute(
                    pg_insert(WordSense).values(batches["senses"])
                    .on_conflict_do_nothing(index_elements=["word_id", "concept_id"])
                )
            if batches["defs"]:
                session.execute(
                    pg_insert(ConceptDefinition).values(batches["defs"])
                    .on_conflict_do_nothing(index_elements=["id"])
                )
            session.commit()

        context.log.info(f"  Backfill 完成: {dict(backfill_stats)}")

    return MaterializeResult(
        metadata={
            "total_concepts": len(scores),
            "avg_cross_lingual_coverage": MetadataValue.float(avg_score),
            "fully_covered_concepts": fully_covered,
            "backfill_by_lang": MetadataValue.json(dict(backfill_stats)),
        }
    )

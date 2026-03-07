"""
Concepticon 概念层三阶段 Dagster 资产流水线

  Phase A  concepticon_master_concepts:
      解析 concepticon.tsv，写入 PG master_concepts + Meilisearch 索引

  Phase B  concepticon_lang_seed:
      解析 map-*.tsv 语言映射文件，写入 concepticon_raw_mappings 暂存表
      (不依赖 words 表，可独立于 kaikki 流水线运行)

  Phase C  concepticon_kaikki_alignment:
      精确匹配 concepticon_raw_mappings 与 kaikki words 表
      命中  concept_word_links
      未命中  unresolved_alignments (DLQ)
"""

import csv
from pathlib import Path
from typing import Optional

from dagster import asset, AssetExecutionContext
from sqlalchemy import text, table, column, bindparam
from sqlalchemy.dialects.postgresql import insert

from langcode_turner import langcode_turner

from data_forge.core_config import settings
from data_forge.db import get_pg_engine
from data_forge.meili import get_meili_client

# ---------------------------------------------------------------------------
# 路径常量 (基于模块文件位置，绝对可靠)
# 文件路径: openlex/data_forge/data_forge/plugins/concepts/assets_seed.py
# parents[4] = openlex/ (workspace root)
# ---------------------------------------------------------------------------
_WORKSPACE_ROOT = Path(__file__).parents[4]
CONCEPTICON_DIR  = _WORKSPACE_ROOT / "concepticon-data"
CONCEPTICON_TSV  = CONCEPTICON_DIR / "concepticondata" / "concepticon.tsv"
MAPPINGS_DIR     = CONCEPTICON_DIR / "mappings"

# ---------------------------------------------------------------------------
# 本体类型  Universal Dependencies POS 映射
# ---------------------------------------------------------------------------
ONTOLOGY_TO_POS: dict[str, str] = {
    "Person/Thing":   "NOUN",
    "Action/Process": "VERB",
    "Property":       "ADJ",
    "Number":         "NUM",
    "Classifier":     "NOUN",
    "Other":          "X",
}

BATCH_SIZE = 1000

# ---------------------------------------------------------------------------
# SQLAlchemy 轻量表代理 (避免反射开销)
# ---------------------------------------------------------------------------
_master_concepts_t = table(
    "master_concepts",
    column("concept_id"),
    column("concepticon_id"),
    column("gloss"),
    column("semantic_field"),
    column("ontological_category"),
    column("universal_pos"),
    column("definition"),
)

_raw_mappings_t = table(
    "concepticon_raw_mappings",
    column("concept_id"),
    column("lang_id"),
    column("word_form"),
    column("priority"),
)

_concept_word_links_t = table(
    "concept_word_links",
    column("concept_id"),
    column("word_id"),
    column("confidence_score"),
    column("aligned_by"),
)

_unresolved_t = table(
    "unresolved_alignments",
    column("concept_id"),
    column("lang_id"),
    column("gloss"),
    column("best_score"),
)

# ---------------------------------------------------------------------------
# 工具函数
# ---------------------------------------------------------------------------

def _build_iso3_to_mapping_path(mappings_dir: Path) -> dict[str, Path]:
    """
    扫描 mappings/ 目录，通过 langcode_turner 将 ISO 639-1 文件名
    转换为 ISO 639-3，建立 {iso3: filepath} 索引。
    """
    index: dict[str, Path] = {}
    for f in sorted(mappings_dir.glob("map-*.tsv")):
        iso1 = f.stem[4:]  # 去掉 "map-" 前缀，得到如 "de", "et", "zh"
        try:
            iso3 = langcode_turner(iso1).to_iso_639_3()
            index[iso3] = f
        except Exception:
            pass  # 无法识别的代码静默跳过
    return index


def _get_all_target_iso3() -> list[str]:
    """从 forge_config.yaml 推不所有目标语言 ISO 639-3（去重保序）"""
    return settings.plugins.universal.get_all_target_iso3()


# ===========================================================================
# Phase A: 骨架加载
# ===========================================================================

@asset(
    group_name="knowledge_graph",
    description="A. 解析 concepticon.tsv  写入 PG master_concepts + Meilisearch 索引",
)
def concepticon_master_concepts(
    context: AssetExecutionContext,
    pg_warehouse_schema: str,
) -> dict:
    if not CONCEPTICON_TSV.exists():
        raise FileNotFoundError(
            f"找不到 Concepticon 数据文件，请确认 Git Submodule 已初始化: {CONCEPTICON_TSV}"
        )

    pg_engine = get_pg_engine()
    meili    = get_meili_client()

    pg_records:   list[dict] = []
    meili_docs:   list[dict] = []
    skipped_deprecated = 0

    context.log.info(f"正在读取 Concepticon 骨架: {CONCEPTICON_TSV}")

    with open(CONCEPTICON_TSV, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f, delimiter="\t")
        for row in reader:
            # 跳过已废弃概念 (REPLACEMENT_ID 非空)
            if (row.get("REPLACEMENT_ID") or "").strip():
                skipped_deprecated += 1
                continue

            concept_id   = f"CICON_{row['ID']}"
            gloss        = row["GLOSS"].strip()
            onto_cat     = (row.get("ONTOLOGICAL_CATEGORY") or "").strip()
            universal_pos = ONTOLOGY_TO_POS.get(onto_cat, "X")
            definition   = (row.get("DEFINITION") or "").strip() or None
            sem_field    = (row.get("SEMANTICFIELD") or "").strip() or None

            pg_records.append({
                "concept_id":          concept_id,
                "concepticon_id":      int(row["ID"]),
                "gloss":               gloss,
                "semantic_field":      sem_field,
                "ontological_category": onto_cat or None,
                "universal_pos":       universal_pos,
                "definition":          definition,
            })

            meili_docs.append({
                "id":           concept_id,
                "gloss":        gloss,
                "semantic_field": sem_field or "",
                "definition":   definition or "",
                "universal_pos": universal_pos,
            })

    context.log.info(
        f"读取完毕：有效概念 {len(pg_records)} 条，跳过废弃 {skipped_deprecated} 条"
    )

    # --- 写入 PostgreSQL ---
    with pg_engine.begin() as conn:
        for i in range(0, len(pg_records), BATCH_SIZE):
            batch = pg_records[i : i + BATCH_SIZE]
            stmt = insert(_master_concepts_t).values(batch)
            conn.execute(
                stmt.on_conflict_do_update(
                    index_elements=["concept_id"],
                    set_={
                        "gloss":               stmt.excluded.gloss,
                        "semantic_field":      stmt.excluded.semantic_field,
                        "ontological_category": stmt.excluded.ontological_category,
                        "universal_pos":       stmt.excluded.universal_pos,
                        "definition":          stmt.excluded.definition,
                    },
                )
            )
    context.log.info("PostgreSQL master_concepts 写入完毕。")

    # --- 写入 Meilisearch ---
    meili_index = meili.index("concepts")
    for i in range(0, len(meili_docs), BATCH_SIZE):
        meili_index.add_documents(meili_docs[i : i + BATCH_SIZE])
    meili_index.update_searchable_attributes(["gloss", "definition", "semantic_field"])
    context.log.info("Meilisearch concepts 索引写入完毕。")

    return {"loaded": len(pg_records), "deprecated_skipped": skipped_deprecated}


# ===========================================================================
# Phase B: 语言映射暂存
# ===========================================================================

@asset(
    group_name="knowledge_graph",
    description="B. 解析 map-*.tsv  写入 concepticon_raw_mappings 暂存表（不依赖 words）",
)
def concepticon_lang_seed(
    context: AssetExecutionContext,
    concepticon_master_concepts: dict,
) -> dict:
    if not MAPPINGS_DIR.exists():
        raise FileNotFoundError(f"找不到 Concepticon mappings 目录: {MAPPINGS_DIR}")

    pg_engine    = get_pg_engine()
    iso3_to_path = _build_iso3_to_mapping_path(MAPPINGS_DIR)
    target_langs = _get_all_target_iso3()
    stats: dict[str, int] = {}

    context.log.info(f"目标语言: {target_langs}")
    context.log.info(f"可用 mapping 文件: {list(iso3_to_path.keys())}")

    for iso3 in target_langs:
        mapping_path = iso3_to_path.get(iso3)
        if not mapping_path:
            context.log.warning(f"未找到 {iso3.upper()} 的 Concepticon mapping 文件，跳过。")
            continue

        context.log.info(f"正在解析 {iso3.upper()} 映射文件: {mapping_path.name}")

        records: list[dict] = []
        with open(mapping_path, encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f, delimiter="\t")
            for row in reader:
                # GLOSS 列格式: "CONCEPT_GLOSS///word_form"
                gloss_raw = row.get("GLOSS", "")
                if "///" not in gloss_raw:
                    continue

                _, word_form = gloss_raw.split("///", 1)
                word_form = word_form.strip()
                if not word_form:
                    continue

                try:
                    priority = int(row.get("PRIORITY", "1") or "1")
                except ValueError:
                    priority = 1

                records.append({
                    "concept_id": f"CICON_{row['ID'].strip()}",
                    "lang_id":    iso3,
                    "word_form":  word_form,
                    "priority":   priority,
                })

        # 批量 Upsert 到暂存表
        with pg_engine.begin() as conn:
            for i in range(0, len(records), BATCH_SIZE):
                batch = records[i : i + BATCH_SIZE]
                stmt = insert(_raw_mappings_t).values(batch)
                conn.execute(
                    stmt.on_conflict_do_update(
                        index_elements=["concept_id", "lang_id", "word_form"],
                        set_={"priority": stmt.excluded.priority},
                    )
                )

        stats[iso3] = len(records)
        context.log.info(f"{iso3.upper()}: 写入 {len(records)} 条原始映射记录。")

    return stats


# ===========================================================================
# Phase C: Kaikki 精确对齐
# ===========================================================================

@asset(
    group_name="knowledge_graph",
    description="C. 精确匹配 concepticon_raw_mappings  words  concept_word_links / DLQ",
)
def concepticon_kaikki_alignment(
    context: AssetExecutionContext,
    concepticon_lang_seed: dict,
    kaikki_pg_warehouse: dict,
) -> dict:
    pg_engine    = get_pg_engine()
    target_langs = _get_all_target_iso3()
    total_linked     = 0
    total_unresolved = 0

    for iso3 in target_langs:
        if iso3 not in concepticon_lang_seed or concepticon_lang_seed[iso3] == 0:
            context.log.info(f"{iso3.upper()}: 暂存表无数据，跳过对齐。")
            continue

        context.log.info(f"正在对齐 {iso3.upper()} 概念...")

        # ------------------------------------------------------------------
        # Step 1: 将该语言所有词汇 lemma  word_id 加载到内存 (O(1) 查找)
        # ------------------------------------------------------------------
        word_cache: dict[str, int] = {}
        with pg_engine.connect() as conn:
            rows = conn.execute(
                text("SELECT id, lemma FROM words WHERE lang_id = :lang_id"),
                {"lang_id": iso3},
            )
            for row in rows:
                word_cache[row.lemma.lower()] = row.id

        context.log.info(f"{iso3.upper()} 词汇缓存建立完毕，共 {len(word_cache)} 条。")

        if not word_cache:
            context.log.warning(f"{iso3.upper()} words 表为空！请先运行 kaikki_pg_warehouse。")
            continue

        # ------------------------------------------------------------------
        # Step 2: 读取该语言的所有暂存映射（按 concept_id, priority DESC 排序）
        # ------------------------------------------------------------------
        with pg_engine.connect() as conn:
            raw_rows = conn.execute(
                text(
                    "SELECT concept_id, word_form, priority "
                    "FROM concepticon_raw_mappings "
                    "WHERE lang_id = :lang_id "
                    "ORDER BY concept_id, priority DESC"
                ),
                {"lang_id": iso3},
            ).fetchall()

        context.log.info(f"{iso3.upper()}: 待对齐原始映射 {len(raw_rows)} 条。")

        # ------------------------------------------------------------------
        # Step 3: 精确匹配：每个 concept_id 取优先级最高的命中词形
        # ------------------------------------------------------------------
        linked_per_concept: dict[str, tuple[int, float]] = {}  # concept_id  (word_id, confidence)
        all_concept_ids: set[str] = set()

        for row in raw_rows:
            cid = row.concept_id
            all_concept_ids.add(cid)

            # 已找到更高优先级的匹配，跳过低优先级候选
            if cid in linked_per_concept:
                continue

            word_form_lower = row.word_form.lower()
            if word_form_lower in word_cache:
                confidence = min(row.priority / 10.0, 1.0)
                linked_per_concept[cid] = (word_cache[word_form_lower], confidence)

        unresolved_ids = all_concept_ids - set(linked_per_concept.keys())

        # ------------------------------------------------------------------
        # Step 4: 批量写入 concept_word_links
        # ------------------------------------------------------------------
        link_records = [
            {
                "concept_id":       cid,
                "word_id":          word_id,
                "confidence_score": confidence,
                "aligned_by":       "concepticon_mapping",
            }
            for cid, (word_id, confidence) in linked_per_concept.items()
        ]

        if link_records:
            with pg_engine.begin() as conn:
                for i in range(0, len(link_records), BATCH_SIZE):
                    batch = link_records[i : i + BATCH_SIZE]
                    stmt = insert(_concept_word_links_t).values(batch)
                    conn.execute(
                        stmt.on_conflict_do_update(
                            index_elements=["concept_id", "word_id"],
                            set_={"confidence_score": stmt.excluded.confidence_score},
                        )
                    )

        # ------------------------------------------------------------------
        # Step 5: 未命中的概念写入 DLQ (unresolved_alignments)
        # ------------------------------------------------------------------
        if unresolved_ids:
            ids_list = list(unresolved_ids)
            with pg_engine.connect() as conn:
                gloss_rows = conn.execute(
                    text("SELECT concept_id, gloss FROM master_concepts "
                         "WHERE concept_id IN :ids").bindparams(
                        bindparam("ids", expanding=True)
                    ),
                    {"ids": ids_list},
                )
                gloss_map = {r.concept_id: r.gloss for r in gloss_rows}

            unresolved_records = [
                {"concept_id": cid, "lang_id": iso3, "gloss": gloss_map.get(cid, ""), "best_score": None}
                for cid in unresolved_ids
                if gloss_map.get(cid)
            ]

            if unresolved_records:
                with pg_engine.begin() as conn:
                    for i in range(0, len(unresolved_records), BATCH_SIZE):
                        batch = unresolved_records[i : i + BATCH_SIZE]
                        stmt = insert(_unresolved_t).values(batch)
                        conn.execute(
                            stmt.on_conflict_do_update(
                                index_elements=["concept_id", "lang_id"],
                                set_={"best_score": stmt.excluded.best_score},
                            )
                        )

        total_linked     += len(link_records)
        total_unresolved += len(unresolved_ids)

        context.log.info(
            f"{iso3.upper()}: 成功对齐 {len(link_records)} 条，"
            f"进入 DLQ {len(unresolved_ids)} 条 "
            f"(覆蓋率: {len(link_records)/max(len(all_concept_ids),1)*100:.1f}%)"
        )

    context.log.info(
        f"全部对齐完成！总命中: {total_linked} 条，总 DLQ: {total_unresolved} 条。"
    )
    return {"total_linked": total_linked, "total_unresolved": total_unresolved}


# ===========================================================================
# Phase D: Meilisearch 模糊补全
# ===========================================================================

@asset(
    group_name="knowledge_graph",
    description=(
        "D. 从 DLQ unresolved_alignments 取出未命中条目，"
        "经由 Meilisearch 模糊语形搜索进行二次补全对齐"
    ),
)
def concepticon_meili_gapfill(
    context: AssetExecutionContext,
    concepticon_kaikki_alignment: dict,
    kaikki_meili_word_index: dict,
) -> dict:
    """
    Phase D: Meilisearch 模糊补全

    对每个 DLQ 条目，在 Meilisearch words_{iso3} 索引中模糊搜索题目候选词形，
    ranking score >= SCORE_THRESHOLD 则讪判为匹配，写入 concept_word_links，并从 DLQ 删除。
    """
    SCORE_THRESHOLD = 0.7

    pg_engine = get_pg_engine()
    meili = get_meili_client()
    total_resolved = 0
    total_still_unresolved = 0

    for iso3 in _get_all_target_iso3():
        # 如果该语言 Meilisearch 索引为空，跳过
        if kaikki_meili_word_index.get(iso3, 0) == 0:
            context.log.info(f"{iso3.upper()}: Meilisearch 索引为空，跳过模糊补全。")
            continue

        # 读取 DLQ 中该语言未解决项，并关联候选词形
        with pg_engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT ua.concept_id, ua.lang_id, ua.gloss, "
                    "array_agg(DISTINCT rm.word_form) AS word_forms "
                    "FROM unresolved_alignments ua "
                    "JOIN concepticon_raw_mappings rm "
                    "    ON rm.concept_id = ua.concept_id AND rm.lang_id = ua.lang_id "
                    "WHERE ua.lang_id = :lang_id "
                    "GROUP BY ua.concept_id, ua.lang_id, ua.gloss "
                    "ORDER BY ua.concept_id"
                ),
                {"lang_id": iso3},
            ).fetchall()

        if not rows:
            context.log.info(f"{iso3.upper()}: DLQ 为空，无需模糊补全。")
            continue

        context.log.info(f"{iso3.upper()}: 待模糊补全 {len(rows)} 个概念...")

        meili_index = meili.index(f"words_{iso3}")
        link_records: list[dict] = []
        still_unresolved: list[dict] = []

        for row in rows:
            best_word_id: int | None = None
            best_score: float = 0.0

            for word_form in (row.word_forms or []):
                try:
                    result = meili_index.search(
                        word_form,
                        {
                            "limit": 1,
                            "showRankingScore": True,
                            "attributesToRetrieve": ["id", "lemma"],
                        },
                    )
                    hits = result.get("hits", [])
                    if hits:
                        score = hits[0].get("_rankingScore", 0.0)
                        if score > best_score:
                            best_score = score
                            best_word_id = hits[0]["id"]
                except Exception as exc:
                    context.log.warning(f"Meilisearch 查询失败 [{word_form}]: {exc}")

            if best_word_id is not None and best_score >= SCORE_THRESHOLD:
                link_records.append(
                    {
                        "concept_id":       row.concept_id,
                        "word_id":          best_word_id,
                        "confidence_score": round(best_score, 4),
                        "aligned_by":       "meilisearch_bot",
                    }
                )
            else:
                still_unresolved.append(
                    {
                        "concept_id": row.concept_id,
                        "lang_id":    iso3,
                        "best_score": round(best_score, 4) if best_score > 0 else None,
                    }
                )

        # 写入成功匹配的条目  
        if link_records:
            with pg_engine.begin() as conn:
                for i in range(0, len(link_records), 500):
                    batch = link_records[i : i + 500]
                    stmt = insert(_concept_word_links_t).values(batch)
                    conn.execute(
                        stmt.on_conflict_do_update(
                            index_elements=["concept_id", "word_id"],
                            set_={
                                "confidence_score": stmt.excluded.confidence_score,
                                "aligned_by":       stmt.excluded.aligned_by,
                            },
                        )
                    )

            # 从 DLQ 删除已解决条目
            resolved_cids = [r["concept_id"] for r in link_records]
            with pg_engine.begin() as conn:
                conn.execute(
                    text(
                        "DELETE FROM unresolved_alignments "
                        "WHERE concept_id = ANY(:ids) AND lang_id = :lang_id"
                    ),
                    {"ids": resolved_cids, "lang_id": iso3},
                )

        # 更新仍未解决条目的 best_score
        if still_unresolved:
            with pg_engine.begin() as conn:
                for item in still_unresolved:
                    conn.execute(
                        text(
                            "UPDATE unresolved_alignments "
                            "SET best_score = :score "
                            "WHERE concept_id = :cid AND lang_id = :lang"
                        ),
                        {"score": item["best_score"], "cid": item["concept_id"], "lang": iso3},
                    )

        total_resolved         += len(link_records)
        total_still_unresolved += len(still_unresolved)
        coverage = len(link_records) / max(len(rows), 1) * 100
        context.log.info(
            f"{iso3.upper()}: 模糊补全成功 {len(link_records)} 条 "
            f"(覆盖率 +{coverage:.1f}%)，"
            f"仍剩余 {len(still_unresolved)} 条在 DLQ。"
        )

    context.log.info(
        f"Meilisearch 模糊补全完成！总解决 {total_resolved} 条，总剩余 DLQ {total_still_unresolved} 条。"
    )
    return {"resolved": total_resolved, "still_unresolved": total_still_unresolved}
"""
OpenLex v3.2 - Kaikki raw -> refine  (@asset )
 kaikki_to_mongo  raw    refine  

refine  Pass 1 + Pass 2:
  Pass 1: word in concept_map.keys()  raw   kaikki_refine_{lang_id}
  Pass 2:  eng  translations   raw  refine 
"""
from sqlalchemy.orm import Session
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
from data_forge.kaikki.word_extractor import load_concept_map, load_concept_pos_map
from data_forge.kaikki.refiner import build_pass1, build_pass2_from_eng


@asset(
    group_name="transformers",
    description=(
        "refine : "
        "Pass 1 concept_map  raw  refine; "
        "Pass 2  eng translations  refine"
    ),
    deps=["kaikki_to_mongo", "seed_concepticon_mappings_to_pg"],
)
def kaikki_refine_layer(
    context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource
) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    db = mongo.get_db()
    engine = pg.get_engine()

    active_lang_ids: set[str] = {lc["lang_id"] for lc in active_langs}

    # Pass 1 (+1b):
    pass1_stats: dict[str, int] = {}
    eng_concept_map: dict = {}  # 保留英文 concept_map 供 Pass 2 使用
    with Session(engine) as session:
        concept_pos_map = load_concept_pos_map(session)  # concept_id → universal_pos
        for lang_conf in active_langs:
            lang_id = lang_conf["lang_id"]
            concept_map = load_concept_map(session, lang_id, log=context.log)
            if lang_id == "eng":
                eng_concept_map = concept_map  # 英文映射留存，供 Pass 2 嵌入 concept_id
            if not concept_map:
                context.log.warning(
                    f"[{lang_id.upper()}] concept_map 为空，跳过 Pass 1，"
                    f"请先执行 seed_concepticon_mappings_to_pg"
                )
                pass1_stats[lang_id] = 0
                continue

            raw_col = db[f"kaikki_raw_{lang_id}"]
            refine_col = db[f"kaikki_refine_{lang_id}"]

            n = build_pass1(
                raw_col, refine_col, concept_map, lang_conf,
                concept_pos_map=concept_pos_map,
                log=context.log,
            )
            pass1_stats[lang_id] = n
            context.log.info(f"[{lang_id.upper()}] Pass 1+1b 完成: {n:,} 条")

    context.log.info(
        f"Pass 1  ({sum(pass1_stats.values()):,} )，Pass 2..."
    )

    # Pass 2:  eng translations 
    if "eng" not in active_lang_ids:
        context.log.warning("eng  active_langs，Pass 2 。")
        pass2_stats: dict[str, int] = {}
    else:
        eng_refine_col = db["kaikki_refine_eng"]
        raw_cols = {lc["lang_id"]: db[f"kaikki_raw_{lc['lang_id']}"] for lc in active_langs}
        refine_cols = {lc["lang_id"]: db[f"kaikki_refine_{lc['lang_id']}"] for lc in active_langs}
        lang_code_map = {lc["lang_id"]: lc.get("kaikki_lang_codes", []) for lc in active_langs}

        pass2_stats = build_pass2_from_eng(
            eng_refine_col, raw_cols, refine_cols, active_lang_ids,
            eng_concept_map=eng_concept_map,
            lang_code_map=lang_code_map,
            log=context.log,
        )
        total_pass2 = sum(pass2_stats.values())
        context.log.info(f"Pass 2  {total_pass2:,} ")

    return MaterializeResult(
        metadata={
            "pass1_by_lang": MetadataValue.json(pass1_stats),
            "pass2_by_lang": MetadataValue.json(pass2_stats),
            "total_pass1": MetadataValue.int(sum(pass1_stats.values())),
            "total_pass2": MetadataValue.int(sum(pass2_stats.values())),
        }
    )

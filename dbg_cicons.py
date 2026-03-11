"""诊断 CICON_1279 / CICON_984 在各层的状态。"""
import re
from pymongo import MongoClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session
from openlex_core.models_pg import Word, WordSense, Concept, ConcepticonRawMapping
from data_forge.pipeline.config_loader import load_active_sprint_languages

PG_URI = "postgresql+psycopg2://postgres:openlex_pg_password@localhost:5432/openlex_warehouse"
MONGO_URI = "mongodb://root:openlex_lake_password@localhost:27017"

# CICON_1279 = FAT (OBESE) ADJ → 预期西语: gordo, 爱沙尼亚语: paks, 日语: 太った
# CICON_984  = WORK (LABOUR) NOUN → 预期爱沙尼亚语: töö, 日语: 仕事
CAND = {
    "CICON_1279": {"spa": ["gordo", "gorda"], "est": ["paks"], "jpn": ["太った", "肥った", "太い"]},
    "CICON_984":  {"est": ["töö", "tøø"], "jpn": ["仕事", "労働", "作業"]},
}

target_cids = ["CICON_1279", "CICON_984"]
engine = create_engine(PG_URI)
mongo = MongoClient(MONGO_URI)
active_langs = load_active_sprint_languages()
non_eng = [lc["lang_id"] for lc in active_langs if lc["lang_id"] != "eng"]

# map TSV 路径
import csv, pathlib
MAPS_DIR = pathlib.Path("concepticon-data/mappings")

def read_map_file(lang_id: str) -> dict:
    """返回 {cid: [word_form, ...]}"""
    iso1_map = {
        "spa": "es", "est": "et", "jpn": "ja", "fra": "fr",
        "rus": "ru", "zho": "zh", "eng": "en",
    }
    iso1 = iso1_map.get(lang_id)
    if not iso1:
        return {}
    p = MAPS_DIR / f"map-{iso1}.tsv"
    if not p.exists():
        return {}
    result = {}
    with open(p, encoding="utf-8") as f:
        for row in csv.DictReader(f, delimiter="\t"):
            raw_id = row.get("ID", "").strip()
            gloss_field = row.get("GLOSS", "")
            if not raw_id or "///" not in gloss_field:
                continue
            wf = gloss_field.split("///", 1)[1].strip()
            cid_key = f"CICON_{raw_id}"
            result.setdefault(cid_key, []).append(wf)
    return result

with Session(engine) as session:
    for cid in target_cids:
        concept = session.query(Concept).filter(Concept.id == cid).first()
        print(f"\n{'='*60}")
        gloss = concept.gloss if concept else "NOT FOUND"
        upos = getattr(concept, "universal_pos", "?") if concept else "?"
        print(f"概念: {cid} — {gloss}  (pos={upos})")

        mounted_langs_q = session.execute(
            select(Word.lang_id, Word.lemma)
            .join(WordSense, Word.id == WordSense.word_id)
            .where(WordSense.concept_id == cid)
        ).all()
        mounted = {r.lang_id: r.lemma for r in mounted_langs_q}
        missing_langs = [l for l in non_eng if l not in mounted]
        print(f"  PG 挂载: {list(mounted.keys())}   缺失: {missing_langs}")

        for lang_id in missing_langs:
            print(f"\n  ── [{lang_id}] ──")

            # map TSV
            map_data = read_map_file(lang_id)
            map_words = map_data.get(cid, [])
            print(f"    map-{lang_id}.tsv 词形: {map_words}")

            # CRM
            crm = session.query(ConcepticonRawMapping).filter(
                ConcepticonRawMapping.concept_id == cid,
                ConcepticonRawMapping.lang_id == lang_id,
            ).all()
            print(f"    CRM 已入库: {[(r.word_form, r.priority) for r in crm]}")

            # kaikki_raw
            raw_col = mongo["openlex_lake"][f"kaikki_raw_{lang_id}"]
            # 搜索 map 词形 + 候选词
            search_words = list(set(map_words + CAND.get(cid, {}).get(lang_id, [])))
            for wf in search_words:
                cnt = raw_col.count_documents({"word": wf})
                if cnt:
                    doc = raw_col.find_one({"word": wf}, {"word":1,"pos":1,"lang_code":1})
                    print(f"    kaikki_raw_{lang_id}: ✅ '{wf}' (count={cnt}) pos={doc.get('pos')} lang={doc.get('lang_code')}")
                else:
                    print(f"    kaikki_raw_{lang_id}: ❌ '{wf}' 不存在")

            # kaikki_refine
            refine_col = mongo["openlex_lake"][f"kaikki_refine_{lang_id}"]
            for wf in search_words:
                cnt = refine_col.count_documents({"word": wf})
                if cnt:
                    doc = refine_col.find_one({"word": wf})
                    print(f"    kaikki_refine_{lang_id}: ✅ '{wf}' pos={doc.get('pos')} cid={doc.get('_openlex_concept_id')}")

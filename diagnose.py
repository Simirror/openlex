"""
OpenLex v3.2 - 数据链路诊断探针 (Pipeline Diagnostic Probe)
用法: uv run python diagnose.py [词汇] [lang_id]
示例: uv run python diagnose.py 苹果 zho
      uv run python diagnose.py apple eng
"""

import sys
import json
import os
from pymongo import MongoClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from openlex_core.models_pg import Word, WordSense, Concept, ConceptDefinition, ExampleSentence, ConcepticonRawMapping

MONGO_URI = os.environ.get("OPENLEX_MONGO_URI", "mongodb://root:openlex_lake_password@localhost:27017")
PG_URI = os.environ.get("OPENLEX_PG_URI", "postgresql+psycopg2://postgres:openlex_pg_password@localhost:5432/openlex_warehouse")

def hr(title=""):
    width = 70
    if title:
        pad = (width - len(title) - 2) // 2
        print(f"\n{'─' * pad} {title} {'─' * (width - pad - len(title) - 2)}")
    else:
        print("─" * width)

def check_mongo(lemma: str, lang_id: str):
    hr(f"① MongoDB 数据湖 (kaikki_raw_{lang_id})")
    client = MongoClient(MONGO_URI)
    db = client["openlex_lake"]
    col = db[f"kaikki_raw_{lang_id}"]

    # 1a. 集合基本信息
    total = col.count_documents({})
    print(f"  集合文档总数: {total:,}")

    # 1b. 用 lang_codes 过滤（模拟 mongo_to_pg_words 的查询）
    from data_forge.pipeline.config_loader import load_active_sprint_languages
    active = load_active_sprint_languages()
    lang_conf = next((l for l in active if l["lang_id"] == lang_id), None)
    kaikki_lang_codes = lang_conf.get("kaikki_lang_codes", []) if lang_conf else []
    print(f"  kaikki_lang_codes 过滤: {kaikki_lang_codes}")

    # 1c. 构造搜索词（原始词形优先，追加简繁体变体）
    search_terms = [lemma]  # 有序列表，原始词形第一位
    try:
        import opencc
        t2s = opencc.OpenCC("t2s")
        s2t = opencc.OpenCC("s2t")
        for converted in [t2s.convert(lemma), s2t.convert(lemma)]:
            if converted != lemma and converted not in search_terms:
                search_terms.append(converted)
    except ImportError:
        pass

    # 与 mongo_to_pg_words 保持一致：同样排除 soft-redirect
    _REDIRECT_POS = ["soft-redirect", "redirect"]
    from data_forge.transformers.mongo_to_pg_words import _extract_sounds

    found_any = False
    for term in search_terms:
        base_query = {"word": term}
        if kaikki_lang_codes:
            base_query["lang_code"] = {"$in": kaikki_lang_codes}
        docs = list(col.find(base_query))
        for doc in docs:
            pos = doc.get("pos", "")
            is_redirect = pos in _REDIRECT_POS
            marker = "⚠️ (重定向，管道已过滤)" if is_redirect else "✅"
            print(f"\n  {marker} word='{term}', lang_code='{doc.get('lang_code')}', pos='{pos}'")
            sounds = doc.get("sounds", [])
            keys_found = {k for s in sounds for k in s if k not in ("tags", "raw_tags")}
            print(f"     sounds 条数: {len(sounds)}，字段类型: {sorted(keys_found)}")
            if not is_redirect:
                ipa, roman, audio = _extract_sounds(sounds, lang_id)
                print(f"     → IPA: {ipa}")
                print(f"     → romanization: {roman}")
                print(f"     → audio_url: {audio[:80] + '...' if audio and len(audio) > 80 else audio}")
            senses = doc.get("senses", [])
            print(f"     senses 条数: {len(senses)}")
            for i, s in enumerate(senses[:3]):
                glosses = s.get("glosses", [])
                examples = s.get("examples") or []
                print(f"       [{i}] glosses: {glosses[:2]}  examples数: {len(examples)}")
            found_any = True
    if not found_any:
        print(f"\n  ❌ 未找到任何匹配文档 (搜索词: {search_terms})")
        for term in search_terms:
            doc = col.find_one({"word": term})
            if doc:
                print(f"  ⚠️  不加 lang_code 过滤时找到: lang_code='{doc.get('lang_code')}'")
                print(f"     kaikki_lang_codes={kaikki_lang_codes} 未覆盖此 lang_code！")
                break

    client.close()


def check_concepticon_map(lemma: str, lang_id: str):
    hr(f"② Concepticon 映射 (concepticon_raw_mappings)")
    engine = create_engine(PG_URI)
    with Session(engine) as session:
        # 检索 DB 中的映射
        db_rows = session.query(ConcepticonRawMapping).filter(
            ConcepticonRawMapping.lang_id == lang_id,
            ConcepticonRawMapping.word_form.ilike(lemma)
        ).all()
        print(f"  DB 中 '{lemma}' 的映射条数: {len(db_rows)}")
        for r in db_rows:
            print(f"    concept_id={r.concept_id}  priority={r.priority}")

        # TSV fallback 模拟
        from data_forge.transformers.concepticon_mapping_seeder import _build_iso3_to_file_map, _parse_mapping_file
        files = _build_iso3_to_file_map()
        tsv_path = files.get(lang_id)
        if tsv_path:
            entries = _parse_mapping_file(tsv_path, lang_id)
            matches = [e for e in entries if e["word_form"].lower() == lemma.lower()]
            print(f"  TSV 中 '{lemma}' 的匹配条数: {len(matches)}")
            for m in matches:
                print(f"    concept_id={m['concept_id']}")
        else:
            print(f"  ⚠️  无 TSV 文件: {lang_id}")

        # load_language_concept_map 模拟
        from data_forge.transformers.mongo_to_pg_words import load_language_concept_map
        concept_map = load_language_concept_map(session, lang_id)

        # 简繁体都查
        search_terms = {lemma.lower()}
        try:
            import opencc
            t2s = opencc.OpenCC("t2s")
            s2t = opencc.OpenCC("s2t")
            search_terms.add(t2s.convert(lemma).lower())
            search_terms.add(s2t.convert(lemma).lower())
        except ImportError:
            pass

        print(f"\n  concept_map 大小: {len(concept_map)}")
        for term in search_terms:
            cid = concept_map.get(term)
            if cid:
                print(f"  ✅ concept_map['{term}'] = {cid}")
            else:
                print(f"  ❌ concept_map 中未找到 '{term}'")


def check_pg(lemma: str, lang_id: str):
    hr(f"③ PostgreSQL 数仓 (words → word_senses → concept_definitions)")
    engine = create_engine(PG_URI)
    with Session(engine) as session:
        # 简体/繁体都试
        search_terms = {lemma}
        try:
            import opencc
            t2s = opencc.OpenCC("t2s")
            s2t = opencc.OpenCC("s2t")
            search_terms.add(t2s.convert(lemma))
            search_terms.add(s2t.convert(lemma))
        except ImportError:
            pass

        for term in search_terms:
            words = session.query(Word).filter(
                Word.lang_id == lang_id, Word.lemma == term
            ).all()
            if words:
                for w in words:
                    print(f"\n  ✅ Word 找到: id={w.id}, lemma='{w.lemma}', pos='{w.pos}'")
                    print(f"     ipa={w.ipa}")
                    print(f"     romanization={w.romanization}")
                    print(f"     audio_url={w.audio_url[:80] + '...' if w.audio_url and len(w.audio_url) > 80 else w.audio_url}")

                    senses = session.query(WordSense).filter(WordSense.word_id == w.id).all()
                    print(f"     WordSense 条数: {len(senses)}")
                    for s in senses:
                        concept = session.query(Concept).filter(Concept.id == s.concept_id).first()
                        print(f"       sense_id={s.id}, concept={s.concept_id} ({concept.gloss if concept else 'MISSING'})")

                        defs = session.query(ConceptDefinition).filter(
                            ConceptDefinition.word_sense_id == s.id
                        ).all()
                        print(f"       ConceptDefinition 条数: {len(defs)}")
                        for d in defs[:3]:
                            print(f"         [{d.lang_id}] {d.definition_text[:80]}")
                break
        else:
            print(f"  ❌ PG 中未找到 '{search_terms}' (lang={lang_id})")
            total_zho = session.query(Word).filter(Word.lang_id == lang_id).count()
            print(f"  当前 {lang_id} 词汇总数: {total_zho}")


def main():
    args = sys.argv[1:]
    lemma = args[0] if len(args) > 0 else "苹果"
    lang_id = args[1] if len(args) > 1 else "zho"

    print(f"\n🔬 OpenLex 数据链路诊断: '{lemma}' [{lang_id}]")
    hr()

    check_mongo(lemma, lang_id)
    check_concepticon_map(lemma, lang_id)
    check_pg(lemma, lang_id)

    hr()
    print("诊断完成。\n")


if __name__ == "__main__":
    main()

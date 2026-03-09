"""
OpenLex v3.2 - 数据链路诊断探针 (Pipeline Diagnostic Probe)

用法:
  uv run python diagnose.py [词汇] [lang_id]         # 追踪单词全流程
  uv run python diagnose.py --coverage [concept_gloss_or_id]  # 概念语言覆盖矩阵
  uv run python diagnose.py --refine                  # MongoDB refine 层状态

示例:
  uv run python diagnose.py rose fra
  uv run python diagnose.py castle eng
  uv run python diagnose.py --coverage CATTLE
  uv run python diagnose.py --refine
"""

import sys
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


# ─────────────────────────────────────────────────────────────────────────────
# 模式 A: 单词全链路追踪
# ─────────────────────────────────────────────────────────────────────────────

def check_mongo(lemma: str, lang_id: str) -> list[dict]:
    """检查 MongoDB raw 集合，返回匹配文档列表（供后续 POS 过滤分析）。"""
    hr(f"① MongoDB 数据湖 (kaikki_raw_{lang_id})")
    client = MongoClient(MONGO_URI)
    db = client["openlex_lake"]
    col = db[f"kaikki_raw_{lang_id}"]

    total = col.count_documents({})
    print(f"  集合文档总数: {total:,}")

    from data_forge.pipeline.config_loader import load_active_sprint_languages
    active = load_active_sprint_languages()
    lang_conf = next((l for l in active if l["lang_id"] == lang_id), None)
    kaikki_lang_codes = lang_conf.get("kaikki_lang_codes", []) if lang_conf else []
    print(f"  kaikki_lang_codes 过滤: {kaikki_lang_codes}")

    # 检查 refine 层是否存在
    refine_name = f"kaikki_refine_{lang_id}"
    if refine_name in db.list_collection_names():
        refine_cnt = db[refine_name].count_documents({})
        print(f"  ✅ kaikki_refine_{lang_id} 已构建，Pass1+Pass2 共 {refine_cnt:,} 文档")
    else:
        print(f"  ⚠️  kaikki_refine_{lang_id} 不存在 → mongo_to_pg_words 使用 raw（请运行 kaikki_refine_layer）")

    search_terms = [lemma]
    try:
        import opencc
        t2s = opencc.OpenCC("t2s")
        s2t = opencc.OpenCC("s2t")
        for converted in [t2s.convert(lemma), s2t.convert(lemma)]:
            if converted != lemma and converted not in search_terms:
                search_terms.append(converted)
    except ImportError:
        pass

    _REDIRECT_POS = ["soft-redirect", "redirect"]
    from data_forge.kaikki.word_extractor import extract_sounds as _extract_sounds

    raw_docs: list[dict] = []
    found_any = False
    for term in search_terms:
        base_query = {"word": term}
        if kaikki_lang_codes:
            base_query["lang_code"] = {"$in": kaikki_lang_codes}
        docs = list(col.find(base_query))
        for doc in docs:
            pos = doc.get("pos", "")
            is_redirect = pos in _REDIRECT_POS
            marker = "⚠️ (重定向)" if is_redirect else "✅"
            trans_count = len(doc.get("translations", []))
            print(f"\n  {marker} word='{term}', lang_code='{doc.get('lang_code')}', pos='{pos}', translations={trans_count}")
            sounds = doc.get("sounds", [])
            if not is_redirect:
                ipa, roman, audio = _extract_sounds(sounds, lang_id)
                print(f"     IPA: {ipa or '—'}  roman: {roman or '—'}")
                print(f"     audio: {audio[:70] + '...' if audio and len(audio) > 70 else audio or '—'}")
            senses = doc.get("senses", [])
            print(f"     senses: {len(senses)}")
            for i, s in enumerate(senses[:2]):
                print(f"       [{i}] {(s.get('glosses') or ['—'])[:1]}")
            if not is_redirect:
                raw_docs.append(doc)
            found_any = True

    if not found_any:
        print(f"\n  ❌ 未找到匹配文档 (搜索词: {search_terms})")
        for term in search_terms:
            doc = col.find_one({"word": term})
            if doc:
                print(f"  ⚠️  无 lang_code 限制时找到: lang_code='{doc.get('lang_code')}'"
                      f" (kaikki_lang_codes={kaikki_lang_codes})")
                break

    client.close()
    return raw_docs


def check_concepticon_map(lemma: str, lang_id: str, raw_docs: list[dict]) -> str | None:
    """
    检查 concepticon 映射并分析 POS 过滤。
    返回匹配到的 concept_id（或 None）。
    """
    hr(f"② Concepticon 映射 + POS 过滤追踪")
    engine = create_engine(PG_URI)
    with Session(engine) as session:
        # ── DB 中的原始映射 ────────────────────────────────────
        db_rows = session.query(ConcepticonRawMapping).filter(
            ConcepticonRawMapping.lang_id == lang_id,
            ConcepticonRawMapping.word_form.ilike(lemma),
        ).all()
        print(f"  DB concepticon_raw_mappings 中 '{lemma}' 直接命中: {len(db_rows)} 条")
        for r in db_rows:
            print(f"    concept_id={r.concept_id}  priority={r.priority}")

        # ── TSV 直接解析（bypass TOP_N，检查原始优先级） ─────────
        from data_forge.transformers.concepticon_mapping_seeder import _build_iso3_to_file_map, _parse_mapping_file
        files = _build_iso3_to_file_map()
        tsv_path = files.get(lang_id)
        if tsv_path:
            entries = _parse_mapping_file(tsv_path, lang_id)
            matches = [e for e in entries if e["word_form"].lower() == lemma.lower()]
            print(f"  TSV (TOP_N=5 后) 精确匹配 '{lemma}': {len(matches)} 条")
            for m in matches:
                print(f"    concept_id={m['concept_id']}")

            # 检查是否因为冠词前缀导致问题（如 "the cattle"）
            from data_forge.kaikki.word_extractor import _strip_leading_article
            import csv
            article_forms = []
            with open(tsv_path, encoding="utf-8") as f:
                rd = csv.DictReader(f, delimiter="\t")
                for row in rd:
                    gf = row.get("GLOSS", "")
                    if "///" not in gf:
                        continue
                    wf = gf.split("///", 1)[1].strip()
                    stripped = _strip_leading_article(wf.lower())
                    if stripped == lemma.lower():
                        article_forms.append((row.get("ID"), wf, int(row.get("PRIORITY", 1))))
            if article_forms:
                print(f"\n  ⚠️  冠词前缀形式 ('{lemma}' 的潜在干扰): {len(article_forms)} 条")
                for cid, wf, pri in sorted(article_forms, key=lambda x: -x[2])[:5]:
                    print(f"    ID={cid}, word_form='{wf}', priority={pri}")
                print(f"  ℹ️  load_concept_map 已启用冠词剥离，'{lemma}' 会通过规范化入图")
        else:
            print(f"  ❌ 无 TSV 文件 ({lang_id})")

        # ── load_concept_map（含新的冠词剥离逻辑） ───────────────
        from data_forge.kaikki.word_extractor import load_concept_map, load_concept_pos_map, _pos_matches
        from openlex_core.patches.loader import load_suppressed_concepts
        concept_map = load_concept_map(session, lang_id,
                                       suppressed_concepts=load_suppressed_concepts())
        concept_pos_map = load_concept_pos_map(session)

        search_terms = {lemma.lower()}
        try:
            import opencc
            t2s = opencc.OpenCC("t2s")
            s2t = opencc.OpenCC("s2t")
            search_terms.add(t2s.convert(lemma).lower())
            search_terms.add(s2t.convert(lemma).lower())
        except ImportError:
            pass

        print(f"\n  concept_map 总大小: {len(concept_map)}")
        matched_cid: str | None = None
        for term in search_terms:
            cid = concept_map.get(term)
            if cid:
                print(f"  ✅ concept_map['{term}'] = {cid}")
                matched_cid = cid
            else:
                print(f"  ❌ concept_map 未找到 '{term}'")

        # ── POS 过滤追踪 ─────────────────────────────────────────
        if raw_docs and matched_cid:
            hr(f"③ POS 过滤追踪 (concept={matched_cid})")
            universal_pos = concept_pos_map.get(matched_cid)
            concept_obj = session.query(Concept).filter(Concept.id == matched_cid).first()
            if concept_obj:
                print(f"  PG Concept: id={matched_cid}, gloss='{concept_obj.gloss}', universal_pos='{universal_pos}'")
            else:
                print(f"  ❌ Concept {matched_cid} 不存在于 PG concepts 表！需重跑 seed_concepticon_to_pg")

            for doc in raw_docs:
                kaikki_pos = doc.get("pos", "")
                passes = _pos_matches(kaikki_pos, universal_pos or "X")
                marker = "✅" if passes else "❌"
                print(f"  {marker} kaikki.pos='{kaikki_pos}' vs concept.upos='{universal_pos}' → {'通过' if passes else '过滤掉！'}")
        elif matched_cid:
            # 没有 raw doc，但 concept map 有命中 → 问题在 MongoDB
            hr(f"③ POS 过滤追踪")
            print(f"  concept 在映射中存在 ({matched_cid})，但 MongoDB raw 无对应文档")
        else:
            hr(f"③ POS 过滤追踪")
            print(f"  ⏭  concept_map 无命中，跳过 POS 追踪")

        return matched_cid


def check_pg(lemma: str, lang_id: str):
    hr(f"④ PostgreSQL 数仓 (words → word_senses → concept_definitions)")
    engine = create_engine(PG_URI)
    with Session(engine) as session:
        search_terms = {lemma}
        try:
            import opencc
            t2s = opencc.OpenCC("t2s")
            s2t = opencc.OpenCC("s2t")
            search_terms.add(t2s.convert(lemma))
            search_terms.add(s2t.convert(lemma))
        except ImportError:
            pass

        found = False
        for term in search_terms:
            words = session.query(Word).filter(
                Word.lang_id == lang_id, Word.lemma == term
            ).all()
            if words:
                for w in words:
                    print(f"\n  ✅ Word: id={w.id}, lemma='{w.lemma}', pos='{w.pos}'")
                    print(f"     ipa={w.ipa}  roman={w.romanization}")
                    print(f"     audio={w.audio_url[:70] + '...' if w.audio_url and len(w.audio_url) > 70 else w.audio_url or '—'}")
                    senses = session.query(WordSense).filter(WordSense.word_id == w.id).all()
                    print(f"     WordSenses: {len(senses)}")
                    for s in senses:
                        c = session.query(Concept).filter(Concept.id == s.concept_id).first()
                        defs = session.query(ConceptDefinition).filter(
                            ConceptDefinition.word_sense_id == s.id
                        ).count()
                        print(f"       concept={s.concept_id} ({c.gloss if c else 'MISSING'})  defs={defs}")
                found = True
                break
        if not found:
            print(f"  ❌ PG 中未找到 '{search_terms}' (lang={lang_id})")
            total = session.query(Word).filter(Word.lang_id == lang_id).count()
            print(f"  当前 {lang_id} 词汇总数: {total:,}")


# ─────────────────────────────────────────────────────────────────────────────
# 模式 B: 概念跨语言覆盖矩阵
# ─────────────────────────────────────────────────────────────────────────────

def cmd_coverage(query: str):
    """
    查看一个 concept 在各激活语言中的覆盖情况。
    query 可以是 concept_id (如 "CICON_1153") 或 gloss 关键字 (如 "CATTLE")。
    """
    from data_forge.pipeline.config_loader import load_active_sprint_languages
    active_langs = load_active_sprint_languages()
    engine = create_engine(PG_URI)

    with Session(engine) as session:
        # 找 concept
        if query.upper().startswith("CICON_"):
            concept = session.query(Concept).filter(Concept.id == query).first()
        else:
            concept = (
                session.query(Concept)
                .filter(Concept.gloss.ilike(f"%{query}%"))
                .first()
            )

        if not concept:
            print(f"❌ 未找到 concept: '{query}'")
            return

        print(f"\n📊 概念覆盖矩阵: {concept.id} — {concept.gloss} (upos={concept.universal_pos})")
        hr()

        lang_ids = [lc["lang_id"] for lc in active_langs]
        covered = 0
        rows = []
        for lang_id in lang_ids:
            senses = (
                session.query(WordSense)
                .join(Word, Word.id == WordSense.word_id)
                .filter(WordSense.concept_id == concept.id, Word.lang_id == lang_id)
                .all()
            )
            if senses:
                words = [session.get(Word, s.word_id) for s in senses]
                lemmas = ", ".join(w.lemma for w in words if w)
                rows.append((lang_id, "✅", lemmas[:60]))
                covered += 1
            else:
                # 检查映射中是否有该语言的 word_form
                mapping = (
                    session.query(ConcepticonRawMapping)
                    .filter(
                        ConcepticonRawMapping.concept_id == concept.id,
                        ConcepticonRawMapping.lang_id == lang_id,
                    )
                    .first()
                )
                if mapping:
                    rows.append((lang_id, "⏳ 映射有/词未入仓", mapping.word_form))
                else:
                    rows.append((lang_id, "❌ 无映射", ""))

        cov_pct = covered / len(lang_ids) * 100 if lang_ids else 0
        bar_filled = int(cov_pct / 5)
        bar = "█" * bar_filled + "░" * (20 - bar_filled)
        print(f"  覆盖率: {covered}/{len(lang_ids)} [{bar}] {cov_pct:.0f}%\n")

        col_w = 14
        print(f"  {'语言':<{col_w}} {'状态':<20} 词形")
        print(f"  {'─'*col_w} {'─'*20} {'─'*30}")
        for lang_id, status, lemma in rows:
            print(f"  {lang_id:<{col_w}} {status:<20} {lemma}")


# ─────────────────────────────────────────────────────────────────────────────
# 模式 C: MongoDB refine 层状态
# ─────────────────────────────────────────────────────────────────────────────

def cmd_refine():
    """显示所有 kaikki_raw / kaikki_refine 集合的状态对比。"""
    from data_forge.pipeline.config_loader import load_active_sprint_languages
    active_langs = load_active_sprint_languages()

    client = MongoClient(MONGO_URI)
    db = client["openlex_lake"]
    all_cols = set(db.list_collection_names())

    print(f"\n🔍 MongoDB kaikki 层状态 ({len(active_langs)} 个激活语言)")
    hr()

    col_w = 8
    print(f"  {'lang':<{col_w}} {'raw':>10}  {'refine P1':>10}  {'refine P2':>10}  状态")
    print(f"  {'─'*col_w} {'─'*10}  {'─'*10}  {'─'*10}  {'─'*20}")

    total_raw = total_refine = 0
    for lc in active_langs:
        lid = lc["lang_id"]
        raw_name = f"kaikki_raw_{lid}"
        ref_name = f"kaikki_refine_{lid}"

        raw_cnt = db[raw_name].count_documents({}) if raw_name in all_cols else None
        if ref_name in all_cols:
            p1_cnt = db[ref_name].count_documents({"_openlex_refine_pass": 1})
            p2_cnt = db[ref_name].count_documents({"_openlex_refine_pass": 2})
        else:
            p1_cnt = p2_cnt = None

        raw_str  = f"{raw_cnt:,}" if raw_cnt is not None else "—"
        p1_str   = f"{p1_cnt:,}" if p1_cnt is not None else "—"
        p2_str   = f"{p2_cnt:,}" if p2_cnt is not None else "—"

        if raw_cnt is None:
            status = "❌ raw 未下载"
        elif p1_cnt is None:
            status = "⚠️  refine 未构建"
        elif p2_cnt == 0:
            status = "ℹ️  Pass2 无补全"
        else:
            status = f"✅ +{p2_cnt:,} 补全词"

        print(f"  {lid:<{col_w}} {raw_str:>10}  {p1_str:>10}  {p2_str:>10}  {status}")
        if raw_cnt: total_raw += raw_cnt
        if p1_cnt:  total_refine += p1_cnt + (p2_cnt or 0)

    hr()
    print(f"  合计: raw={total_raw:,}  refine={total_refine:,}")
    if total_refine == 0:
        print("\n  ▶  请在 Dagster UI 中运行 kaikki_refine_layer asset 以构建 refine 层。")
    client.close()


# ─────────────────────────────────────────────────────────────────────────────
# 入口
# ─────────────────────────────────────────────────────────────────────────────

def main():
    args = sys.argv[1:]

    if not args or (len(args) == 1 and args[0] in ("-h", "--help")):
        print(__doc__)
        return

    if args[0] == "--refine":
        cmd_refine()
        return

    if args[0] == "--coverage":
        query = args[1] if len(args) > 1 else "CATTLE"
        cmd_coverage(query)
        return

    lemma   = args[0] if len(args) > 0 else "苹果"
    lang_id = args[1] if len(args) > 1 else "zho"

    print(f"\n🔬 OpenLex 数据链路诊断: '{lemma}' [{lang_id}]")
    hr()

    raw_docs = check_mongo(lemma, lang_id)
    check_concepticon_map(lemma, lang_id, raw_docs)
    check_pg(lemma, lang_id)

    hr()
    print("诊断完成。\n")


if __name__ == "__main__":
    main()


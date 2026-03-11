import csv
import streamlit as st
import pandas as pd
from collections import defaultdict as _defaultdict
from pathlib import Path as _Path
from sqlalchemy.orm import Session
from sqlalchemy import select

from openlex_core.models_pg import Word, WordSense, Concept, ConcepticonRawMapping


_MAPPINGS_DIR = _Path(__file__).resolve().parents[4] / "concepticon-data" / "mappings"


def render(engine, get_engine_fn, get_suppressed_sets_fn, is_concept_suppressed_fn, suppress_concept_fn):
    from langcode_turner import langcode_turner as _lct
    from data_forge.pipeline.config_loader import load_active_sprint_languages

    st.title("🔍 概念缺失诊断中心")
    st.markdown(
        "以概念为中心，系统追溯各语言词条缺失的根因。\n\n"
        "**状态说明：** 🔴 map✓ 队列✓ → kaikki 未命中 &nbsp;|&nbsp; "
        "🟠 map✓ 队列✗ → seeder 漏洞 &nbsp;|&nbsp; "
        "🟡 map✗ 队列✓ → 翻译挖掘路径 &nbsp;|&nbsp; "
        "⚫ 完全无数据"
    )

    @st.cache_data(ttl=300, show_spinner=False)
    def _build_map_lookup(lang_ids: tuple) -> dict:
        lang_set = set(lang_ids)
        result: dict = {}
        for tsv_file in _MAPPINGS_DIR.glob("map-*.tsv"):
            iso1 = tsv_file.stem.replace("map-", "")
            try:
                iso3 = _lct(iso1).iso_639_3
            except Exception:
                continue
            if iso3 not in lang_set:
                continue
            entries: dict = _defaultdict(list)
            with open(tsv_file, encoding="utf-8") as f:
                for row in csv.DictReader(f, delimiter="\t"):
                    raw_id = row.get("ID", "").strip()
                    gloss_field = row.get("GLOSS", "")
                    if not raw_id or "///" not in gloss_field:
                        continue
                    raw_wf = gloss_field.split("///", 1)[1]
                    for br in ("(", "（"):
                        idx = raw_wf.find(br)
                        if idx > 0:
                            raw_wf = raw_wf[:idx]
                    wf = raw_wf.strip()
                    if not wf:
                        continue
                    try:
                        prio = int(row.get("PRIORITY", "1").strip())
                    except ValueError:
                        prio = 1
                    entries[f"CICON_{raw_id}"].append((prio, wf))
            result[iso3] = dict(entries)
        return result

    @st.cache_data(ttl=60, show_spinner=False)
    def _build_missing_table(lang_ids: tuple, suppressed_words_key: tuple = (), suppressed_concepts_key: tuple = ()) -> pd.DataFrame:
        suppressed_words: dict[str, set[str]] = {k: set(v) for k, v in suppressed_words_key}
        suppressed_concept_ids: set[str] = set(suppressed_concepts_key)
        lang_list = list(lang_ids)
        with Session(engine) as session:
            all_concepts = session.execute(
                select(Concept.id, Concept.gloss, Concept.semantic_field)
                .order_by(Concept.id)
            ).all()
        all_concepts = [r for r in all_concepts if r[0] not in suppressed_concept_ids]
        with Session(engine) as session:
            mounted = session.execute(
                select(WordSense.concept_id, Word.lang_id, Word.lemma)
                .join(Word, Word.id == WordSense.word_id)
                .where(Word.lang_id.in_(lang_list))
                .distinct()
            ).all()
            mounted_set = {
                (r.concept_id, r.lang_id) for r in mounted
                if r.lemma.lower() not in suppressed_words.get(r.lang_id, set())
            }
            eng_mounted = {
                r.concept_id for r in mounted
                if r.lang_id == "eng"
                and r.lemma.lower() not in suppressed_words.get("eng", set())
            }

        check_langs = [l for l in lang_list if l != "eng"]
        concept_missing: dict[str, list[str]] = {}
        concept_meta: dict = {}
        for cid, gloss, sf in all_concepts:
            concept_meta[cid] = (gloss or "", sf or "")
            missing = [l for l in check_langs if (cid, l) not in mounted_set]
            if missing:
                concept_missing[cid] = missing

        missing_cids = set(concept_missing.keys())
        crm_lookup: dict = _defaultdict(list)
        if missing_cids:
            with Session(engine) as session:
                crm_rows = session.execute(
                    select(
                        ConcepticonRawMapping.concept_id,
                        ConcepticonRawMapping.lang_id,
                        ConcepticonRawMapping.word_form,
                        ConcepticonRawMapping.priority,
                    )
                    .where(ConcepticonRawMapping.concept_id.in_(list(missing_cids)))
                    .where(ConcepticonRawMapping.lang_id.in_(check_langs))
                    .order_by(ConcepticonRawMapping.priority.desc())
                ).all()
            for r in crm_rows:
                crm_lookup[(r.concept_id, r.lang_id)].append(
                    f"{r.word_form}(p{r.priority})"
                )

        records = []
        for cid, missing_langs in concept_missing.items():
            gloss, sf = concept_meta[cid]
            has_eng = cid in eng_mounted
            for lid in missing_langs:
                crm = crm_lookup.get((cid, lid), [])
                records.append({
                    "concept_id": cid, "gloss": gloss, "semantic_field": sf,
                    "lang_id": lid, "crm_words": " | ".join(crm[:5]), "has_eng": has_eng,
                })

        return pd.DataFrame(records) if records else pd.DataFrame(
            columns=["concept_id", "gloss", "semantic_field", "lang_id", "crm_words", "has_eng"]
        )

    _act_conf = load_active_sprint_languages()
    _all_check_langs = [lc["lang_id"] for lc in _act_conf if lc["lang_id"] != "eng"]

    with st.expander("🎛️ 过滤与诊断设置", expanded=True):
        _fc1, _fc2, _fc3 = st.columns([3, 2, 2])
        _sel_langs = _fc1.multiselect("🌐 检查语言:", _all_check_langs, default=_all_check_langs)
        _gloss_q = _fc2.text_input("🔍 过滤 Gloss（英文）:")
        _cid_q = _fc2.text_input("🔍 过滤概念 ID:", key="cid_filter")
        _sf_q = _fc3.text_input("🏷️ 过滤语义场:")

        _frow1, _frow2, _frow3 = st.columns(3)
        _only_map = _frow1.checkbox("仅有 map 记录", value=True, help="Tier-1 官方词形锚点")
        _only_crm = _frow1.checkbox("仅已入队列", help="seeder/miner 已处理，漏洞在 kaikki 命中")
        _no_eng = _frow2.checkbox("仅英文词条缺失", help="无英文词条 → 翻译挖掘完全无路径")
        _has_eng_only = _frow2.checkbox("仅英文词条存在", help="有英文但目标语缺失，可能是 Pass2 漏洞")
        _min_missing = _frow3.slider(
            "最少缺失语言数 ≥", min_value=1, max_value=max(len(_all_check_langs), 1), value=1,
        )

    if not _sel_langs:
        st.info("请至少选择一个语言。")
        st.stop()

    _lang_tuple = tuple(sorted(["eng"] + _sel_langs))

    with st.spinner("加载数据中…"):
        _map_lk = _build_map_lookup(tuple(sorted(_sel_langs)))
        _sc, _sw = get_suppressed_sets_fn()
        _sw_key = tuple(sorted((k, tuple(sorted(v))) for k, v in _sw.items()))
        _sc_key = tuple(sorted(_sc))
        _df = _build_missing_table(_lang_tuple, _sw_key, _sc_key)

    if _df.empty:
        st.success("🎉 所有概念在所选语言下均有词条！")
        st.stop()

    _df = _df[_df["lang_id"].isin(_sel_langs)].copy()

    def _get_map_words(row) -> str:
        entries = _map_lk.get(row["lang_id"], {}).get(row["concept_id"], [])
        return " | ".join(
            f"{wf}(p{p})" for p, wf in sorted(entries, key=lambda x: x[0], reverse=True)[:5]
        ) if entries else ""

    _df["map_words"] = _df.apply(_get_map_words, axis=1)

    def _status(row) -> str:
        has_map = bool(row["map_words"])
        has_crm = bool(row["crm_words"])
        if has_map and has_crm:     return "🔴 管线末端漏洞 (map✓ 队列✓)"
        if has_map and not has_crm: return "🟠 seeder 漏洞 (map✓ 队列✗)"
        if not has_map and has_crm: return "🟡 翻译挖掘路径,kaikki 未命中"
        return "⚫ 完全无数据"

    _df["状态"] = _df.apply(_status, axis=1)
    _df["eng_健康"] = _df["has_eng"].map({True: "✅ 有英文词条", False: "❌ 无英文词条"})
    _df["missing_count"] = _df.groupby("concept_id")["lang_id"].transform("count")

    if _gloss_q:
        _df = _df[_df["gloss"].str.contains(_gloss_q, case=False, na=False)]
    if _cid_q:
        _df = _df[_df["concept_id"].str.contains(_cid_q.strip(), case=False, na=False)]
    if _sf_q:
        _df = _df[_df["semantic_field"].str.contains(_sf_q, case=False, na=False)]
    if _only_map:
        _df = _df[_df["map_words"] != ""]
    if _only_crm:
        _df = _df[_df["crm_words"] != ""]
    if _no_eng:
        _df = _df[~_df["has_eng"]]
    if _has_eng_only:
        _df = _df[_df["has_eng"]]
    if _min_missing > 1:
        _df = _df[_df["missing_count"] >= _min_missing]

    if _df.empty:
        st.success("🎉 当前过滤条件下无缺失条目！")
        st.stop()

    _m1, _m2, _m3, _m4, _m5 = st.columns(5)
    _m1.metric("缺失条目数", f"{len(_df):,}")
    _m2.metric("涉及概念数", f"{_df['concept_id'].nunique():,}")
    _m3.metric("有 map 记录", f"{(_df['map_words'] != '').sum():,}")
    _m4.metric("英文词条缺失", f"{(~_df['has_eng']).sum():,}")
    _m5.metric("管线末端漏洞", f"{_df['状态'].str.contains('末端').sum():,}")

    _tab_list, _tab_concept, _tab_field, _tab_batch = st.tabs([
        "📋 条目列表", "🔬 按概念汇总", "🏷️ 按语义场", "🚫 批量屏蔽"
    ])

    with _tab_list:
        _display = _df.rename(columns={
            "concept_id": "概念 ID", "gloss": "英文 Gloss",
            "semantic_field": "语义场", "lang_id": "缺失语言",
            "map_words": "map 词形", "crm_words": "已入队词形",
            "eng_健康": "英文词条", "missing_count": "缺失语言数",
        })[["概念 ID", "英文 Gloss", "语义场", "缺失语言", "英文词条",
            "缺失语言数", "map 词形", "已入队词形", "状态"]]
        st.dataframe(_display, use_container_width=True, hide_index=True, height=500)

        st.divider()
        st.markdown("#### 🔬 MongoDB 深度诊断")
        st.caption("对单条缺失记录做 `kaikki_raw_{lang}` 层探测，逐一排查漏洞原因：① 词形不存在 ② 大小写不匹配 ③ lang_code 过滤排除 ④ 词性拒绝")

        _diag_df = _df[_df["crm_words"] != ""].head(300)
        if _diag_df.empty:
            st.info("没有可诊断的行（队列中无词形）。")
        else:
            _diag_options = [
                f"{row['concept_id']} | {row['lang_id']} — {row['gloss']}"
                for _, row in _diag_df.iterrows()
            ]
            _diag_sel = st.selectbox("选择待诊断行:", ["（请先选择）"] + _diag_options, key="diag_sel")

            if _diag_sel != "（请先选择）":
                _diag_cid = _diag_sel.split(" | ")[0].strip()
                _diag_lid = _diag_sel.split(" | ")[1].split(" — ")[0].strip()
                _diag_row = _diag_df[
                    (_diag_df["concept_id"] == _diag_cid) & (_diag_df["lang_id"] == _diag_lid)
                ].iloc[0]

                _crm_raw = [f.split("(p")[0].strip() for f in str(_diag_row["crm_words"]).split(" | ") if f]
                _map_raw = [f.split("(p")[0].strip() for f in str(_diag_row["map_words"]).split(" | ") if f]
                _all_forms = list(dict.fromkeys(_crm_raw + _map_raw))

                if not _diag_row["has_eng"]:
                    st.warning(
                        f"⚠️ `{_diag_cid}` 在 PG 中**无英文词条**，"
                        "翻译挖掘器无法从英文 kaikki 路径到达此概念。"
                    )

                _act_conf2 = load_active_sprint_languages()
                _lang_conf2 = next((lc for lc in _act_conf2 if lc["lang_id"] == _diag_lid), {})
                _kaikki_codes = _lang_conf2.get("kaikki_lang_codes", [])

                from pymongo import MongoClient
                import os
                mongo_uri = os.environ.get("OPENLEX_MONGO_URI", "mongodb://root:openlex_lake_password@localhost:27017")
                mongo_db = MongoClient(mongo_uri)["openlex_lake"]
                _probe_col = mongo_db[f"kaikki_raw_{_diag_lid}"]

                _probe_records = []
                for wf in _all_forms:
                    exact_docs = list(
                        _probe_col.find({"word": wf}, {"word": 1, "pos": 1, "lang_code": 1, "_id": 0}).limit(3)
                    )
                    icase_docs = list(
                        _probe_col.find(
                            {"word": {"$regex": f"^{wf}$", "$options": "i"}},
                            {"word": 1, "pos": 1, "lang_code": 1, "_id": 0}
                        ).limit(3)
                    ) if not exact_docs else exact_docs

                    if not icase_docs:
                        _probe_records.append({
                            "词形": wf, "MongoDB 状态": "❌ 不存在",
                            "实际词形": "—", "pos": "—", "lang_code": "—",
                            "lang_code 过滤": "—", "漏洞原因": "⚫ kaikki 无此词，需翻译挖掘/Pass2"
                        })
                    else:
                        for d in icase_docs:
                            actual_word = d.get("word", "")
                            pos_val = d.get("pos", "")
                            lc_val = d.get("lang_code", "")
                            case_ok = (actual_word == wf)
                            lc_ok = (not _kaikki_codes) or (lc_val in _kaikki_codes)
                            if not case_ok:
                                reason = f"🟡 大小写不匹配 (存储='{actual_word}', 查询='{wf}')"
                            elif not lc_ok:
                                reason = f"🟠 lang_code 被过滤 ({lc_val} ∉ {_kaikki_codes})"
                            else:
                                reason = "🔴 词形存在且未被过滤 → 检查 pos 或 ETL 未跑"
                            _probe_records.append({
                                "词形": wf,
                                "MongoDB 状态": "✅ 存在" if case_ok else "⚠️ 仅大小写变体",
                                "实际词形": actual_word, "pos": pos_val, "lang_code": lc_val,
                                "lang_code 过滤": f"{'✅ 通过' if lc_ok else '❌ 被排除'} {_kaikki_codes or '(无限制)'}",
                                "漏洞原因": reason,
                            })

                _probe_df = pd.DataFrame(_probe_records)
                st.dataframe(_probe_df, use_container_width=True, hide_index=True)

                _reasons = _probe_df["漏洞原因"].tolist()
                if all("无此词" in r for r in _reasons):
                    st.warning("⚫ **根因：kaikki 无此词条。**")
                elif any("大小写" in r for r in _reasons):
                    st.error("🟡 **根因：大小写不匹配。**")
                elif any("lang_code 被过滤" in r for r in _reasons):
                    st.error(f"🟠 **根因：lang_code 过滤。** 配置 `{_kaikki_codes}` 排除了此文档。")
                else:
                    st.info("🔴 **词形存在且未被过滤。** 可能原因：ETL 未重跑、词性拒绝。")

    with _tab_concept:
        st.markdown("每个概念的缺失情况汇总，**缺失语言数越高越需要优先处理**。")
        _by_concept = (
            _df.groupby(["concept_id", "gloss", "semantic_field", "has_eng"])
            .agg(
                缺失语言数=("lang_id", "count"),
                缺失语言=("lang_id", lambda x: " | ".join(sorted(x))),
                有map词形=("map_words", lambda x: (x != "").sum()),
                已入队列=("crm_words", lambda x: (x != "").sum()),
            )
            .reset_index()
            .sort_values("缺失语言数", ascending=False)
        )
        _by_concept["英文词条"] = _by_concept["has_eng"].map({True: "✅", False: "❌"})
        _by_concept = _by_concept.rename(columns={"concept_id": "概念 ID", "gloss": "英文 Gloss", "semantic_field": "语义场"})
        st.dataframe(
            _by_concept[["概念 ID", "英文 Gloss", "语义场", "英文词条", "缺失语言数", "缺失语言", "有map词形", "已入队列"]],
            use_container_width=True, hide_index=True, height=550
        )

    with _tab_field:
        st.markdown("按语义场聚合，找出系统性覆盖空洞。")
        _by_field = (
            _df.groupby("semantic_field")
            .agg(缺失条目数=("concept_id", "count"), 涉及概念数=("concept_id", "nunique"), 无英文词条=("has_eng", lambda x: (~x).sum()))
            .reset_index()
            .sort_values("缺失条目数", ascending=False)
            .rename(columns={"semantic_field": "语义场"})
        )
        st.dataframe(_by_field, use_container_width=True, hide_index=True, height=380)

        st.divider()
        _sel_field = st.selectbox(
            "选择语义场查看概念×语言热力矩阵:",
            ["（全部）"] + sorted(_df["semantic_field"].dropna().unique().tolist()),
            key="field_drill"
        )
        if _sel_field != "（全部）":
            _field_df = _df[_df["semantic_field"] == _sel_field]
            _pivot = _field_df.pivot_table(
                index=["concept_id", "gloss"], columns="lang_id",
                values="状态", aggfunc="first"
            ).fillna("✅")
            st.dataframe(_pivot, use_container_width=True, height=380)

    with _tab_batch:
        st.markdown(
            "批量屏蔽**缺失指定数量语言**的概念。\n\n"
            "⚠️ 屏蔽后下次 ETL 构建将清除已有词条关联，请谨慎操作。"
        )
        _batch_summary = (
            _df.groupby(["concept_id", "gloss", "semantic_field"])
            .agg(缺失语言数=("lang_id", "count"), 缺失语言=("lang_id", lambda x: " | ".join(sorted(x))), 英文词条=("has_eng", "first"))
            .reset_index()
            .sort_values("缺失语言数", ascending=False)
        )

        _bat1, _bat2 = st.columns([2, 3])
        _batch_min = _bat1.slider(
            "批量屏蔽阈值：缺失语言数 ≥",
            min_value=1, max_value=max(len(_all_check_langs), 1),
            value=len(_all_check_langs),
        )
        _all_fields = sorted(_batch_summary["semantic_field"].dropna().unique().tolist())
        _batch_fields = _bat2.multiselect("🏷️ 仅限语义场（空=全部）:", _all_fields, default=[], key="batch_field_filter")

        _batch_candidates = _batch_summary[_batch_summary["缺失语言数"] >= _batch_min]
        if _batch_fields:
            _batch_candidates = _batch_candidates[_batch_candidates["semantic_field"].isin(_batch_fields)]

        st.markdown(f"**符合条件的概念：{len(_batch_candidates)} 个**")
        _bd = _batch_candidates.rename(columns={"concept_id": "概念 ID", "gloss": "英文 Gloss", "semantic_field": "语义场"}).copy()
        _bd["英文词条"] = _bd["英文词条"].map({True: "✅", False: "❌"})
        st.dataframe(_bd[["概念 ID", "英文 Gloss", "语义场", "英文词条", "缺失语言数", "缺失语言"]], use_container_width=True, hide_index=True, height=350)

        if not _batch_candidates.empty:
            _batch_reason = st.text_input("屏蔽原因（统一应用）:", value="缺失过多语言，暂无数据来源", key="batch_suppress_reason")
            _bc1, _bc2 = st.columns([1, 3])
            if _bc1.button(f"🚫 批量屏蔽 {len(_batch_candidates)} 个概念", type="primary", key="batch_suppress_btn"):
                _suppressed_n, _skipped_n = 0, 0
                for _, brow in _batch_candidates.iterrows():
                    if is_concept_suppressed_fn(brow["concept_id"]):
                        _skipped_n += 1
                    else:
                        suppress_concept_fn(brow["concept_id"], _batch_reason)
                        _suppressed_n += 1
                st.cache_data.clear()
                st.success(f"✅ 已屏蔽 {_suppressed_n} 个概念" + (f"（{_skipped_n} 个已屏蔽跳过）" if _skipped_n else "") + "，下次构建生效。")
                st.rerun()
            _bc2.caption("💡 若概念确实有价值，建议先向 Concepticon 社区提交 map TSV 补丁，或在「手动补丁」页面直接插入翻译映射。")

    if st.button("🔄 刷新数据", key="checker_refresh"):
        st.cache_data.clear()
        st.rerun()

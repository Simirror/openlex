"""
OpenLex v3.2 - 审计控制台 (Audit Dashboard) Max
架构师防线：全景监控、深度检索与数据治理。现已完全连通释义与例句血肉！
"""

import streamlit as st
import pandas as pd
from sqlalchemy import create_engine, select, func
from sqlalchemy.orm import Session

from openlex_core.models_pg import (
    Word,
    WordSense,
    WordInflection,
    Concept,
    UnresolvedAlignment,
    Language,
    ConceptDefinition,
    ExampleSentence,
    SentenceWordLink,
    ConcepticonRawMapping,
)

from openlex_core.patches.loader import (
    suppress_concept, suppress_word,
    restore_concept, restore_word,
    list_suppressed_concepts, list_suppressed_words,
)

# ==========================================
# 0. 页面与引擎初始化
# ==========================================
st.set_page_config(page_title="OpenLex Prime", page_icon="🛡️", layout="wide")


@st.cache_resource
def get_engine():
    import os
    uri = os.environ.get(
        "OPENLEX_PG_URI",
        "postgresql+psycopg2://postgres:openlex_pg_password@localhost:5432/openlex_warehouse"
    )
    return create_engine(uri, pool_pre_ping=True)


@st.cache_resource
def get_mongo_client():
    import os
    from pymongo import MongoClient
    uri = os.environ.get(
        "OPENLEX_MONGO_URI",
        "mongodb://root:openlex_lake_password@localhost:27017"
    )
    return MongoClient(uri)


engine = get_engine()


@st.cache_data(ttl=10)
def _get_suppressed_sets() -> tuple[set[str], dict[str, set[str]]]:
    """(suppressed_concept_ids, {lang_id: {lemma_lower}}) — 10s 缓存。"""
    from openlex_core.patches.loader import load_suppressed_concepts, load_suppressed_words
    return load_suppressed_concepts(), load_suppressed_words()


def _is_word_suppressed(lang_id: str, lemma: str) -> bool:
    _, sw = _get_suppressed_sets()
    return lemma.lower() in sw.get(lang_id, set())


def _is_concept_suppressed(concept_id: str) -> bool:
    sc, _ = _get_suppressed_sets()
    return concept_id in sc


# ==========================================
# 1. 侧边栏导航
# ==========================================
st.sidebar.title("🛡️ OpenLex Prime")
st.sidebar.markdown("### 数据锻造指挥中心")
page = st.sidebar.radio(
    "🧭 导航面板",
    ["📊 锻造大盘概览", "🧩 概念浏览器", "📖 词库检索", "🔧 手动补丁", "🗑️ 死信队列 (DLQ)", "🔍 概念缺失检查表"],
)


# ==========================================
# 2. 页面路由逻辑
# ==========================================

if page == "📊 锻造大盘概览":
    st.title("📊 数据锻造大盘概览")
    st.markdown("监控 PostgreSQL 数仓的核心指标与多语种挂载分布。")

    with Session(engine) as session:
        col1, col2, col3, col4 = st.columns(4)
        lang_count = session.query(Language).count()
        word_count = session.query(Word).count()
        concept_count = session.query(Concept).count()
        def_count = session.query(ConceptDefinition).count()  # 🚀 新增释义统计

        col1.metric("🌐 激活语言数", f"{lang_count:,}")
        col2.metric("📌 核心物理词汇", f"{word_count:,}")
        col3.metric("🧠 概念节点", f"{concept_count:,}")
        col4.metric("📖 释义总数", f"{def_count:,}")

        st.divider()
        st.subheader("📈 语种词汇量分布")
        lang_stats = (
            session.query(Word.lang_id, func.count(Word.id).label("count"))
            .group_by(Word.lang_id)
            .all()
        )
        if lang_stats:
            df_stats = pd.DataFrame(
                lang_stats, columns=["语言 (lang_id)", "词汇量 (count)"]
            )
            df_stats.set_index("语言 (lang_id)", inplace=True)
            st.bar_chart(df_stats)
        else:
            st.info("尚无统计数据。")

elif page == "🧩 概念浏览器":
    st.title("🧩 概念浏览器")
    st.markdown("以概念为中心，查看各语言挂载词条及跨语言覆盖情况。")

    with Session(engine) as session:
        col_f1, col_f2 = st.columns([2, 3])
        fields = [
            r[0] for r in
            session.query(Concept.semantic_field)
            .distinct()
            .filter(Concept.semantic_field.isnot(None))
            .order_by(Concept.semantic_field)
            .all()
        ]
        selected_field = col_f1.selectbox("📂 语义场:", ["全部"] + fields)
        concept_search = col_f2.text_input("🔍 搜索概念 Gloss:")

        q = session.query(Concept).filter(Concept.curation_status != "suppressed")
        if selected_field != "全部":
            q = q.filter(Concept.semantic_field == selected_field)
        if concept_search:
            q = q.filter(Concept.gloss.ilike(f"%{concept_search}%"))

        concepts = q.order_by(Concept.cross_lingual_coverage.desc().nullslast()).limit(300).all()

        if not concepts:
            st.info("未找到匹配的概念。")
        else:
            concept_options = {
                f"{c.gloss}  [{(c.cross_lingual_coverage or 0):.0%}]  —  {c.id}": c
                for c in concepts
            }
            selected_label = st.selectbox("选择概念:", list(concept_options.keys()))
            selected_concept = concept_options[selected_label]

            st.divider()
            m1, m2, m3, m4 = st.columns(4)
            m1.metric("概念 ID", selected_concept.id)
            m2.metric("通用词性", selected_concept.universal_pos)
            m3.metric("语义场", selected_concept.semantic_field or "—")
            m4.metric("网络覆盖率 (含翻译推断)", f"{(selected_concept.cross_lingual_coverage or 0):.1%}",
                      help="由 compute_cross_lingual_scores 计算，包含翻译网络中推断的覆盖，可能高于实际入库词数")
            if selected_concept.definition:
                st.caption(f"📝 {selected_concept.definition}")

            # 各语言挂载词条
            stmt = (
                select(
                    Word.lang_id, Word.lemma, Word.pos,
                    Word.ipa, Word.romanization, Word.traits,
                )
                .join(WordSense, Word.id == WordSense.word_id)
                .where(WordSense.concept_id == selected_concept.id)
                .order_by(Word.lang_id, Word.lemma)
            )
            all_rows = session.execute(stmt).all()
            rows = [r for r in all_rows if not _is_word_suppressed(r.lang_id, r.lemma)]

            # 覆盖矩阵 header — 以激活语言为分母，计算真实 PG 词条覆盖率
            from data_forge.pipeline.config_loader import load_active_sprint_languages
            active_lang_ids = [lc["lang_id"] for lc in load_active_sprint_languages()]
            mounted_langs = {r.lang_id for r in rows}
            real_cov = len(mounted_langs) / len(active_lang_ids) if active_lang_ids else 0.0
            # 用真实 PG 覆盖率覆盖 DB 存储的（基于翻译网络的）虚高分数
            m4.metric("跨语言覆盖率 (实际)", f"{real_cov:.1%}")

            st.markdown("#### 语言覆盖状态")
            if active_lang_ids:
                lang_cols = st.columns(len(active_lang_ids))
                for i, lang in enumerate(active_lang_ids):
                    if lang in mounted_langs:
                        lang_cols[i].success(f"✅ {lang}")
                    else:
                        lang_cols[i].error(f"❌ {lang}")

            st.divider()
            if rows:
                st.markdown(f"#### 挂载词条 ({len(rows)} 条)")
                df_concept = pd.DataFrame(
                    [
                        (r.lang_id, r.lemma, r.pos, r.ipa or "—", r.romanization or "—")
                        for r in rows
                    ],
                    columns=["语言", "词形", "词性", "IPA 音标", "罗马字"],
                )
                st.dataframe(df_concept, use_container_width=True, hide_index=True)

                # 快速屏蔽词条
                with st.expander("🚫 屏蔽该概念下的某个词条"):
                    suppress_lang = st.selectbox(
                        "语言:", sorted({r.lang_id for r in rows}), key="cbs_lang"
                    )
                    lang_words = [r.lemma for r in rows if r.lang_id == suppress_lang]
                    suppress_lemma = st.selectbox("词形:", lang_words, key="cbs_lemma")
                    suppress_w_reason = st.text_input("屏蔽原因:", key="cbs_reason")
                    if st.button("🚫 屏蔽此词条", key="cbs_btn"):
                        suppress_word(suppress_lang, suppress_lemma, suppress_w_reason)
                        st.cache_data.clear()
                        st.success(f"已写入补丁文件，下次 ETL 构建生效: [{suppress_lang}] {suppress_lemma}")
                        st.rerun()

            else:
                st.warning("此概念暂无任何语言的词条挂载。")

            # 屏蔽当前概念
            st.divider()
            if _is_concept_suppressed(selected_concept.id):
                if st.button("🔄 恢复此概念", key="restore_concept_btn"):
                    restore_concept(selected_concept.id)
                    st.cache_data.clear()
                    st.success(f"已恢复: {selected_concept.gloss}")
                    st.rerun()
            else:
                suppress_c_reason = st.text_input("屏蔽原因 (可选):", key="suppress_concept_reason")
                if st.button("🚫 屏蔽此概念", key="suppress_concept_btn"):
                    suppress_concept(selected_concept.id, suppress_c_reason)
                    st.cache_data.clear()
                    st.success(f"已写入补丁文件，下次 ETL 构建生效: {selected_concept.gloss}")
                    st.rerun()

elif page == "📖 词库检索":
    st.title("📖 词库深度检索")

    with Session(engine) as session:
        col1, col2, col3 = st.columns(3)

        available_langs = [r[0] for r in session.query(Word.lang_id).distinct().all()]
        available_pos = [r[0] for r in session.query(Word.pos).distinct().all()]

        selected_lang = col1.selectbox("🌐 筛选语言:", ["全部"] + available_langs)
        selected_pos = col2.selectbox("🏷️ 筛选词性:", ["全部"] + available_pos)
        search_query = col3.text_input("🔍 搜索单词 (支持模糊匹配):")

        # 🚀 主查询：拉取单词基本信息，包括音标、拼音、音频链接，以及关键的 sense_id
        stmt = (
            select(
                Word.id.label("word_id"),
                Word.lang_id.label("语言"),
                Word.lemma.label("单词"),
                Word.pos.label("词性"),
                Word.ipa.label("音标"),
                Word.romanization.label("拼音"),
                Word.audio_url.label("音频"),
                Word.traits.label("traits"),
                Concept.gloss.label("关联概念"),
                Concept.id.label("concept_id"),
                WordSense.id.label("sense_id"),
                Word.source_name.label("数据源"),
                Word.source_reference.label("溯源 Hash"),
            )
            .join(WordSense, Word.id == WordSense.word_id)
            .join(Concept, WordSense.concept_id == Concept.id)
        )

        if selected_lang != "全部":
            stmt = stmt.filter(Word.lang_id == selected_lang)
        if selected_pos != "全部":
            stmt = stmt.filter(Word.pos == selected_pos)
        if search_query:
            stmt = stmt.filter(Word.lemma.ilike(f"%{search_query}%"))

        stmt = stmt.limit(200)
        all_results = session.execute(stmt).all()
        results = [r for r in all_results if not _is_word_suppressed(r.语言, r.单词)]

        if results:
            st.success(f"找到 {len(results)} 条词条。点击行查看详情 👇")
            display_cols = ["语言", "单词", "词性", "音标", "关联概念"]
            df = pd.DataFrame(results)
            display_df = df[display_cols]

            selection_event = st.dataframe(
                display_df,
                use_container_width=True,
                hide_index=True,
                on_select="rerun",
                selection_mode="single-row",
            )

            selected_rows = selection_event.selection.rows

            if selected_rows:
                selected_idx = selected_rows[0]
                row_data = df.iloc[selected_idx]

                st.divider()
                st.subheader(f"🔍 词条详情: {row_data['单词']}")

                # ⬇️ 顶级信息区 (加入发音)
                detail_col1, detail_col2 = st.columns(2)
                with detail_col1:
                    st.markdown(f"**🔹 物理词形 (Lemma):** `{row_data['单词']}`")
                    st.markdown(f"**🔹 语言 (Lang ID):** `{row_data['语言']}`")
                    st.markdown(f"**🔹 词性 (POS):** `{row_data['词性']}`")
                    st.markdown(f"🗣️ **宽式音标 (IPA):** `{row_data['音标'] or '暂无'}`")
                    st.markdown(f"💬 **拼音 (Romanization):** `{row_data['拼音'] or '暂无'}`")

                    if row_data["音频"]:
                        audio_val = row_data["音频"]
                        # 检查是否已经是完整的 URL
                        if audio_val.startswith("http"):
                            st.audio(audio_val)
                        else:
                            # 🚀 架构师魔法：动态拼接 Wikimedia Commons 的官方直链 API
                            import urllib.parse

                            safe_filename = urllib.parse.quote(audio_val)
                            wiki_url = f"https://commons.wikimedia.org/wiki/Special:FilePath/{safe_filename}"
                            try:
                                st.audio(wiki_url)
                            except Exception as e:
                                st.warning(f"无法加载音频流: {audio_val}")

                with detail_col2:
                    st.markdown(f"**🧠 关联概念:** `{row_data['关联概念']}`")
                    st.markdown(f"**📦 数据来源:** `{row_data['数据源']}`")
                    if row_data['溯源 Hash']:
                        st.markdown(f"**🧬 溯源指纹:** `{str(row_data['溯源 Hash'])[:15]}...`")

                    traits = row_data["traits"] or {}
                    if traits:
                        with st.expander("📋 扩展元数据"):
                            if traits.get("etymology"):
                                st.markdown(f"**词源:** {traits['etymology']}")
                            if traits.get("categories"):
                                st.markdown(f"**类别:** {', '.join(str(c) for c in traits['categories'])}")
                            if traits.get("tags"):
                                st.markdown(f"**语法标签:** {', '.join(str(t) for t in traits['tags'])}")

                    # 屏蔽按钮
                    st.divider()
                    suppress_reason_wd = st.text_input("屏蔽原因:", key="wd_suppress_reason")
                    if st.button("🚫 屏蔽此词条", key="wd_suppress_btn"):
                        suppress_word(str(row_data["语言"]), str(row_data["单词"]), suppress_reason_wd)
                        st.cache_data.clear()
                        st.success(
                            f"已写入补丁文件，下次 ETL 构建生效: "
                            f"[{row_data['语言']}] {row_data['单词']}"
                        )
                        st.rerun()

                st.divider()

                sense_id_native = int(row_data["sense_id"])
                word_id_native = int(row_data["word_id"])

                # 释义
                st.markdown("### 📖 释义")
                defs = session.execute(
                    select(ConceptDefinition.definition_text).where(
                        ConceptDefinition.word_sense_id == sense_id_native
                    )
                ).scalars().all()
                if defs:
                    for i, d in enumerate(defs, 1):
                        st.markdown(f"{i}. {d}")
                else:
                    st.info("暂无释义。")

                # 变位表 (WordInflection)
                inflections = session.execute(
                    select(WordInflection.inflected_form, WordInflection.ud_features)
                    .where(WordInflection.word_id == word_id_native)
                    .limit(50)
                ).all()
                if inflections:
                    with st.expander(f"🔡 变位表 ({len(inflections)} 条)"):
                        df_infl = pd.DataFrame(
                            [
                                (r.inflected_form, ", ".join(r.ud_features.get("tags", [])))
                                for r in inflections
                            ],
                            columns=["变位形式", "语法特征"],
                        )
                        st.dataframe(df_infl, use_container_width=True, hide_index=True)

                # 例句
                st.markdown("### 💬 例句")
                examples = session.execute(
                    select(ExampleSentence.text, ExampleSentence.translation_text)
                    .join(SentenceWordLink, ExampleSentence.id == SentenceWordLink.sentence_id)
                    .where(SentenceWordLink.word_id == word_id_native)
                ).all()
                if examples:
                    for ex in examples:
                        st.markdown(f"- **{ex.text}**")
                        if ex.translation_text:
                            st.caption(f"  *{ex.translation_text}*")
                else:
                    st.info("暂无例句。")

        else:
            st.warning("未找到匹配词汇。")

elif page == "🔧 手动补丁":
    st.title("🔧 手动补丁管理")
    st.markdown(
        "屏蔽列表保存为 `patches/` 目录下的 YAML 文件，由 **git 追踪**。\n"
        "下次 ETL 构建时自动生效：被屏蔽的数据将从 MongoDB \$in 过滤排除并从 PG 删除。"
    )

    tab1, tab2, tab3 = st.tabs(["🚫 屏蔽单词", "🚫 屏蔽概念", "📊 已屏蔽列表"])

    with tab1:
        st.subheader("屏蔽单词")
        with Session(engine) as session:
            avail_langs = [r[0] for r in session.query(Word.lang_id).distinct().all()]
            patch_lang = st.selectbox("语言:", avail_langs, key="patch_lang")
            patch_word_q = st.text_input("搜索词形:", key="patch_word_q")

            if patch_word_q:
                candidates = session.execute(
                    select(Word.id, Word.lemma, Word.pos, Word.lang_id)
                    .where(Word.lang_id == patch_lang)
                    .where(Word.lemma.ilike(f"%{patch_word_q}%"))
                    .limit(50)
                ).all()
                if candidates:
                    options = {f"{r.lemma} [{r.pos}]": r.lemma for r in candidates}
                    chosen_label = st.selectbox("选择词条:", list(options.keys()), key="patch_word_select")
                    chosen_lemma = options[chosen_label]
                    reason = st.text_input("屏蔽原因 (可选):", key="patch_word_reason")
                    if st.button("🚫 确认屏蔽", type="primary", key="patch_word_btn"):
                        suppress_word(patch_lang, chosen_lemma, reason)
                        st.cache_data.clear()
                        st.success(f"已写入补丁文件，下次构建生效: [{patch_lang}] {chosen_lemma}")
                        st.rerun()
                else:
                    st.info("未找到匹配词条。")

    with tab2:
        st.subheader("屏蔽概念")
        with Session(engine) as session:
            concept_q = st.text_input("搜索概念 Gloss:", key="patch_concept_q")
            if concept_q:
                concept_candidates = (
                    session.query(Concept)
                    .filter(Concept.gloss.ilike(f"%{concept_q}%"))
                    .limit(50).all()
                )
                if concept_candidates:
                    c_opts = {f"{c.gloss}  ({c.id})": c for c in concept_candidates}
                    chosen_c_label = st.selectbox("选择概念:", list(c_opts.keys()), key="patch_concept_select")
                    chosen_c = c_opts[chosen_c_label]
                    c_reason = st.text_input("屏蔽原因 (可选):", key="patch_concept_reason")
                    link_count = session.query(WordSense).filter(WordSense.concept_id == chosen_c.id).count()
                    st.warning(f"⚠️ 此概念目前有 {link_count} 条词义关联，屏蔽将在下次构建时清除。")
                    if st.button("🚫 确认屏蔽", type="primary", key="patch_concept_btn"):
                        suppress_concept(chosen_c.id, c_reason)
                        st.cache_data.clear()
                        st.success(f"已写入补丁文件，下次构建生效: {chosen_c.gloss}")
                        st.rerun()
                else:
                    st.info("未找到匹配概念。")

    with tab3:
        st.subheader("已屏蔽列表")
        sc_list = list_suppressed_concepts()
        sw_list = list_suppressed_words()

        st.markdown(f"**概念 ({len(sc_list)} 个)**")
        for entry in sc_list:
            col_a, col_b = st.columns([5, 1])
            col_a.markdown(
                f"- `{entry['concept_id']}`  —  {entry.get('reason', '')}  "
                f"_({entry.get('suppressed_at', '')})_"
            )
            if col_b.button("恢复", key=f"rc_{entry['concept_id']}"):
                restore_concept(entry["concept_id"])
                st.cache_data.clear()
                st.rerun()

        st.divider()
        st.markdown(f"**单词 ({len(sw_list)} 条)**")
        for entry in sw_list:
            col_a, col_b = st.columns([5, 1])
            col_a.markdown(
                f"- `{entry['lang_id']}`  **{entry['lemma']}**  —  "
                f"{entry.get('reason', '')}  _({entry.get('suppressed_at', '')})_"
            )
            if col_b.button("恢复", key=f"rw_{entry['lang_id']}_{entry['lemma']}"):
                restore_word(entry["lang_id"], entry["lemma"])
                st.cache_data.clear()
                st.rerun()

elif page == "🗑️ 死信队列 (DLQ)":
    st.title("🗑️ 死信队列 (DLQ) 监控")
    st.markdown("记录所有 Pydantic 校验失败或概念对齐失败的词条，供人工审查。")

    with Session(engine) as session:
        col1, col2 = st.columns(2)
        total_dlq = session.query(UnresolvedAlignment).count()
        col1.metric("DLQ 总量", f"{total_dlq:,}")

        lang_dlq = (
            session.query(
                UnresolvedAlignment.lang_id,
                func.count(UnresolvedAlignment.id).label("count"),
            )
            .group_by(UnresolvedAlignment.lang_id)
            .all()
        )
        col2.metric("涉及语言数", len(lang_dlq))

        st.divider()
        st.subheader("🔍 DLQ 检索")
        dlq_lang = st.selectbox(
            "筛选语言:", ["全部"] + [r[0] for r in lang_dlq], key="dlq_lang"
        )
        dlq_limit = st.slider("显示条数:", 50, 500, 100, key="dlq_limit")

        dlq_stmt = select(
            UnresolvedAlignment.concept_id,
            UnresolvedAlignment.lang_id,
            UnresolvedAlignment.failed_word_form,
            UnresolvedAlignment.gloss,
            UnresolvedAlignment.source_reference,
        )
        if dlq_lang != "全部":
            dlq_stmt = dlq_stmt.where(UnresolvedAlignment.lang_id == dlq_lang)
        dlq_stmt = dlq_stmt.limit(dlq_limit)

        dlq_rows = session.execute(dlq_stmt).all()
        if dlq_rows:
            df_dlq = pd.DataFrame(
                dlq_rows, columns=["概念 ID", "语言", "失败词形", "Gloss", "溯源指纹"]
            )
            st.dataframe(df_dlq, use_container_width=True, hide_index=True)
        else:
            st.success("🎉 DLQ 为空，数据质量完美！")

elif page == "🔍 概念缺失检查表":
    import csv
    from collections import defaultdict as _defaultdict
    from pathlib import Path as _Path
    from langcode_turner import langcode_turner as _lct
    from data_forge.pipeline.config_loader import load_active_sprint_languages

    st.title("🔍 概念缺失检查表")
    st.markdown(
        "列出在至少一个激活语言中**缺失词条**的概念，并对照 Concepticon map 文件及队列表 "
        "(`concepticon_raw_mappings`) 逐层追溯管线漏洞。\n\n"
        "**状态说明：** 🔴 map✓ 队列✓ → kaikki 未命中 &nbsp;|&nbsp; "
        "🟠 map✓ 队列✗ → seeder 漏洞 &nbsp;|&nbsp; "
        "🟡 map✗ 队列✓ → 翻译挖掘路径,kaikki 未命中 &nbsp;|&nbsp; "
        "⚫ 完全无数据"
    )

    _MAPPINGS_DIR = _Path(__file__).resolve().parents[3] / "concepticon-data" / "mappings"

    @st.cache_data(ttl=300, show_spinner=False)
    def _build_map_lookup(lang_ids: tuple) -> dict:
        """TSV 文件解析缓存：lang_id → {concept_id → [(priority, word_form)]}"""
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
    def _build_missing_table(lang_ids: tuple) -> pd.DataFrame:
        """查询 PG，返回缺失词条的 DataFrame。"""
        lang_list = list(lang_ids)
        with Session(engine) as session:
            all_concepts = session.execute(
                select(Concept.id, Concept.gloss)
                .where(Concept.curation_status != "suppressed")
                .order_by(Concept.id)
            ).all()

            mounted = session.execute(
                select(WordSense.concept_id, Word.lang_id)
                .join(Word, Word.id == WordSense.word_id)
                .where(Word.lang_id.in_(lang_list))
                .distinct()
            ).all()
            mounted_set = {(r.concept_id, r.lang_id) for r in mounted}

        missing_cids: set = set()
        missing_pairs: list = []
        for cid, gloss in all_concepts:
            for lid in lang_list:
                if (cid, lid) not in mounted_set:
                    missing_pairs.append((cid, gloss or "", lid))
                    missing_cids.add(cid)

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
                    .where(ConcepticonRawMapping.lang_id.in_(lang_list))
                    .order_by(ConcepticonRawMapping.priority.desc())
                ).all()
            for r in crm_rows:
                crm_lookup[(r.concept_id, r.lang_id)].append(
                    f"{r.word_form}(p{r.priority})"
                )

        records = []
        for cid, gloss, lid in missing_pairs:
            crm = crm_lookup.get((cid, lid), [])
            records.append({
                "concept_id": cid,
                "gloss": gloss,
                "lang_id": lid,
                "crm_words": " | ".join(crm[:5]),
            })

        return pd.DataFrame(records) if records else pd.DataFrame(
            columns=["concept_id", "gloss", "lang_id", "crm_words"]
        )

    # ── 控制区 ────────────────────────────────────────────────────
    _act_conf = load_active_sprint_languages()
    _all_check_langs = [lc["lang_id"] for lc in _act_conf if lc["lang_id"] != "eng"]

    _c1, _c2 = st.columns([3, 4])
    _sel_langs = _c1.multiselect("🌐 检查语言:", _all_check_langs, default=_all_check_langs)
    _gloss_q = _c2.text_input("🔍 过滤 Gloss（英文）:")
    _cid_q = _c2.text_input("🔍 过滤概念 ID（如 CICON_3349）:", key="cid_filter")

    _f1, _f2 = st.columns(2)
    _only_map = _f1.checkbox(
        "仅显示有 map 文件记录的", value=True,
        help="Concepticon 社区 Tier-1 词形锚点，有记录才值得深查"
    )
    _only_crm = _f2.checkbox(
        "仅显示已入队列 (concepticon_raw_mappings) 的",
        help="已入队列说明 seeder/miner 已处理，漏洞在 MongoDB 命中环节"
    )

    if not _sel_langs:
        st.info("请选择至少一个语言。")
        st.stop()

    _lang_tuple = tuple(sorted(_sel_langs))

    with st.spinner("加载数据中…"):
        _map_lk = _build_map_lookup(_lang_tuple)
        _df = _build_missing_table(_lang_tuple)

    # 过滤
    if _gloss_q:
        _df = _df[_df["gloss"].str.contains(_gloss_q, case=False, na=False)]
    if _cid_q:
        _df = _df[_df["concept_id"].str.contains(_cid_q.strip(), case=False, na=False)]

    # 注入 map 词形列
    def _get_map_words(row) -> str:
        entries = _map_lk.get(row["lang_id"], {}).get(row["concept_id"], [])
        return " | ".join(
            f"{wf}(p{p})" for p, wf in sorted(entries, key=lambda x: x[0], reverse=True)[:5]
        ) if entries else ""

    _df["map_words"] = _df.apply(_get_map_words, axis=1)

    # 诊断状态列
    def _status(row) -> str:
        has_map = bool(row["map_words"])
        has_crm = bool(row["crm_words"])
        if has_map and has_crm:
            return "🔴 管线末端漏洞 (map✓ 队列✓)"
        if has_map and not has_crm:
            return "🟠 seeder 漏洞 (map✓ 队列✗)"
        if not has_map and has_crm:
            return "🟡 翻译挖掘路径,kaikki 未命中"
        return "⚫ 完全无数据"

    _df["状态"] = _df.apply(_status, axis=1)

    # 应用复选框过滤
    if _only_map:
        _df = _df[_df["map_words"] != ""]
    if _only_crm:
        _df = _df[_df["crm_words"] != ""]

    # 指标行
    _m1, _m2, _m3, _m4 = st.columns(4)
    _m1.metric("缺失条目数", f"{len(_df):,}")
    _m2.metric("有 map 记录", f"{(_df['map_words'] != '').sum():,}")
    _m3.metric("已入队列", f"{(_df['crm_words'] != '').sum():,}")
    _m4.metric("管线末端漏洞", f"{_df['状态'].str.contains('末端').sum():,}")

    st.divider()

    if _df.empty:
        st.success("🎉 所有概念在所选语言 + 过滤条件下均有词条！")
    else:
        _display = _df.rename(columns={
            "concept_id": "概念 ID",
            "gloss": "英文 Gloss",
            "lang_id": "缺失语言",
            "map_words": "map 文件词形",
            "crm_words": "已入队词形",
        })[["概念 ID", "英文 Gloss", "缺失语言", "map 文件词形", "已入队词形", "状态"]]
        st.dataframe(_display, use_container_width=True, hide_index=True, height=600)

    if st.button("🔄 刷新数据", key="checker_refresh"):
        st.cache_data.clear()
        st.rerun()

    # ── MongoDB 深度诊断区 ────────────────────────────────────────
    st.divider()
    st.markdown("#### 🔬 MongoDB 深度诊断")
    st.caption(
        "对单条缺失记录做 `kaikki_raw_{lang}` 层探测，逐一排查漏洞原因：\n"
        "① 词形不存在 ② 大小写不匹配 ③ lang_code 过滤排除 ④ 词性拒绝"
    )

    # 只对 🔴/🟠/🟡 状态的行才有意义
    _diag_df = _df[_df["crm_words"] != ""].copy() if not _df.empty else _df
    if _diag_df.empty:
        st.info("没有可诊断的行（队列中无词形）。")
    else:
        _diag_options = [
            f"{row['concept_id']} | {row['lang_id']} — {row['gloss']}"
            for _, row in _diag_df.head(300).iterrows()
        ]
        _diag_sel = st.selectbox("选择待诊断行:", ["（请先选择）"] + _diag_options, key="diag_sel")

        if _diag_sel != "（请先选择）":
            _diag_cid = _diag_sel.split(" | ")[0].strip()
            _diag_lid = _diag_sel.split(" | ")[1].split(" — ")[0].strip()
            _diag_row = _diag_df[
                (_diag_df["concept_id"] == _diag_cid) & (_diag_df["lang_id"] == _diag_lid)
            ].iloc[0]

            # 收集所有候选词形（CRM + map 文件去重合并）
            _crm_raw = [f.split("(p")[0].strip() for f in str(_diag_row["crm_words"]).split(" | ") if f]
            _map_raw = [f.split("(p")[0].strip() for f in str(_diag_row["map_words"]).split(" | ") if f]
            _all_forms = list(dict.fromkeys(_crm_raw + _map_raw))  # 保留顺序去重

            st.markdown(
                f"**概念：** `{_diag_cid}` — *{_diag_row['gloss']}* &nbsp;|&nbsp; "
                f"**语言：** `{_diag_lid}` &nbsp;|&nbsp; "
                f"**探测词形：** `{'`, `'.join(_all_forms)}`"
            )

            # 取出该语言的 kaikki_lang_codes 过滤条件
            _act_conf2 = load_active_sprint_languages()
            _lang_conf2 = next((lc for lc in _act_conf2 if lc["lang_id"] == _diag_lid), {})
            _kaikki_codes = _lang_conf2.get("kaikki_lang_codes", [])

            mongo_db = get_mongo_client()["openlex_lake"]
            _probe_col = mongo_db[f"kaikki_raw_{_diag_lid}"]

            _probe_records = []
            for wf in _all_forms:
                # 精确匹配（提取器实际行为）
                exact_docs = list(
                    _probe_col.find({"word": wf}, {"word": 1, "pos": 1, "lang_code": 1, "_id": 0}).limit(3)
                )
                # 大小写不敏感匹配（揭露大小写 bug）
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
                            "实际词形": actual_word,
                            "pos": pos_val,
                            "lang_code": lc_val,
                            "lang_code 过滤": f"{'✅ 通过' if lc_ok else '❌ 被排除'} {_kaikki_codes or '(无限制)'}",
                            "漏洞原因": reason,
                        })

            _probe_df = pd.DataFrame(_probe_records)
            st.dataframe(_probe_df, use_container_width=True, hide_index=True)

            # 显示漏洞归因摘要
            _reasons = _probe_df["漏洞原因"].tolist()
            if all("无此词" in r for r in _reasons):
                st.warning(
                    "⚫ **根因：kaikki 无此词条。** 需依赖 Pass2（英文翻译网络）或手动补丁填入。"
                )
            elif any("大小写" in r for r in _reasons):
                st.error(
                    "🟡 **根因：大小写不匹配。** MongoDB 存储词形与 concept_map 小写键不一致，"
                    "通常是因为 kaikki 中该词首字母大写（如专有名词）。"
                )
            elif any("lang_code 被过滤" in r for r in _reasons):
                st.error(
                    f"🟠 **根因：lang_code 过滤。** kaikki 文档的 `lang_code` 字段 "
                    f"不在激活配置 `{_kaikki_codes}` 中，被 word_extractor 排除。"
                )
            else:
                st.info(
                    "🔴 **词形存在且未被过滤。** 可能原因：ETL 未重跑、词性拒绝、或 Pass2 未构建。"
                    "请重新运行 `mongo_to_pg_words` 资产。"
                )

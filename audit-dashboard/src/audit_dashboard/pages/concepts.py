import streamlit as st
import pandas as pd
from sqlalchemy.orm import Session
from sqlalchemy import select

from openlex_core.models_pg import Word, WordSense, Concept


def render(engine, is_word_suppressed_fn, is_concept_suppressed_fn, suppress_word_fn, restore_word_fn, suppress_concept_fn, restore_concept_fn):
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
            return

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
        rows = [r for r in all_rows if not is_word_suppressed_fn(r.lang_id, r.lemma)]

        from data_forge.pipeline.config_loader import load_active_sprint_languages
        active_lang_ids = [lc["lang_id"] for lc in load_active_sprint_languages()]
        mounted_langs = {r.lang_id for r in rows}
        real_cov = len(mounted_langs) / len(active_lang_ids) if active_lang_ids else 0.0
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

            with st.expander("🚫 屏蔽该概念下的某个词条"):
                suppress_lang = st.selectbox(
                    "语言:", sorted({r.lang_id for r in rows}), key="cbs_lang"
                )
                lang_words = [r.lemma for r in rows if r.lang_id == suppress_lang]
                suppress_lemma = st.selectbox("词形:", lang_words, key="cbs_lemma")
                suppress_w_reason = st.text_input("屏蔽原因:", key="cbs_reason")
                if st.button("🚫 屏蔽此词条", key="cbs_btn"):
                    suppress_word_fn(suppress_lang, suppress_lemma, suppress_w_reason)
                    st.cache_data.clear()
                    st.success(f"已写入补丁文件，下次 ETL 构建生效: [{suppress_lang}] {suppress_lemma}")
                    st.rerun()
        else:
            st.warning("此概念暂无任何语言的词条挂载。")

        st.divider()
        if is_concept_suppressed_fn(selected_concept.id):
            if st.button("🔄 恢复此概念", key="restore_concept_btn"):
                restore_concept_fn(selected_concept.id)
                st.cache_data.clear()
                st.success(f"已恢复: {selected_concept.gloss}")
                st.rerun()
        else:
            suppress_c_reason = st.text_input("屏蔽原因 (可选):", key="suppress_concept_reason")
            if st.button("🚫 屏蔽此概念", key="suppress_concept_btn"):
                suppress_concept_fn(selected_concept.id, suppress_c_reason)
                st.cache_data.clear()
                st.success(f"已写入补丁文件，下次 ETL 构建生效: {selected_concept.gloss}")
                st.rerun()

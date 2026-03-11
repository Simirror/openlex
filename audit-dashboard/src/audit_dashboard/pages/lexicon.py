import streamlit as st
import pandas as pd
from sqlalchemy.orm import Session
from sqlalchemy import select

from openlex_core.models_pg import (
    Word, WordSense, WordInflection, Concept,
    ConceptDefinition, ExampleSentence, SentenceWordLink,
)


def render(engine, is_word_suppressed_fn, suppress_word_fn):
    st.title("📖 词库深度检索")

    with Session(engine) as session:
        col1, col2, col3 = st.columns(3)

        available_langs = [r[0] for r in session.query(Word.lang_id).distinct().all()]
        available_pos = [r[0] for r in session.query(Word.pos).distinct().all()]

        selected_lang = col1.selectbox("🌐 筛选语言:", ["全部"] + available_langs)
        selected_pos = col2.selectbox("🏷️ 筛选词性:", ["全部"] + available_pos)
        search_query = col3.text_input("🔍 搜索单词 (支持模糊匹配):")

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
        results = [r for r in all_results if not is_word_suppressed_fn(r.语言, r.单词)]

        if not results:
            st.warning("未找到匹配词汇。")
            return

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
        if not selected_rows:
            return

        selected_idx = selected_rows[0]
        row_data = df.iloc[selected_idx]

        st.divider()
        st.subheader(f"🔍 词条详情: {row_data['单词']}")

        detail_col1, detail_col2 = st.columns(2)
        with detail_col1:
            st.markdown(f"**🔹 物理词形 (Lemma):** `{row_data['单词']}`")
            st.markdown(f"**🔹 语言 (Lang ID):** `{row_data['语言']}`")
            st.markdown(f"**🔹 词性 (POS):** `{row_data['词性']}`")
            st.markdown(f"🗣️ **宽式音标 (IPA):** `{row_data['音标'] or '暂无'}`")
            st.markdown(f"💬 **拼音 (Romanization):** `{row_data['拼音'] or '暂无'}`")

            if row_data["音频"]:
                audio_val = row_data["音频"]
                if audio_val.startswith("http"):
                    st.audio(audio_val)
                else:
                    import urllib.parse
                    safe_filename = urllib.parse.quote(audio_val)
                    wiki_url = f"https://commons.wikimedia.org/wiki/Special:FilePath/{safe_filename}"
                    try:
                        st.audio(wiki_url)
                    except Exception:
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

            st.divider()
            suppress_reason_wd = st.text_input("屏蔽原因:", key="wd_suppress_reason")
            if st.button("🚫 屏蔽此词条", key="wd_suppress_btn"):
                suppress_word_fn(str(row_data["语言"]), str(row_data["单词"]), suppress_reason_wd)
                st.cache_data.clear()
                st.success(
                    f"已写入补丁文件，下次 ETL 构建生效: "
                    f"[{row_data['语言']}] {row_data['单词']}"
                )
                st.rerun()

        st.divider()

        sense_id_native = int(row_data["sense_id"])
        word_id_native = int(row_data["word_id"])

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

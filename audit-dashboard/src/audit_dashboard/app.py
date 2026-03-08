"""
OpenLex v3.2 - 审计控制台 (Audit Dashboard) Max
架构师防线：全景监控、深度检索与数据治理。现已完全连通释义与例句血肉！
"""

import streamlit as st
import pandas as pd
from sqlalchemy import create_engine, select, func
from sqlalchemy.orm import Session

# 🚀 引入所有的物理真理表，包括新增的血肉表
from openlex_core.models_pg import (
    Word,
    WordSense,
    Concept,
    UnresolvedAlignment,
    Language,
    ConceptDefinition,
    ExampleSentence,
    SentenceWordLink,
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


engine = get_engine()

# ==========================================
# 1. 侧边栏导航
# ==========================================
st.sidebar.title("🛡️ OpenLex Prime")
st.sidebar.markdown("### 数据锻造指挥中心")
page = st.sidebar.radio(
    "🧭 导航面板",
    ["📊 锻造大盘概览", "📖 核心词库检索", "🧩 概念覆盖矩阵", "🗑️ 死信队列 (DLQ)"],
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
        col3.metric("🧠 概念真理节点", f"{concept_count:,}")
        col4.metric("📖 提纯释义总数", f"{def_count:,}", delta_color="normal")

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

elif page == "📖 核心词库检索":
    st.title("📖 核心词库深度检索")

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
                Word.ipa.label("音标"),         # IPA 宽式音标
                Word.romanization.label("拼音"),     # 拼音 / romanization
                Word.audio_url.label("音频"),  # 🚀 新增音频
                Concept.gloss.label("关联概念"),
                Concept.id.label("concept_id"),
                WordSense.id.label("sense_id"),  # 🚀 新增 sense_id 用于查询释义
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
        results = session.execute(stmt).all()

        if results:
            st.success(
                f"找到了 {len(results)} 条匹配记录。请单击表格中的某一行查看详细信息 👇"
            )
            # 在主表中隐藏掉那些太长的 ID 和 URL 列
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
                    st.markdown(f"**🧠 关联真理 (Concept):** `{row_data['关联概念']}`")
                    st.markdown(f"**📦 数据来源:** `{row_data['数据源']}`")
                    st.markdown(f"**🧬 溯源指纹:** `{row_data['溯源 Hash'][:15]}...`")

                st.divider()

                # ⬇️ 释义区 (通过 sense_id 查询 ConceptDefinition)
                st.markdown("### 📖 核心释义")
                # 🚀 架构师防线：将 numpy.int64 强转为 Python 原生 int
                sense_id_native = int(row_data["sense_id"])
                def_stmt = select(ConceptDefinition.definition_text).where(
                    ConceptDefinition.word_sense_id == sense_id_native
                )
                defs = session.execute(def_stmt).scalars().all()
                if defs:
                    for i, d in enumerate(defs, 1):
                        st.markdown(f"{i}. {d}")
                else:
                    st.info("Kaikki 数据源中未提取到此概念的有效释义。")

                # ⬇️ 例句区 (通过 word_id 联表查询 ExampleSentence)
                st.markdown("### 💬 例句")
                # 🚀 架构师防线：将 numpy.int64 强转为 Python 原生 int
                word_id_native = int(row_data["word_id"])
                ex_stmt = (
                    select(ExampleSentence.text, ExampleSentence.translation_text)
                    .join(
                        SentenceWordLink,
                        ExampleSentence.id == SentenceWordLink.sentence_id,
                    )
                    .where(SentenceWordLink.word_id == word_id_native)
                )

                examples = session.execute(ex_stmt).all()
                if examples:
                    for ex in examples:
                        st.markdown(f"- **{ex.text}**")
                        if ex.translation_text:
                            st.caption(f"  *翻译: {ex.translation_text}*")
                else:
                    st.info("暂无绑定的例句。")

        else:
            st.warning("未找到匹配的词汇。")

elif page == "🧩 概念覆盖矩阵":
    st.title("🧩 概念覆盖矩阵")
    st.info("功能开发中...")

elif page == "🗑️ 死信队列 (DLQ)":
    st.title("🗑️ 死信队列 (DLQ) 监控")
    # ... 省略代码，保持原有逻辑 ...
    st.info("请查看其他面板。")

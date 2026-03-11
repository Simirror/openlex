import streamlit as st
import pandas as pd
from sqlalchemy.orm import Session
from sqlalchemy import func

from openlex_core.models_pg import Language, Word, Concept, ConceptDefinition


def render(engine):
    st.title("📊 数据锻造大盘概览")
    st.markdown("监控 PostgreSQL 数仓的核心指标与多语种挂载分布。")

    with Session(engine) as session:
        col1, col2, col3, col4 = st.columns(4)
        lang_count = session.query(Language).count()
        word_count = session.query(Word).count()
        concept_count = session.query(Concept).count()
        def_count = session.query(ConceptDefinition).count()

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

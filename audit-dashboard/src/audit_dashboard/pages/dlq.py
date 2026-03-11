import streamlit as st
import pandas as pd
from sqlalchemy.orm import Session
from sqlalchemy import select, func

from openlex_core.models_pg import UnresolvedAlignment


def render(engine):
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

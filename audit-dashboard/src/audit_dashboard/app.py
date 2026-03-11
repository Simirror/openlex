"""
OpenLex v3.2 - 审计控制台 (Audit Dashboard) Max
架构师防线：全景监控、深度检索与数据治理。现已完全连通释义与例句血肉！
"""

import streamlit as st
from sqlalchemy import create_engine

from openlex_core.patches.loader import (
    suppress_concept, suppress_word,
    restore_concept, restore_word,
    list_suppressed_concepts, list_suppressed_words,
)

from audit_dashboard.pages import (
    overview, concepts, lexicon, patches, dlq,
    concept_checker, alphabets, phonetics,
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
    [
        "📊 锻造大盘概览",
        "🧩 概念浏览器",
        "📖 词库检索",
        "🔧 手动补丁",
        "🗑️ 死信队列 (DLQ)",
        "🔍 概念缺失诊断中心",
        "🔤 字母表管理",
        "🎤 音标学习",
    ],
)


# ==========================================
# 2. 页面路由逻辑
# ==========================================

if page == "📊 锻造大盘概览":
    overview.render(engine)
elif page == "🧩 概念浏览器":
    concepts.render(
        engine,
        _is_word_suppressed, _is_concept_suppressed,
        suppress_word, restore_word,
        suppress_concept, restore_concept,
    )
elif page == "📖 词库检索":
    lexicon.render(engine, _is_word_suppressed, suppress_word)
elif page == "🔧 手动补丁":
    patches.render(
        engine,
        suppress_word, suppress_concept, restore_concept, restore_word,
        list_suppressed_concepts, list_suppressed_words,
        _is_concept_suppressed,
    )
elif page == "🗑️ 死信队列 (DLQ)":
    dlq.render(engine)
elif page == "🔍 概念缺失诊断中心":
    concept_checker.render(
        engine, get_engine, _get_suppressed_sets,
        _is_concept_suppressed, suppress_concept,
    )
elif page == "🔤 字母表管理":
    alphabets.render(engine)
elif page == "🎤 音标学习":
    phonetics.render(engine)

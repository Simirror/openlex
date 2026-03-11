import streamlit as st
import pandas as pd
from sqlalchemy.orm import Session
from sqlalchemy import select

from openlex_core.models_pg import Word, WordSense, Concept, ConcepticonRawMapping


def render(engine, suppress_word_fn, suppress_concept_fn, restore_concept_fn, restore_word_fn,
           list_suppressed_concepts_fn, list_suppressed_words_fn, is_concept_suppressed_fn):
    st.title("🔧 手动补丁管理")
    st.markdown(
        "屏蔽列表保存为 `patches/` 目录下的 YAML 文件，由 **git 追踪**。\n"
        r"下次 ETL 构建时自动生效：被屏蔽的数据将从 MongoDB $in 过滤排除并从 PG 删除。"
    )

    tab1, tab2, tab3, tab4 = st.tabs(["🚫 屏蔽单词", "🚫 屏蔽概念", "📊 已屏蔽列表", "✏️ 手动补录翻译"])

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
                        suppress_word_fn(patch_lang, chosen_lemma, reason)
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
                        suppress_concept_fn(chosen_c.id, c_reason)
                        st.cache_data.clear()
                        st.success(f"已写入补丁文件，下次构建生效: {chosen_c.gloss}")
                        st.rerun()
                else:
                    st.info("未找到匹配概念。")

    with tab3:
        st.subheader("已屏蔽列表")
        sc_list = list_suppressed_concepts_fn()
        sw_list = list_suppressed_words_fn()

        st.markdown(f"**概念 ({len(sc_list)} 个)**")
        for entry in sc_list:
            col_a, col_b = st.columns([5, 1])
            col_a.markdown(
                f"- `{entry['concept_id']}`  —  {entry.get('reason', '')}  "
                f"_({entry.get('suppressed_at', '')})_"
            )
            if col_b.button("恢复", key=f"rc_{entry['concept_id']}"):
                restore_concept_fn(entry["concept_id"])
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
                restore_word_fn(entry["lang_id"], entry["lemma"])
                st.cache_data.clear()
                st.rerun()

    with tab4:
        st.subheader("✏️ 手动补录翻译映射 (CRM 直写)")
        st.markdown(
            "对 Kaikki 无法自动覆盖的概念（如亲属称谓细分、多词动词短语），"
            "可在此直接补录词形到 `concepticon_raw_mappings`（priority=80）。\n\n"
            "补录后**立即生效**于下次 `mongo_to_pg_words` 运行——无需等待完整 ETL。"
        )
        from sqlalchemy.dialects.postgresql import insert as _pg_insert
        from openlex_core.models_pydantic import ConcepticonRawMappingSchema
        from pydantic import ValidationError as _ValidationError

        _mc1, _mc2 = st.columns(2)
        _patch_cid = _mc1.text_input("概念 ID（如 CICON_170）:", key="crm_patch_cid").strip()
        _patch_lid = _mc2.selectbox(
            "目标语言:",
            ["fra", "spa", "rus", "est", "jpn", "zho", "eng"],
            key="crm_patch_lid",
        )
        _patch_wf = st.text_input("词形（本地语言，如 tante / тётя / 伯母）:", key="crm_patch_wf").strip()
        _patch_note = st.text_input("补录说明（可选）:", key="crm_patch_note")

        if _patch_cid:
            with Session(engine) as _s:
                _existing = _s.execute(
                    select(
                        ConcepticonRawMapping.lang_id,
                        ConcepticonRawMapping.word_form,
                        ConcepticonRawMapping.priority,
                    )
                    .where(ConcepticonRawMapping.concept_id == _patch_cid)
                    .order_by(ConcepticonRawMapping.priority.desc())
                ).all()
            if _existing:
                st.caption(f"📋 {_patch_cid} 现有映射：")
                st.dataframe(
                    pd.DataFrame(_existing, columns=["语言", "词形", "优先级"]),
                    use_container_width=True, hide_index=True, height=150,
                )
            else:
                st.caption(f"ℹ️ {_patch_cid} 尚无任何映射记录。")

        if st.button("💾 写入映射", type="primary", key="crm_patch_btn", disabled=not (_patch_cid and _patch_wf)):
            try:
                _valid = ConcepticonRawMappingSchema.model_validate({
                    "concept_id": _patch_cid,
                    "lang_id": _patch_lid,
                    "word_form": _patch_wf,
                    "priority": 80,
                })
                with Session(engine) as _s:
                    _stmt = _pg_insert(ConcepticonRawMapping).values([_valid.model_dump()])
                    _stmt = _stmt.on_conflict_do_update(
                        index_elements=["concept_id", "lang_id", "word_form"],
                        set_={"priority": _stmt.excluded.priority},
                    )
                    _s.execute(_stmt)
                    _s.commit()
                st.cache_data.clear()
                st.success(
                    f"✅ 已写入：`{_patch_cid}` [{_patch_lid}] → **{_patch_wf}**（priority=80）"
                    + (f"\n\n说明：{_patch_note}" if _patch_note else "")
                )
                st.rerun()
            except _ValidationError as _e:
                st.error(f"❌ 校验失败：{_e}")
            except Exception as _e:
                st.error(f"❌ 写入失败：{_e}")

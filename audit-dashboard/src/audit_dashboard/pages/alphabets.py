import streamlit as st
import pandas as pd
from sqlalchemy.orm import Session
from sqlalchemy import func, case

from openlex_core.models_pg import LanguageAlphabet, LanguageEquivalent


def render(engine):
    st.title("🔤 语言字母表管理")
    st.markdown(
        "查看各语言字母表（`language_alphabets`）与输入等价映射（`language_equivalents`）。\n"
        "数据由 `seed_language_alphabets_to_pg` 资产自动填充，此页面提供只读审查与覆盖率诊断。"
    )

    with Session(engine) as session:
        alpha_stats = (
            session.query(
                LanguageAlphabet.lang_id,
                func.count(LanguageAlphabet.id).label("total"),
                func.sum(case((LanguageAlphabet.phonetic.isnot(None), 1), else_=0)).label("with_ipa"),
                func.sum(case((LanguageAlphabet.audio_url.isnot(None), 1), else_=0)).label("with_audio"),
            )
            .group_by(LanguageAlphabet.lang_id)
            .all()
        )

    if not alpha_stats:
        st.warning(
            "⚠️ `language_alphabets` 表为空。\n\n"
            "请在 Dagster 中运行 **`seed_language_alphabets_to_pg`** 资产以填充数据。"
        )
        return

    st.subheader("📊 各语言字母表覆盖率")
    df_stats = pd.DataFrame(alpha_stats, columns=["语言", "字母总数", "有 IPA", "有音频"])
    df_stats["IPA 覆盖率"] = (df_stats["有 IPA"] / df_stats["字母总数"] * 100).round(1).astype(str) + "%"
    df_stats["音频覆盖率"] = (df_stats["有音频"] / df_stats["字母总数"] * 100).round(1).astype(str) + "%"
    st.dataframe(df_stats, use_container_width=True, hide_index=True)

    st.divider()

    avail_langs_alpha = sorted([r[0] for r in alpha_stats])
    sel_lang_alpha = st.selectbox("🌐 选择语言查看字母表:", avail_langs_alpha, key="alpha_lang_sel")

    tab_grid, tab_table, tab_equiv = st.tabs(["🎹 字母格视图", "📋 完整数据表", "🔀 输入等价映射"])

    with tab_grid:
        st.markdown(f"#### {sel_lang_alpha.upper()} 字母格")
        st.caption("🟢 有 IPA + 音频  🟡 仅 IPA  🔴 无 IPA  —  点击字母格查看详情")

        with Session(engine) as session:
            letters = (
                session.query(LanguageAlphabet)
                .filter(LanguageAlphabet.lang_id == sel_lang_alpha)
                .order_by(LanguageAlphabet.char)
                .all()
            )

        if not letters:
            st.info(f"该语言（{sel_lang_alpha}）暂无字母数据。")
        else:
            cols_per_row = 10
            rows_of_letters = [letters[i:i + cols_per_row] for i in range(0, len(letters), cols_per_row)]

            selected_letter = None
            for row_letters in rows_of_letters:
                grid_cols = st.columns(len(row_letters))
                for col, letter in zip(grid_cols, row_letters):
                    has_ipa = bool(letter.phonetic)
                    has_audio = bool(letter.audio_url)
                    if has_ipa and has_audio:
                        border_color = "#28a745"
                    elif has_ipa:
                        border_color = "#ffc107"
                    else:
                        border_color = "#dc3545"

                    display_char = letter.uppercase or letter.char.upper()
                    if col.button(
                        display_char,
                        key=f"alpha_btn_{sel_lang_alpha}_{letter.char}",
                        help=f"IPA: {letter.phonetic or '无'} | 音频: {'有' if has_audio else '无'}",
                    ):
                        selected_letter = letter

            if selected_letter:
                st.divider()
                d1, d2, d3, d4 = st.columns(4)
                d1.metric("字符 (小写)", selected_letter.char)
                d2.metric("字符 (大写)", selected_letter.uppercase or "—")
                d3.metric("元音", "是" if selected_letter.is_vowel else "否")
                d4.metric("IPA", selected_letter.phonetic or "—")

                if selected_letter.audio_url:
                    st.markdown(f"**🔊 音频 URL:**  `{selected_letter.audio_url}`")
                    if selected_letter.audio_url.startswith("http") and (
                        ".mp3" in selected_letter.audio_url or ".ogg" in selected_letter.audio_url
                    ):
                        st.audio(selected_letter.audio_url)
                    elif selected_letter.audio_url.startswith("https://translate.google"):
                        st.caption("📢 TTS 生成 URL（浏览器可直接访问播放）")
                        st.markdown(f"[点击播放]({selected_letter.audio_url})")
                else:
                    st.info("该字符暂无音频。")

    with tab_table:
        with Session(engine) as session:
            all_letters = (
                session.query(
                    LanguageAlphabet.char, LanguageAlphabet.uppercase,
                    LanguageAlphabet.is_vowel, LanguageAlphabet.phonetic, LanguageAlphabet.audio_url,
                )
                .filter(LanguageAlphabet.lang_id == sel_lang_alpha)
                .order_by(LanguageAlphabet.char)
                .all()
            )

        if all_letters:
            df_letters = pd.DataFrame(all_letters, columns=["字符", "大写", "是否元音", "IPA (phonetic)", "音频 URL"])
            df_letters["是否元音"] = df_letters["是否元音"].map({True: "✅", False: "—"})
            df_letters["音频状态"] = df_letters["音频 URL"].apply(
                lambda u: "🔊 Kaikki" if (u and "translate.google" not in u and u.startswith("http"))
                else ("📢 TTS" if (u and "translate.google" in u) else "❌ 无")
            )
            st.dataframe(
                df_letters[["字符", "大写", "是否元音", "IPA (phonetic)", "音频状态", "音频 URL"]],
                use_container_width=True, hide_index=True, height=600,
            )
        else:
            st.info("暂无数据。")

    with tab_equiv:
        st.markdown(f"#### {sel_lang_alpha.upper()} 输入等价映射")
        st.caption("玩家在游戏中可用 `from_char` 来代替 `to_char` 输入（如 `ss` → `ß`）。")

        with Session(engine) as session:
            equiv_rows = (
                session.query(LanguageEquivalent.from_char, LanguageEquivalent.to_char)
                .filter(LanguageEquivalent.lang_id == sel_lang_alpha)
                .order_by(LanguageEquivalent.from_char)
                .all()
            )

        if equiv_rows:
            df_equiv = pd.DataFrame(equiv_rows, columns=["玩家输入 (from_char)", "标准字符 (to_char)"])
            st.metric("等价映射总数", len(df_equiv))
            st.dataframe(df_equiv, use_container_width=True, hide_index=True, height=400)
        else:
            st.info(
                f"该语言（{sel_lang_alpha}）暂无输入等价映射。\n\n"
                "可在 `patches/lang_equivalents.yaml` 中为该语言添加映射条目，"
                "然后重新运行 `seed_language_alphabets_to_pg` 资产。"
            )

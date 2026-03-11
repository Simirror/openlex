import random
import streamlit as st
import pandas as pd
from sqlalchemy.orm import Session

from openlex_core.models_pg import LanguageAlphabet, Language


def render(engine):
    st.title("🎤 音标学习中心")
    st.markdown("对照 IPA 国际音标浏览各语言字母发音，支持音频播放与跨语言对比。")

    with Session(engine) as session:
        all_langs = session.query(Language.id, Language.native_name).all()
        avail_phon_langs = [r[0] for r in all_langs]

    if not avail_phon_langs:
        st.warning("⚠️ 暂无语言数据，请先运行种子资产。")
        return

    tab_learn, tab_compare, tab_quiz, tab_ipa = st.tabs([
        "📚 字母音标表", "🔄 跨语言对比", "🧩 记忆练习", "🔡 IPA 音标参考表"
    ])

    # ── Tab 1: 字母音标表 ─────────────────────────────────────────
    with tab_learn:
        lang_col, opt_col = st.columns([2, 3])
        with lang_col:
            sel_phon_lang = st.selectbox(
                "🌐 选择语言", avail_phon_langs, key="phon_lang_sel",
                format_func=lambda lid: next((r[1] for r in all_langs if r[0] == lid), lid)
            )
        with opt_col:
            show_vowels_only = st.checkbox("🔵 仅显示元音", key="phon_vowel_only")
            st.select_slider("每行列数", options=[4, 5, 6, 8, 10], value=6, key="phon_cols")

        with Session(engine) as session:
            q = session.query(LanguageAlphabet).filter(LanguageAlphabet.lang_id == sel_phon_lang)
            if show_vowels_only:
                q = q.filter(LanguageAlphabet.is_vowel == True)
            phon_letters = q.order_by(LanguageAlphabet.char).all()

        if not phon_letters:
            st.info(f"该语言（{sel_phon_lang}）暂无字母数据，请先运行 `seed_language_alphabets_to_pg`。")
        else:
            total = len(phon_letters)
            with_ipa = sum(1 for l in phon_letters if l.phonetic)
            with_audio = sum(1 for l in phon_letters if l.audio_url)
            m1, m2, m3 = st.columns(3)
            m1.metric("字母 / 音素总数", total)
            m2.metric("IPA 覆盖", f"{with_ipa}/{total}", f"{with_ipa/total*100:.0f}%")
            m3.metric("音频覆盖", f"{with_audio}/{total}", f"{with_audio/total*100:.0f}%")

            st.divider()

            card_html_parts = []
            for letter in phon_letters:
                display = letter.uppercase or letter.char.upper()
                ipa = letter.phonetic or "—"
                has_audio = bool(letter.audio_url)
                is_vowel = letter.is_vowel
                bg_color = "#e8f5e9" if is_vowel else "#f3f4f6"
                border = "#4caf50" if is_vowel else "#9e9e9e"
                audio_link = (
                    f'<a href="{letter.audio_url}" target="_blank" title="播放发音" '
                    f'style="text-decoration:none; font-size:1.1em;">🔊</a>'
                    if has_audio else '<span style="opacity:0.3">⬜</span>'
                )
                card_html_parts.append(
                    f'<div style="background:{bg_color}; border:2px solid {border}; border-radius:10px;'
                    f' padding:14px 8px 10px 8px; text-align:center; min-width:80px; flex:1 0 80px; max-width:120px;">'
                    f'<div style="font-size:2em; font-weight:bold; line-height:1.1">{display}</div>'
                    f'<div style="color:#555; font-size:0.82em; margin:2px 0 1px 0">{letter.char}</div>'
                    f'<div style="font-size:1.05em; color:#1565c0; font-family:monospace; margin:4px 0">{ipa}</div>'
                    f'<div style="margin-top:6px">{audio_link}</div>'
                    f'</div>'
                )

            st.markdown(
                '<div style="display:flex; flex-wrap:wrap; gap:10px; justify-content:flex-start; padding:8px 0">'
                + "".join(card_html_parts) + "</div>",
                unsafe_allow_html=True,
            )
            st.caption("🟢 绿框 = 元音 | 灰框 = 辅音 | 🔊 点击播放发音（需网络）| ⬜ 暂无音频")

    # ── Tab 2: 跨语言对比 ─────────────────────────────────────────
    with tab_compare:
        st.markdown("#### 选择多个语言进行 IPA 音标横向对比")
        compare_langs = st.multiselect(
            "选择语言（2-4 个）", avail_phon_langs, default=avail_phon_langs[:2],
            max_selections=4, key="phon_compare_langs",
            format_func=lambda lid: next((r[1] for r in all_langs if r[0] == lid), lid)
        )

        if len(compare_langs) < 2:
            st.info("请至少选择 2 个语言进行对比。")
        else:
            lang_data: dict[str, list] = {}
            with Session(engine) as session:
                for lid in compare_langs:
                    lang_data[lid] = (
                        session.query(LanguageAlphabet)
                        .filter(LanguageAlphabet.lang_id == lid)
                        .order_by(LanguageAlphabet.char)
                        .all()
                    )

            focus = st.radio("聚焦范围", ["所有", "仅元音", "仅辅音"], horizontal=True, key="phon_compare_focus")
            char_sets = [set(l.char for l in letters) for letters in lang_data.values()]
            common_chars = sorted(char_sets[0].union(*char_sets[1:]))

            rows = []
            for ch in common_chars:
                row: dict = {"字符": ch}
                is_vowel_any = is_consonant_any = False
                for lid in compare_langs:
                    match = next((l for l in lang_data[lid] if l.char == ch), None)
                    if match:
                        row[f"{lid} IPA"] = match.phonetic or "—"
                        row[f"{lid} 音频"] = "🔊" if match.audio_url else "—"
                        if match.is_vowel:
                            is_vowel_any = True
                        else:
                            is_consonant_any = True
                    else:
                        row[f"{lid} IPA"] = "∅"
                        row[f"{lid} 音频"] = "—"
                row["_vowel"] = is_vowel_any
                row["_consonant"] = is_consonant_any
                rows.append(row)

            df_compare = pd.DataFrame(rows)
            if focus == "仅元音":
                df_compare = df_compare[df_compare["_vowel"]]
            elif focus == "仅辅音":
                df_compare = df_compare[df_compare["_consonant"]]

            display_cols = ["字符"] + [c for c in df_compare.columns if "IPA" in c or "音频" in c]
            st.dataframe(df_compare[display_cols], use_container_width=True, hide_index=True, height=500)
            st.caption(f"∅ = 该语言无此字符  |  共 {len(df_compare)} 个字符参与对比")

    # ── Tab 3: 记忆练习 ───────────────────────────────────────────
    with tab_quiz:
        st.markdown("#### 🧩 音标记忆闪卡")
        st.caption("随机抽取一个字母，测试你是否记得它的 IPA 读音。")

        q_lang = st.selectbox(
            "选择语言", avail_phon_langs, key="quiz_lang",
            format_func=lambda lid: next((r[1] for r in all_langs if r[0] == lid), lid)
        )
        q_mode = st.radio("练习方向", ["看字母 → 猜 IPA", "看 IPA → 猜字母"], horizontal=True, key="quiz_mode")
        q_vowel_only = st.checkbox("仅练元音", key="quiz_vowel")

        with Session(engine) as session:
            qb = session.query(LanguageAlphabet).filter(
                LanguageAlphabet.lang_id == q_lang,
                LanguageAlphabet.phonetic.isnot(None),
            )
            if q_vowel_only:
                qb = qb.filter(LanguageAlphabet.is_vowel == True)
            quiz_pool = qb.all()

        if len(quiz_pool) < 2:
            st.info("该语言 IPA 数据不足（至少需要 2 条），无法进行练习。")
        else:
            if "quiz_current" not in st.session_state or st.button("🔀 换一题", key="quiz_next"):
                st.session_state["quiz_current"] = random.choice(quiz_pool).id
                st.session_state["quiz_revealed"] = False

            current = next(
                (l for l in quiz_pool if l.id == st.session_state.get("quiz_current")),
                quiz_pool[0]
            )

            st.divider()
            if q_mode == "看字母 → 猜 IPA":
                prompt_text = current.uppercase or current.char.upper()
                answer_text = current.phonetic
                prompt_label, answer_label = "字母", "IPA 读音"
            else:
                prompt_text = current.phonetic
                answer_text = current.uppercase or current.char.upper()
                prompt_label, answer_label = "IPA 读音", "对应字母"

            st.markdown(
                f"<div style='text-align:center; font-size:4em; font-weight:bold;"
                f" border:2px solid #ddd; border-radius:12px; padding:24px; background:#fafafa;'>"
                f"{prompt_text}</div>",
                unsafe_allow_html=True,
            )
            st.caption(f"▲ {prompt_label}")

            col_reveal, col_audio = st.columns(2)
            with col_reveal:
                if st.button("👁️ 显示答案", key="quiz_reveal"):
                    st.session_state["quiz_revealed"] = True

            if st.session_state.get("quiz_revealed"):
                st.success(f"**{answer_label}：** {answer_text}")
                if current.audio_url:
                    with col_audio:
                        st.markdown(f"[🔊 播放发音]({current.audio_url})", help="点击链接在浏览器中播放")

                st.markdown("**你答对了吗？**")
                c_right, c_wrong = st.columns(2)
                if c_right.button("✅ 答对了", key="quiz_correct"):
                    st.toast("🎉 太棒了！继续下一题。")
                    st.session_state["quiz_current"] = random.choice(quiz_pool).id
                    st.session_state["quiz_revealed"] = False
                    st.rerun()
                if c_wrong.button("❌ 答错了", key="quiz_wrong"):
                    st.toast("📖 没关系，再看看这个字母。")
                    st.session_state["quiz_revealed"] = False
                    st.rerun()

    # ── Tab 4: IPA 音标参考表 ─────────────────────────────────────
    with tab_ipa:
        st.markdown("#### 🔡 IPA 国际音标全表")
        st.markdown("汇总数据库中所有已录入的 IPA 音标符号，按语言分组展示。每条记录对应一个字母/音素，点击音频链接可收听发音。")

        with Session(engine) as session:
            all_ipa_rows = (
                session.query(
                    LanguageAlphabet.lang_id, LanguageAlphabet.char, LanguageAlphabet.uppercase,
                    LanguageAlphabet.is_vowel, LanguageAlphabet.phonetic, LanguageAlphabet.audio_url,
                )
                .filter(LanguageAlphabet.phonetic.isnot(None))
                .order_by(LanguageAlphabet.lang_id, LanguageAlphabet.char)
                .all()
            )

        if not all_ipa_rows:
            st.info("数据库中暂无 IPA 数据，请先运行 `seed_language_alphabets_to_pg`。")
            return

        unique_ipa = sorted(set(r[4] for r in all_ipa_rows))

        ipa_filter_lang = st.selectbox(
            '🌐 筛选语言（"全部"显示所有）',
            ["全部"] + sorted(set(r[0] for r in all_ipa_rows)),
            key="ipa_ref_lang",
        )
        filtered_rows = [r for r in all_ipa_rows if ipa_filter_lang == "全部" or r[0] == ipa_filter_lang]

        c1, c2, c3 = st.columns(3)
        c1.metric("当前显示记录数", len(filtered_rows))
        c2.metric("不重复 IPA 符号总数", len(unique_ipa))
        c3.metric("音频覆盖", f"{sum(1 for r in filtered_rows if r[5])}/{len(filtered_rows)}")

        st.divider()
        st.markdown("##### 音标卡片（按字母排序）")

        card_parts = []
        for r in filtered_rows:
            lang_id, char, upper, is_vowel, phonetic, audio_url = r
            display_char = upper or char.upper()
            bg = "#e3f2fd" if is_vowel else "#f5f5f5"
            border = "#1976d2" if is_vowel else "#bdbdbd"
            audio_html = (
                f'<a href="{audio_url}" target="_blank" style="font-size:1.2em; text-decoration:none;" title="播放">🔊</a>'
                if audio_url else '<span style="opacity:0.25; font-size:1.2em;">🔊</span>'
            )
            card_parts.append(
                f'<div style="background:{bg}; border:2px solid {border}; border-radius:10px;'
                f' padding:12px 6px 8px 6px; text-align:center; min-width:90px; flex:1 0 90px; max-width:130px;">'
                f'<div style="font-size:1.9em; font-weight:bold; line-height:1.1">{display_char}</div>'
                f'<div style="color:#666; font-size:0.75em; margin:1px 0">{char} · <em>{lang_id}</em></div>'
                f'<div style="font-size:1.15em; color:#1a237e; font-family:monospace; margin:5px 2px 4px 2px; letter-spacing:0.04em">{phonetic}</div>'
                f'<div>{audio_html}</div>'
                f'</div>'
            )

        st.markdown(
            '<div style="display:flex; flex-wrap:wrap; gap:10px; justify-content:flex-start; padding:10px 0">'
            + "".join(card_parts) + "</div>",
            unsafe_allow_html=True,
        )
        st.caption("🔵 蓝框 = 元音 | 灰框 = 辅音 | 🔊 点击播放发音")

        st.divider()
        st.markdown("##### 📋 IPA 符号速查（扁平列表）")
        st.markdown("以下为本库所有不重复 IPA 符号，可快速复制参考：")
        ipa_rows_display = ["  ".join(unique_ipa[i:i+12]) for i in range(0, len(unique_ipa), 12)]
        st.code("\n".join(ipa_rows_display), language=None)

        with st.expander("📊 展开完整数据表", expanded=False):
            df_ipa = pd.DataFrame(filtered_rows, columns=["语言", "字符", "大写", "是否元音", "IPA", "音频 URL"])
            df_ipa["是否元音"] = df_ipa["是否元音"].map({True: "✅", False: "—"})
            df_ipa["音频"] = df_ipa["音频 URL"].apply(lambda u: "🔊" if u else "—")
            st.dataframe(
                df_ipa[["语言", "字符", "大写", "是否元音", "IPA", "音频", "音频 URL"]],
                use_container_width=True, hide_index=True, height=450,
            )

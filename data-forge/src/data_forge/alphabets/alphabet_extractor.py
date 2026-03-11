"""
Kaikki → LanguageAlphabet + LanguageEquivalent 提取纯逻辑。
无 Dagster 依赖，可独立单测。

公开 API:
    extract_letters_from_kaikki(lang_id, refine_col, kaikki_lang_codes) -> list[dict]
    build_alphabet_entries(lang_id, lang_conf, refine_col, tts_locale, stub_letters, log=None)
        -> tuple[list[dict], list[dict]]   # (alphabet_rows, equivalents_rows)
    build_keyboard_matrix(alphabet_rows) -> dict
"""
import unicodedata
import urllib.parse
from urllib.parse import quote as url_quote

# 以下语言使用 YAML STUB 作为主路径（Kaikki 无系统性字母词条）
_STUB_PRIMARY_LANGS: frozenset[str] = frozenset({"zho", "jpn"})

# Kaikki 中标识字母词条的 pos 标签
_LETTER_POS_TAGS: frozenset[str] = frozenset({
    "letter", "character", "syllable", "phoneme",
})

# 用于中文拼音字母表：固定声调 IPA 后缀映射
_TONE_SUFFIX_IPA: dict[int, str] = {1: "˥", 2: "˧˥", 3: "˨˩˦", 4: "˥˩"}


def _tts_url(char: str, tts_locale: str) -> str:
    """
    为没有 Kaikki 音频的字符生成 Google TTS fallback URL。
    格式与众多开源工具一致（非商业 API，仅限开发/原型阶段）。
    """
    encoded = url_quote(char, safe="")
    return f"https://translate.google.com/translate_tts?ie=UTF-8&q={encoded}&tl={tts_locale}&client=tw-ob"


def _is_target_letter(word: str, lang_id: str) -> bool:
    """
    判断 Kaikki word 字段是否为该语言的"字母单位"。
    - 拉丁/西里尔系：单字符，字母类（Unicode category L*）
    - 特殊：est 的 š/ž/õ/ä/ö/ü 等双字符变音视为单字母
    """
    if not word:
        return False
    if lang_id in _STUB_PRIMARY_LANGS:
        return False

    word_stripped = word.strip()

    # 单字符：任意 Unicode letter
    if len(word_stripped) == 1:
        return unicodedata.category(word_stripped[0]).startswith("L")

    # 允许最长 3 字符的组合（针对 digraph 如 "ch", "sh", "zh"）
    if len(word_stripped) <= 3 and all(
        unicodedata.category(c).startswith("L") for c in word_stripped
    ):
        return True

    return False


def extract_letters_from_kaikki(
    lang_id: str,
    refine_col,
    kaikki_lang_codes: list[str],
    tts_locale: str,
    log=None,
) -> list[dict]:
    """
    从 kaikki_refine_{lang_id} 集合中提取字母级词条。

    返回列表中每条 dict 含:
        char, phonetic, audio_url
    （uppercase 和 is_vowel 由 YAML stub 补充，此处不处理）

    策略:
    - pos in _LETTER_POS_TAGS，或 word 符合 _is_target_letter 条件
    - lang_code 过滤（与 refiner 保持一致）
    - IPA 从 sounds 提取；audio_url mp3 > ogg；无音频则生成 TTS URL
    """
    if lang_id in _STUB_PRIMARY_LANGS:
        return []

    def _log(msg: str):
        if log:
            log.info(msg)

    filt: dict = {
        "$or": [
            {"pos": {"$in": list(_LETTER_POS_TAGS)}},
        ]
    }
    if kaikki_lang_codes:
        filt["lang_code"] = {"$in": kaikki_lang_codes}

    results: list[dict] = []
    seen_chars: set[str] = set()

    cursor = refine_col.find(filt, batch_size=500)
    try:
        for doc in cursor:
            word: str = (doc.get("word") or "").strip().lower()
            pos: str = doc.get("pos", "")

            # 双重过滤：pos 标签 OR 字母形态校验
            if pos not in _LETTER_POS_TAGS and not _is_target_letter(word, lang_id):
                continue
            if not word or word in seen_chars:
                continue
            seen_chars.add(word)

            # 提取 IPA 和音频
            ipa_val: str | None = None
            audio_url: str | None = None
            for s in doc.get("sounds", []):
                if ipa_val is None and "ipa" in s:
                    ipa_val = s["ipa"]
                if audio_url is None:
                    audio_url = s.get("mp3_url") or s.get("ogg_url")

            # 无音频时生成 TTS fallback URL
            if audio_url is None:
                audio_url = _tts_url(word, tts_locale)

            results.append({
                "char": word,
                "phonetic": ipa_val,
                "audio_url": audio_url,
            })
    finally:
        cursor.close()

    _log(f"[{lang_id.upper()}] Kaikki 字母提取: {len(results)} 个字符")
    return results


def build_alphabet_entries(
    lang_id: str,
    tts_locale: str,
    kaikki_letters: list[dict],
    stub_letters: list[dict],
    log=None,
) -> list[dict]:
    """
    合并 Kaikki 提取结果与 YAML stub，生成最终的 LanguageAlphabet 入库行列表。

    合并策略:
    - YAML stub 定义字母集合（权威），保证完整性
    - Kaikki 提取物提供 IPA 和 audio_url（优先覆盖 stub）
    - 若 stub 已有 phonetic，Kaikki 覆盖；若 Kaikki 无此字母，使用 stub 原值
    - 无音频时统一生成 TTS URL

    返回 list[dict]，每条含:
        id, lang_id, char, uppercase, is_vowel, phonetic, audio_url
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    # 构建 Kaikki 查找字典 char → {phonetic, audio_url}
    kaikki_map: dict[str, dict] = {
        entry["char"]: entry for entry in kaikki_letters
    }

    rows: list[dict] = []
    for stub in stub_letters:
        char: str = stub.get("char", "").strip()
        if not char:
            continue

        uppercase: str | None = stub.get("uppercase")
        is_vowel: bool = bool(stub.get("is_vowel", False))
        stub_phonetic: str | None = stub.get("phonetic")

        # Kaikki 覆盖 stub（phonetic 和 audio_url）
        kaikki_entry = kaikki_map.get(char) or kaikki_map.get(char.lower())
        if kaikki_entry:
            phonetic = kaikki_entry.get("phonetic") or stub_phonetic
            audio_url = kaikki_entry.get("audio_url")
        else:
            phonetic = stub_phonetic
            audio_url = None

        # 兜底 TTS URL
        if audio_url is None:
            audio_url = _tts_url(char, tts_locale)

        row_id = f"{lang_id}:{char}"
        rows.append({
            "id": row_id,
            "lang_id": lang_id,
            "char": char,
            "uppercase": uppercase,
            "is_vowel": is_vowel,
            "phonetic": phonetic,
            "audio_url": audio_url,
        })

    _log(f"[{lang_id.upper()}] 字母表行构建完成: {len(rows)} 条")
    return rows


def build_equivalents_entries(
    lang_id: str,
    equivalents_raw: list[dict],
) -> list[dict]:
    """
    将 lang_equivalents.yaml 中的原始条目转换为 LanguageEquivalent 入库行。

    返回 list[dict]，每条含:
        lang_id, from_char, to_char
    """
    rows: list[dict] = []
    seen: set[tuple[str, str]] = set()
    for entry in equivalents_raw:
        from_char: str = str(entry.get("from_char", "")).strip()
        to_char: str = str(entry.get("to_char", "")).strip()
        if not from_char or not to_char:
            continue
        key = (from_char, to_char)
        if key in seen:
            continue
        seen.add(key)
        rows.append({
            "lang_id": lang_id,
            "from_char": from_char,
            "to_char": to_char,
        })
    return rows


def build_keyboard_matrix(alphabet_rows: list[dict]) -> dict:
    """
    根据字母表生成 keyboard_matrix JSON，供游戏虚拟键盘使用。

    策略:
    - 按 char 字典顺序排列
    - 每行最多 10 个字符（模拟标准键盘行）
    - 元音/辅音信息保留在每个键的 meta 中

    返回格式:
    {
        "rows": [
            [{"char": "a", "uppercase": "A", "is_vowel": true}, ...]
            ...
        ],
        "vowels": ["a", "e", "i", "o", "u"],
    }
    """
    sorted_rows = sorted(alphabet_rows, key=lambda r: r["char"])
    vowels = [r["char"] for r in sorted_rows if r.get("is_vowel")]

    keys = [
        {
            "char": r["char"],
            "uppercase": r.get("uppercase"),
            "is_vowel": r.get("is_vowel", False),
        }
        for r in sorted_rows
    ]

    # 分行（最多 10 键/行）
    row_size = 10
    grid_rows = [keys[i:i + row_size] for i in range(0, len(keys), row_size)]

    return {
        "rows": grid_rows,
        "vowels": vowels,
    }

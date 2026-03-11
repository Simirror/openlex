"""
OpenLex - 数字概念词形生成器

将 Concepticon 复合数词 gloss（如 "THIRTY TWO"）解析为整数，
再为各激活语言生成本地化词形，写入 concepticon_raw_mappings (priority=50)。

支持语言：fra/spa/rus/est (num2words) 和 jpn/zho（汉字构造算法）。
priority=50 > miner(10) < TSV seeder(100)，作为数字词条的程序化中间层。
"""
import re

# ── 英文数词 → 整数解析器 ────────────────────────────────────────────────────
_ONES: dict[str, int] = {
    "zero": 0, "one": 1, "two": 2, "three": 3, "four": 4,
    "five": 5, "six": 6, "seven": 7, "eight": 8, "nine": 9,
    "ten": 10, "eleven": 11, "twelve": 12, "thirteen": 13, "fourteen": 14,
    "fifteen": 15, "sixteen": 16, "seventeen": 17, "eighteen": 18,
    "nineteen": 19, "twenty": 20, "thirty": 30, "forty": 40,
    "fifty": 50, "sixty": 60, "seventy": 70, "eighty": 80, "ninety": 90,
}
_MULTS: dict[str, int] = {
    "hundred": 100, "thousand": 1_000,
    "million": 1_000_000, "billion": 1_000_000_000,
}

# 去掉仅与数字搭配的 fillers（如 "AND"）
_SKIP_WORDS: set[str] = {"and", "a", "an"}

_IS_NUMBER_PATTERN = re.compile(
    r"^(?:(?:zero|one|two|three|four|five|six|seven|eight|nine|ten|"
    r"eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|"
    r"eighteen|nineteen|twenty|thirty|forty|fifty|sixty|seventy|"
    r"eighty|ninety|hundred|thousand|million|billion|and|a|an)"
    r"[\s\-]*)+$",
    re.IGNORECASE,
)


def is_number_gloss(gloss: str) -> bool:
    """判断 gloss 是否为复合数词，如 'THIRTY TWO'、'ONE THOUSAND TWO HUNDRED'。"""
    return bool(_IS_NUMBER_PATTERN.match(gloss.strip()))


def parse_number_gloss(gloss: str) -> int | None:
    """
    将英文数词 gloss 解析为整数。

    'THIRTY TWO'              → 32
    'ONE THOUSAND TWO HUNDRED'→ 1200
    'SEVEN THOUSAND ...'      → 7776
    返回 None 若无法解析。
    """
    words = re.split(r"[\s\-]+", gloss.strip().lower())
    result = 0    # 已经确定的高位值（thousand/million 已处理的部分）
    current = 0   # 当前正在积累的值（待乘以 hundred/thousand）
    for w in words:
        if w in _SKIP_WORDS:
            continue
        if w in _ONES:
            current += _ONES[w]
        elif w in _MULTS:
            mult = _MULTS[w]
            if mult >= 1_000:
                # e.g. current=1, mult=1000 → result += 1000; current=0
                result += (current if current else 1) * mult
                current = 0
            else:
                # hundred: current=2, mult=100 → current=200
                current = (current if current else 1) * mult
        else:
            return None  # 遇到无法识别的词，不是纯数字 gloss
    total = result + current
    return total if total >= 0 else None


# ── 汉字数字生成（jpn / zho 共用）────────────────────────────────────────────
_KANJI_DIGITS = "零一二三四五六七八九"
_YI = 10 ** 8   # 亿
_WAN = 10_000   # 万


def _kanji_lt_wan(n: int) -> str:
    """生成 0 < n < 10000 的汉字（不含万级以上），内部辅助函数。"""
    parts: list[str] = []
    need_zero = False
    units = [(1_000, "千"), (100, "百"), (10, "十"), (1, "")]
    remaining = n
    for unit_val, unit_char in units:
        if remaining >= unit_val:
            d, remaining = divmod(remaining, unit_val)
            if need_zero:
                parts.append("零")
                need_zero = False
            # 整十: 十/二十/三十 — 不写 "一十" 只写 "十"（限 <100 单独出现时）
            if d == 1 and unit_char == "十" and n < 100:
                parts.append("十")
            else:
                parts.append(_KANJI_DIGITS[d] + unit_char)
        elif parts and remaining > 0:
            need_zero = True
    return "".join(parts)


def _kanji_lt_yi(n: int) -> str:
    """生成 0 < n < 10^8 (一亿以下) 的汉字。"""
    if n == 0:
        return ""
    if n < _WAN:
        return _kanji_lt_wan(n)
    wan_part, remainder = divmod(n, _WAN)
    result = _kanji_lt_wan(wan_part) + "万"
    if 0 < remainder < 1_000:
        result += "零" + _kanji_lt_wan(remainder)
    elif remainder:
        result += _kanji_lt_wan(remainder)
    return result


def _kanji_number(n: int) -> str:
    """生成标准汉字数字，支持 0 ≤ n < 10^12 (兆以下)。jpn/zho 共用。"""
    if n == 0:
        return "零"
    if n < 0:
        raise ValueError("负数不支持")
    if n < _YI:
        return _kanji_lt_yi(n)
    # n ≥ 亿：先算亿的部分，再算亿以下的部分
    yi_part, remainder = divmod(n, _YI)
    result = _kanji_lt_yi(yi_part) + "亿"
    if 0 < remainder < _WAN:
        result += "零" + _kanji_lt_wan(remainder)
    elif remainder:
        result += _kanji_lt_yi(remainder)
    return result


# ── 爱沙尼亚语手动实现（num2words 不支持 et）────────────────────────────────
_EST_ONES = ["", "üks", "kaks", "kolm", "neli", "viis", "kuus", "seitse", "kaheksa", "üheksa"]
_EST_TEENS = [
    "kümme", "üksteist", "kaksteist", "kolmteist", "neliteist",
    "viisteist", "kuusteist", "seitseteist", "kaheksateist", "üheksateist",
]
_EST_TENS = [
    "", "kümme", "kakskümmend", "kolmkümmend", "nelikümmend",
    "viiskümmend", "kuuskümmend", "seitsekümmend", "kaheksakümmend", "üheksakümmend",
]
_EST_H_PREFIX = ["", "", "kakssada", "kolmsada", "nelisada", "viissada",
                 "kuussada", "seitsmesada", "kaheksasada", "üheksasada"]


def _estonian_number(n: int) -> str | None:
    """爱沙尼亚语整数词形，支持 0–999 999 999 999。"""
    if n < 0 or n >= 1_000_000_000_000:
        return None
    if n == 0:
        return "null"
    parts: list[str] = []
    if n >= 1_000_000_000:
        b, n = divmod(n, 1_000_000_000)
        suffix = "miljardit" if b > 1 else "miljard"
        parts.append("miljard" if b == 1 else f"{_estonian_number(b)} {suffix}")
    if n >= 1_000_000:
        m, n = divmod(n, 1_000_000)
        suffix = "miljonit" if m > 1 else "miljon"
        parts.append(f"miljon" if m == 1 else f"{_estonian_number(m)} {suffix}")
    if n >= 1_000:
        t, n = divmod(n, 1_000)
        parts.append("tuhat" if t == 1 else f"{_estonian_number(t)} tuhat")
    if n >= 100:
        h, n = divmod(n, 100)
        parts.append("sada" if h == 1 else _EST_H_PREFIX[h])
    if n >= 20:
        t, o = divmod(n, 10)
        parts.append(_EST_TENS[t] if o == 0 else f"{_EST_TENS[t]} {_EST_ONES[o]}")
    elif n >= 10:
        parts.append(_EST_TEENS[n - 10])
    elif n > 0:
        parts.append(_EST_ONES[n])
    return " ".join(p for p in parts if p)


# ── num2words 桥接（fra / spa / rus）────────────────────────────────────────
_NUM2WORDS_LANG: dict[str, str] = {
    "fra": "fr",
    "spa": "es",
    "rus": "ru",
}


def generate_number_word(n: int, lang_id: str) -> str | None:
    """
    为给定整数生成 lang_id 对应的本地化词形。

    fra/spa/rus → num2words
    est         → 爱沙尼亚语手动实现
    jpn/zho     → 汉字构造算法
    其他        → None
    """
    if lang_id in ("jpn", "zho"):
        return _kanji_number(n)

    if lang_id == "est":
        return _estonian_number(n)

    n2w_lang = _NUM2WORDS_LANG.get(lang_id)
    if not n2w_lang:
        return None

    try:
        from num2words import num2words  # lazy import（num2words 较大）
        return num2words(n, lang=n2w_lang)
    except Exception:
        return None

"""
OpenLex 构建级补丁管理 — 屏蔽列表 R/W

两个 git 追踪的补丁文件：
    {workspace}/patches/suppressed_concepts.yaml
    {workspace}/patches/suppressed_words.yaml

文件变更在下次 ETL 构建时自动生效：
  - 概念屏蔽 → 从 concept_map 中排除，对应 word_senses 从 PG 删除
  - 单词屏蔽 → 从 MongoDB $in 查询排除，对应 Word 及下游数据从 PG 删除

公开 API:
    load_suppressed_concepts()          -> set[str]
    load_suppressed_words()             -> dict[str, set[str]]   # lang_id -> {lemma_lower}
    suppress_concept(concept_id, reason)
    suppress_word(lang_id, lemma, reason)
    restore_concept(concept_id)
    restore_word(lang_id, lemma)
    patches_hash()                      -> str   # 联合 MD5，供 Dagster 检测变更
"""
import hashlib
import os
from datetime import date
from pathlib import Path

import yaml

# 默认补丁目录：workspace_root/patches/
# loader.py 路径: openlex-core/src/openlex_core/patches/loader.py
# parents[4] = workspace root (openlex/)
_DEFAULT_PATCHES_DIR = Path(__file__).resolve().parents[4] / "patches"
PATCHES_DIR = Path(os.environ.get("OPENLEX_PATCHES_DIR", _DEFAULT_PATCHES_DIR))

_CONCEPTS_FILE = PATCHES_DIR / "suppressed_concepts.yaml"
_WORDS_FILE    = PATCHES_DIR / "suppressed_words.yaml"


# ── 内部 I/O ──────────────────────────────────────────────────────────────────

def _read(path: Path) -> dict:
    if not path.exists():
        return {"suppressed": []}
    with open(path, encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    data.setdefault("suppressed", [])
    return data


def _write(path: Path, data: dict) -> None:
    PATCHES_DIR.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        yaml.dump(data, f, allow_unicode=True, sort_keys=False)


# ── 读取 API ──────────────────────────────────────────────────────────────────

def load_suppressed_concepts() -> set[str]:
    """返回被屏蔽的 concept_id 集合。"""
    return {e["concept_id"] for e in _read(_CONCEPTS_FILE)["suppressed"]}


def load_suppressed_words() -> dict[str, set[str]]:
    """返回 {lang_id: {lemma_lower, …}} 字典。"""
    result: dict[str, set[str]] = {}
    for e in _read(_WORDS_FILE)["suppressed"]:
        result.setdefault(e["lang_id"], set()).add(e["lemma"].lower())
    return result


# ── 写入 API ──────────────────────────────────────────────────────────────────

def suppress_concept(concept_id: str, reason: str = "") -> None:
    """将概念加入屏蔽文件（幂等）。"""
    data = _read(_CONCEPTS_FILE)
    existing = {e["concept_id"] for e in data["suppressed"]}
    if concept_id not in existing:
        data["suppressed"].append({
            "concept_id": concept_id,
            "reason": reason,
            "suppressed_at": str(date.today()),
        })
        _write(_CONCEPTS_FILE, data)


def suppress_word(lang_id: str, lemma: str, reason: str = "") -> None:
    """将单词加入屏蔽文件（幂等）。"""
    data = _read(_WORDS_FILE)
    existing = {(e["lang_id"], e["lemma"].lower()) for e in data["suppressed"]}
    if (lang_id, lemma.lower()) not in existing:
        data["suppressed"].append({
            "lang_id": lang_id,
            "lemma": lemma,
            "reason": reason,
            "suppressed_at": str(date.today()),
        })
        _write(_WORDS_FILE, data)


def restore_concept(concept_id: str) -> None:
    """从屏蔽文件移除概念。"""
    data = _read(_CONCEPTS_FILE)
    data["suppressed"] = [e for e in data["suppressed"] if e["concept_id"] != concept_id]
    _write(_CONCEPTS_FILE, data)


def restore_word(lang_id: str, lemma: str) -> None:
    """从屏蔽文件移除单词。"""
    data = _read(_WORDS_FILE)
    data["suppressed"] = [
        e for e in data["suppressed"]
        if not (e["lang_id"] == lang_id and e["lemma"].lower() == lemma.lower())
    ]
    _write(_WORDS_FILE, data)


def list_suppressed_concepts() -> list[dict]:
    """返回完整屏蔽条目列表（含 reason/suppressed_at 元数据）。"""
    return _read(_CONCEPTS_FILE)["suppressed"]


def list_suppressed_words() -> list[dict]:
    """返回完整屏蔽条目列表（含 reason/suppressed_at 元数据）。"""
    return _read(_WORDS_FILE)["suppressed"]


def patches_hash() -> str:
    """计算两个补丁文件的联合 MD5，供 Dagster 检测变更触发重建。"""
    h = hashlib.md5()
    for p in (_CONCEPTS_FILE, _WORDS_FILE):
        if p.exists():
            h.update(p.read_bytes())
    return h.hexdigest()

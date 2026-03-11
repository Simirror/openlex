"""
data-forge/src/data_forge/transformers/seed_grammar_skills.py
=================================================================
Grammar Skills DSL Seeder（Dagster @asset）

负责：
  1. 读取 `grammar_skills/{lang_id}.yaml` DSL 文件
  2. 将 grammar_skills + grammar_skill_translations 批量 upsert 到 PG
  3. 仅处理 active sprint languages 中有对应 YAML 文件的语言
  4. 幂等：ON CONFLICT DO UPDATE（支持重跑更新 DSL）

YAML 文件格式见 grammar_skills/eng.yaml，字段说明：
  skills[].id              : 全局唯一、人类可读的 skill 标识符
  skills[].cefr_level      : A1~C2
  skills[].authority_source: 权威引用来源（可选）
  skills[].condition_dsl   : JSON dict → Wasm 引擎前置条件解析
  skills[].action_dsl      : JSON dict → Wasm 引擎题型与变形逻辑
  skills[].translations[]  : UI 多语言显示名及 tooltip

依赖：
  - seed_languages_to_pg（PG languages 表需已就绪）
"""

import json
import logging
from pathlib import Path
from typing import Any

import yaml
from dagster import AssetExecutionContext, MaterializeResult, MetadataValue, asset
from sqlalchemy import text
from sqlalchemy.orm import Session

from data_forge.pipeline.config_loader import load_active_sprint_languages

logger = logging.getLogger(__name__)

# grammar_skills/*.yaml 所在目录（workspace 根目录下）
_GRAMMAR_SKILLS_DIR = Path(__file__).resolve().parents[5] / "grammar_skills"


def _load_skills_yaml(lang_id: str) -> list[dict] | None:
    """
    加载 grammar_skills/{lang_id}.yaml 文件。

    Returns None 若文件不存在（该语言暂无 Grammar Skills 定义）。
    """
    yaml_path = _GRAMMAR_SKILLS_DIR / f"{lang_id}.yaml"
    if not yaml_path.exists():
        return None

    with open(yaml_path, encoding="utf-8") as f:
        data = yaml.safe_load(f)

    return data.get("skills", [])


def _upsert_skill(pg_session: Session, skill: dict, lang_id: str) -> None:
    """
    单条 grammar_skill upsert（DO UPDATE 以支持 DSL 更新）。

    若 lang_id 对应的 language 行不存在，自动跳过（FK 安全）。
    """
    skill_id = skill["id"]
    condition_dsl = json.dumps(skill.get("condition_dsl", {}), ensure_ascii=False)
    action_dsl = json.dumps(skill.get("action_dsl", {}), ensure_ascii=False)
    cefr_level = skill.get("cefr_level")
    authority_source = skill.get("authority_source")

    pg_session.execute(
        text("""
            INSERT INTO grammar_skills
                (id, target_lang_id, condition_dsl, action_dsl, cefr_level, authority_source)
            VALUES
                (:id, :lang_id, :condition_dsl::jsonb, :action_dsl::jsonb, :cefr_level, :authority_source)
            ON CONFLICT (id) DO UPDATE SET
                condition_dsl  = EXCLUDED.condition_dsl,
                action_dsl     = EXCLUDED.action_dsl,
                cefr_level     = EXCLUDED.cefr_level,
                authority_source = EXCLUDED.authority_source,
                updated_at     = NOW()
        """),
        {
            "id": skill_id,
            "lang_id": lang_id,
            "condition_dsl": condition_dsl,
            "action_dsl": action_dsl,
            "cefr_level": cefr_level,
            "authority_source": authority_source,
        },
    )


def _upsert_translations(
    pg_session: Session,
    skill_id: str,
    translations: list[dict],
) -> None:
    """
    批量 upsert grammar_skill_translations。

    若 ui_lang_id 对应的 language 行不存在，忽略该条目（FK 安全）。
    """
    if not translations:
        return

    for t in translations:
        ui_lang_id = t.get("ui_lang_id")
        name = t.get("name", "")
        tooltip = t.get("tooltip", "")
        if not ui_lang_id or not name:
            continue

        pg_session.execute(
            text("""
                INSERT INTO grammar_skill_translations
                    (skill_id, ui_lang_id, name, tooltip)
                VALUES
                    (:skill_id, :ui_lang_id, :name, :tooltip)
                ON CONFLICT (skill_id, ui_lang_id) DO UPDATE SET
                    name    = EXCLUDED.name,
                    tooltip = EXCLUDED.tooltip
            """),
            {
                "skill_id": skill_id,
                "ui_lang_id": ui_lang_id,
                "name": name,
                "tooltip": tooltip,
            },
        )


def seed_lang_skills(
    lang_id: str,
    pg_session: Session,
    log=None,
) -> dict[str, Any]:
    """
    为单一语言播种 Grammar Skills。

    Returns:
        {"skills_upserted": int, "translations_upserted": int, "status": str}
    """
    def _log(msg: str):
        if log:
            log.info(msg)
        else:
            logger.info(msg)

    skills = _load_skills_yaml(lang_id)

    if skills is None:
        _log(f"[GrammarSkill Seeder] {lang_id}: 无 YAML 文件，跳过")
        return {"skills_upserted": 0, "translations_upserted": 0, "status": "no_yaml"}

    if not skills:
        _log(f"[GrammarSkill Seeder] {lang_id}: YAML 为空，跳过")
        return {"skills_upserted": 0, "translations_upserted": 0, "status": "empty_yaml"}

    skills_count = 0
    trans_count = 0

    for skill in skills:
        skill_id = skill.get("id")
        if not skill_id:
            _log(f"[GrammarSkill Seeder] {lang_id}: 跳过缺少 id 的 skill 条目")
            continue

        _upsert_skill(pg_session, skill, lang_id)
        skills_count += 1

        translations = skill.get("translations") or []
        _upsert_translations(pg_session, skill_id, translations)
        trans_count += len(translations)

    _log(
        f"[GrammarSkill Seeder] {lang_id}: "
        f"upserted {skills_count} skills, {trans_count} translations"
    )
    return {
        "skills_upserted": skills_count,
        "translations_upserted": trans_count,
        "status": "ok",
    }


# ── Dagster @asset ────────────────────────────────────────────────────────────

@asset(
    group_name="transformers",
    required_resource_keys={"pg"},
    deps=["seed_languages_to_pg"],
    description=(
        "从 grammar_skills/{lang_id}.yaml 读取 DSL 定义，"
        "批量 upsert 到 PG grammar_skills + grammar_skill_translations 表。"
        "幂等支持：DSL 更改后重跑会覆盖更新。"
    ),
)
def seed_grammar_skills(context: AssetExecutionContext) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    pg_engine = context.resources.pg.get_engine()

    all_stats: dict[str, Any] = {}

    with Session(pg_engine) as pg_session:
        for lang_conf in active_langs:
            lang_id = lang_conf["lang_id"]
            stats = seed_lang_skills(lang_id, pg_session, log=context.log)
            all_stats[lang_id] = stats
        pg_session.commit()

    total_skills = sum(s.get("skills_upserted", 0) for s in all_stats.values())
    total_trans = sum(s.get("translations_upserted", 0) for s in all_stats.values())

    return MaterializeResult(
        metadata={
            "total_skills_upserted": total_skills,
            "total_translations_upserted": total_trans,
            "per_lang_stats": MetadataValue.json(all_stats),
        }
    )

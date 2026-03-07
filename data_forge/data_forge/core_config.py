"""
forge 全局配置：三层数据源插件注册体系

  plugins.universal     通用多语言数据源 (Kaikki, Tatoeba, ...)
  plugins.single_lang   单语言专用数据源 (DWDS, JMdict, Sõnaveeb, ...)
  plugins.auxiliary     辅助/元数据数据源 (SUBTLEX, CEFR, Wikidata, ...)
"""

from __future__ import annotations
from typing import List, Optional
import yaml

from pydantic import BaseModel, field_validator
from pydantic_settings import BaseSettings
from langcode_turner import langcode_turner


# ---------------------------------------------------------------------------
# 基础实体
# ---------------------------------------------------------------------------

class TargetLanguage(BaseModel):
    iso_639_3: str
    ref_name: str


class DatabaseConfig(BaseModel):
    mongo_uri: str
    pg_uri: str
    meili_url: str
    meili_key: str


class NetworkConfig(BaseModel):
    proxy_url: Optional[str] = None
    timeout_seconds: int = 300


# ---------------------------------------------------------------------------
# 共享工具：语言代码标准化
# ---------------------------------------------------------------------------

def _standardize_languages(v: list) -> list[dict]:
    """
    通用语言代码标准化：接受 YAML 字符串列表或已解析的 dict 列表，
    统一经 langcode_turner 转为 ISO-639-3 标准体。
    """
    standardized: list[dict] = []
    for lang_input in v:
        if isinstance(lang_input, dict):
            # 已经是标准格式（重复调用时），直接透传
            standardized.append(lang_input)
            continue
        try:
            turner = langcode_turner(lang_input)
            standardized.append({
                "iso_639_3": turner.to_iso_639_3(),
                "ref_name":  turner.ref_name.capitalize(),
            })
        except ValueError as e:
            raise ValueError(f"无法识别的语言配置 [{lang_input}]: {e}")
    return standardized


# ===========================================================================
# 类型 A：通用多语言数据源配置
# ===========================================================================

class UniversalPluginBase(BaseModel):
    """所有通用多语言数据源的基类强制含 target_languages 且通过标准化关卡"""
    force_update_download: bool = False
    target_languages: List[TargetLanguage]

    @field_validator("target_languages", mode="before")
    @classmethod
    def standardize_languages(cls, v: list) -> list[dict]:
        return _standardize_languages(v)


class KaikkiPluginConfig(UniversalPluginBase):
    """Kaikki (机器可读 Wiktionary) 插件配置
    下载 URL 依赖 ref_name（英文全称如 Estonian），内部落盘使用 iso_639_3。
    """
    pass


class TatoebaPluginConfig(UniversalPluginBase):
    """Tatoeba (跨语言例句库) 插件配置"""
    pass


class UniversalPluginsConfig(BaseModel):
    """所有通用多语言数据源的注册表"""
    kaikki:  Optional[KaikkiPluginConfig]  = None
    tatoeba: Optional[TatoebaPluginConfig] = None

    def get_all_target_iso3(self) -> list[str]:
        """收集本注册表中所有数据源的目标语言（去重保序）"""
        seen:   set[str]  = set()
        result: list[str] = []
        for cfg in [self.kaikki, self.tatoeba]:
            if cfg is None:
                continue
            for lang in cfg.target_languages:
                if lang.iso_639_3 not in seen:
                    seen.add(lang.iso_639_3)
                    result.append(lang.iso_639_3)
        return result


# ===========================================================================
# 类型 B：单语言专用数据源配置
# ===========================================================================

class SingleLangPluginBase(BaseModel):
    """单语言专用数据源基类：目标语言硬编码，无 target_languages 配置"""
    force_update_download: bool = False


class DWDSPluginConfig(SingleLangPluginBase):
    """DWDS (Digitales Wörterbuch der deutschen Sprache)  固定 deu"""
    lang_id: str = "deu"


class JMdictPluginConfig(SingleLangPluginBase):
    """JMdict (日本語辞書)  固定 jpn"""
    lang_id: str = "jpn"


class SonaVeebPluginConfig(SingleLangPluginBase):
    """Sõnaveeb (爱沙尼亚国家权威词典)  固定 est"""
    lang_id: str = "est"


class SingleLangPluginsConfig(BaseModel):
    """所有单语言专用数据源的注册表（当前均为占位符，按需开启）"""
    dwds:      Optional[DWDSPluginConfig]      = None
    jmdict:    Optional[JMdictPluginConfig]    = None
    sonaveeb:  Optional[SonaVeebPluginConfig]  = None


# ===========================================================================
# 类型 C：辅助/元数据数据源配置
# ===========================================================================

class AuxiliaryPluginBase(BaseModel):
    """辅助数据源基类：提供富化数据（词频、难度、音频等），不引入新词汇"""
    force_update_download: bool = False


class SubtlexPluginConfig(AuxiliaryPluginBase):
    """SUBTLEX (真实字幕语料词频) 插件配置"""
    target_languages: List[TargetLanguage] = []

    @field_validator("target_languages", mode="before")
    @classmethod
    def standardize_languages(cls, v: list) -> list[dict]:
        return _standardize_languages(v)


class AuxiliaryPluginsConfig(BaseModel):
    """所有辅助/元数据数据源的注册表（当前均为占位符，按需开启）"""
    subtlex: Optional[SubtlexPluginConfig] = None


# ===========================================================================
# 顶层插件配置聚合
# ===========================================================================

class PluginsConfig(BaseModel):
    universal:   UniversalPluginsConfig   = UniversalPluginsConfig()
    single_lang: SingleLangPluginsConfig  = SingleLangPluginsConfig()
    auxiliary:   AuxiliaryPluginsConfig   = AuxiliaryPluginsConfig()


# ===========================================================================
# 全局 ForgeSettings
# ===========================================================================

class ForgeSettings(BaseSettings):
    database: DatabaseConfig
    network:  NetworkConfig
    plugins:  PluginsConfig

    @classmethod
    def load(cls, yaml_path: str = "forge_config.yaml") -> "ForgeSettings":
        with open(yaml_path, "r", encoding="utf-8") as f:
            config_dict = yaml.safe_load(f)
        return cls(**config_dict)


settings = ForgeSettings.load()
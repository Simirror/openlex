from pydantic import BaseModel, Field, field_validator
from pydantic_settings import BaseSettings
from typing import List, Optional, Dict
import yaml

# 🚀 引入你编写的语言转换神器
from langcode_turner import langcode_turner


# 🛡️ 新增：强类型的语言元数据实体
class TargetLanguage(BaseModel):
    iso_639_3: str
    ref_name: str


class DatabaseConfig(BaseModel):
    mongo_uri: str
    pg_uri: str
# 🚀 补齐校验防线
    meili_url: str
    meili_key: str

class NetworkConfig(BaseModel):
    proxy_url: Optional[str] = None
    timeout_seconds: int = 300


class TatoebaPluginConfig(BaseModel):
    force_update_download: bool = False
    target_languages: List[TargetLanguage]  # 🚀 完美复用 ISO-639-3 防线


class KaikkiPluginConfig(BaseModel):
    force_update_download: bool = False
    # 接收 TargetLanguage 对象列表，不再是裸奔的字符串
    target_languages: List[TargetLanguage]

    @field_validator("target_languages", mode="before")
    @classmethod
    def standardize_languages(cls, v: List[str]) -> List[dict]:
        """
        核心关卡：拦截 YAML 里的随意字符串，强制转换为 ISO-639-3 标准
        """
        standardized = []
        for lang_input in v:
            try:
                turner = langcode_turner(lang_input)
                # 无论用户输入 en, English 还是 eng，我们统统转化为标准体
                iso3 = turner.to_iso_639_3()
                # Kaikki 的下载 URL 需要语言的英文原名（首字母大写，如 Estonian）
                ref_name = turner.ref_name.capitalize()

                standardized.append({"iso_639_3": iso3, "ref_name": ref_name})
            except ValueError as e:
                # 触发 Fail-Fast，如果代码不支持，流水线在第 0 秒拒绝启动
                raise ValueError(f"❌ 无法识别的语言配置 [{lang_input}]: {e}")
        return standardized


class ForgeSettings(BaseSettings):
    database: DatabaseConfig
    network: NetworkConfig
    plugins: Dict[str, KaikkiPluginConfig]

    @classmethod
    def load(cls, yaml_path: str = "forge_config.yaml") -> "ForgeSettings":
        with open(yaml_path, "r", encoding="utf-8") as f:
            config_dict = yaml.safe_load(f)
        return cls(**config_dict)


settings = ForgeSettings.load()

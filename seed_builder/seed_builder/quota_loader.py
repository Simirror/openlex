# seed_builder/seed_builder/quota_loader.py
import os
import yaml
from enum import Enum
from pathlib import Path
from pydantic import BaseModel, Field, model_validator
from typing import List, Dict, Optional


# ---------------------------------------------------------------------------
# 策略枚举（与 YAML strategy 字段一一对应）
# ---------------------------------------------------------------------------
class BucketStrategy(str, Enum):
    SPARQL_SHALLOW   = "sparql_shallow"    # 仅查 P31 直接实例，不做传递闭包
    HYBRID_CURATION  = "hybrid_curation"   # SPARQL 提取 + fallback_file 人工兜底
    MANUAL_CURATION  = "manual_curation"   # 完全由本地 JSON 驱动，不调 Wikidata
    SCRIPT_GENERATED = "script_generated"  # Python 脚本自动批量生成（数字体系）
    LEXEME_SPARQL    = "lexeme_sparql"     # 查 Wikidata Lexeme 命名空间（动词/形容词）


# sparql_base 为这些占位符时，代码跳过 SPARQL 直接走 fallback/DLQ
WORDNET_PLACEHOLDERS = {
    "WORDNET_NOUN_ABSTRACT",
    "WORDNET_NOUN_RELATION",
    "WORDNET_NOUN_ECONOMY",
    "WORDNET_VERB_ALL",
    "WORDNET_ADJ_ALL",
}


# ---------------------------------------------------------------------------
# Bucket 配置模型
# ---------------------------------------------------------------------------
class BucketConfig(BaseModel):
    name:          str
    quota:         int            = Field(..., gt=0)
    pos:           str
    strategy:      BucketStrategy
    sparql_base:   Optional[str]  = None
    strict_quota:  bool           = False
    require_emoji: bool           = False
    fallback_file: Optional[str]  = None

    @model_validator(mode='after')
    def check_strategy_fields(self) -> 'BucketConfig':
        if self.strategy == BucketStrategy.MANUAL_CURATION and not self.fallback_file:
            raise ValueError(f"[{self.name}] manual_curation 必须指定 fallback_file")
        if self.strategy == BucketStrategy.HYBRID_CURATION and not self.fallback_file:
            raise ValueError(f"[{self.name}] hybrid_curation 必须指定 fallback_file")
        if self.strategy == BucketStrategy.LEXEME_SPARQL and not self.sparql_base:
            raise ValueError(f"[{self.name}] lexeme_sparql 必须在 sparql_base 填写词性类目 Q-ID（如 Q24905）")
        return self

    @property
    def is_wordnet_placeholder(self) -> bool:
        return self.sparql_base in WORDNET_PLACEHOLDERS if self.sparql_base else False

    def resolve_fallback_path(self) -> Optional[Path]:
        """将 ${WORKSPACE_ROOT} 替换为实际环境变量或自动推断的根目录。"""
        if not self.fallback_file:
            return None
        root = os.environ.get(
            "WORKSPACE_ROOT",
            str(Path(__file__).parents[2])  # seed_builder/seed_builder/../../ = monorepo 根
        )
        return Path(self.fallback_file.replace("${WORKSPACE_ROOT}", root))


# ---------------------------------------------------------------------------
# Domain 配置模型
# ---------------------------------------------------------------------------
class DomainConfig(BaseModel):
    buckets: List[BucketConfig]

    @property
    def total_quota(self) -> int:
        return sum(b.quota for b in self.buckets)


# ---------------------------------------------------------------------------
# 整体矩阵配置
# ---------------------------------------------------------------------------
class QuotaMatrix(BaseModel):
    version:      str
    total_target: int
    domains:      Dict[str, DomainConfig]

    @model_validator(mode='after')
    def validate_total(self) -> 'QuotaMatrix':
        actual = sum(d.total_quota for d in self.domains.values())
        if actual != self.total_target:
            raise ValueError(
                f"配额总计不符: 各领域之和 {actual} ≠ total_target {self.total_target}"
            )
        return self

    @property
    def all_buckets(self) -> List[BucketConfig]:
        """展平所有领域下的 bucket，供 matrix_runner 顺序执行。"""
        return [b for d in self.domains.values() for b in d.buckets]


# ---------------------------------------------------------------------------
# 加载函数
# ---------------------------------------------------------------------------
def load_quota_matrix(filepath: str | Path) -> QuotaMatrix:
    """读取并严格校验配额矩阵 YAML，校验失败抛出明确异常。"""
    path = Path(filepath)
    if not path.exists():
        raise FileNotFoundError(f"找不到配额矩阵文件: {path.absolute()}")

    with open(path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    return QuotaMatrix(**data)
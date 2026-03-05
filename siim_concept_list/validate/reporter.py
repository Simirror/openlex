"""
reporter.py
根据验证与分类结果生成两个 CSV 输出：
  1. output_full.csv   - 全量结果（所有条目 + 所有校验字段）
  2. output_audit.csv  - 审查清单（仅含验证失败 或 分类不一致 的条目）
  3. output_product.csv - 成品文件（仅 OK 条目，精简字段）
"""

from pathlib import Path
import pandas as pd
from tqdm import tqdm

# 成品文件输出列顺序
PRODUCT_COLS = [
    "Wikidata_ID",
    "中文概念",
    "英文概念",
    "分类",
    "子分类",
    "wikidata_zh_label",
    "wikidata_en_label",
]

# 修正后成品文件的列顺序（使用 corrected_qid 代替原 Wikidata_ID）
CORRECTED_PRODUCT_COLS = [
    "corrected_qid",
    "中文概念",
    "英文概念",
    "分类",
    "子分类",
    "wikidata_zh_label",
    "corrected_en_label",
    "corrected_desc",
    "correction_status",
]

# 需人工复核的列顺序
MANUAL_REVIEW_COLS = [
    "Wikidata_ID",
    "corrected_qid",
    "中文概念",
    "英文概念",
    "分类",
    "子分类",
    "label_status",
    "correction_status",
    "wikidata_en_label",
    "corrected_en_label",
    "corrected_desc",
    "source_file",
]

# 全量结果列顺序
FULL_COLS = [
    "Wikidata_ID",
    "中文概念",
    "英文概念",
    "分类",
    "子分类",
    "source_file",
    "wikidata_en_label",
    "wikidata_zh_label",
    "wikidata_en_aliases",
    "label_status",
    "wikidata_p31_types",
    "wikidata_category",
    "category_match",
]

# 审查清单列顺序
AUDIT_COLS = [
    "Wikidata_ID",
    "中文概念",
    "英文概念",
    "分类",
    "子分类",
    "label_status",
    "wikidata_en_label",
    "wikidata_zh_label",
    "wikidata_en_aliases",
    "category_match",
    "wikidata_category",
    "source_file",
]


def generate_reports(df: pd.DataFrame, output_dir: Path) -> None:
    """
    生成验证报告文件（全量、成品、审查清单）。

    参数:
        df         - 经过 validator 和 classifier 处理后的 DataFrame
        output_dir - 输出目录（不存在时自动创建）
    """
    output_dir.mkdir(parents=True, exist_ok=True)

    existing_full_cols  = [c for c in FULL_COLS  if c in df.columns]
    existing_audit_cols = [c for c in AUDIT_COLS if c in df.columns]

    with tqdm(total=3, desc="[3/3] 生成报告文件", unit="文件") as pbar:

        # 1. 全量结果
        full_path = output_dir / "output_full.csv"
        df[existing_full_cols].to_csv(full_path, index=False, encoding="utf-8-sig")
        pbar.update(1)

        # 2. 审查清单：label_status != OK 或 category_match == NO
        audit_mask = (df["label_status"] != "OK") | (df["category_match"] == "NO")
        audit_df = df[audit_mask][existing_audit_cols].copy()
        audit_path = output_dir / "output_audit.csv"
        audit_df.to_csv(audit_path, index=False, encoding="utf-8-sig")
        pbar.update(1)

        # 3. 成品文件：仅 label_status == OK 的条目
        product_mask = df["label_status"] == "OK"
        product_df = df[product_mask][PRODUCT_COLS].copy()
        no_zh = product_df["中文概念"].isna() | (product_df["中文概念"] == "")
        product_df.loc[no_zh, "中文概念"] = product_df.loc[no_zh, "wikidata_zh_label"]
        product_path = output_dir / "output_product.csv"
        product_df.to_csv(product_path, index=False, encoding="utf-8-sig")
        pbar.update(1)

    total  = len(df)
    ok     = product_mask.sum()
    issues = audit_mask.sum()

    print(f"\n{'='*60}")
    print(f"  全量结果  → {full_path.name}  ({total} 条)")
    print(f"  成品文件  → {product_path.name}  ({ok} 条，仅 OK)")
    print(f"  审查清单  → {audit_path.name}  ({issues} 条需复查)")
    print(f"{'='*60}")


def generate_corrected_reports(df: pd.DataFrame, output_dir: Path) -> None:
    """
    在修正（corrector.run_correction）之后调用，生成修正后的成品和人工复核清单。

    成品纳入策略：
      - 原 label_status == OK 的条目（保持原 Wikidata_ID）
      - correction_status == CORRECTED_HIGH 或 CORRECTED_MEDIUM 的条目

    参数:
        df         - 经过 run_correction 处理后的 DataFrame
        output_dir - 输出目录
    """
    output_dir.mkdir(parents=True, exist_ok=True)

    auto_ok_mask = (df["label_status"] == "OK") | (
        df["correction_status"].isin(["CORRECTED_HIGH", "CORRECTED_MEDIUM"])
    )
    manual_mask = df["correction_status"].isin(["CORRECTED_LOW", "NEEDS_MANUAL"])

    with tqdm(total=3, desc="[修正] 生成修正报告", unit="文件") as pbar:

        # 1. 修正后成品
        corrected_path = output_dir / "output_corrected_product.csv"
        corrected_df = df[auto_ok_mask].copy()
        # 对原 OK 条目，corrected_qid 用原 Wikidata_ID 填写（保持一致）
        orig_ok = corrected_df["correction_status"] == "KEPT"
        corrected_df.loc[orig_ok, "corrected_qid"] = corrected_df.loc[orig_ok, "Wikidata_ID"]
        corrected_df.loc[orig_ok, "corrected_en_label"] = corrected_df.loc[orig_ok, "wikidata_en_label"]
        # 补填中文
        no_zh = corrected_df["中文概念"].isna() | (corrected_df["中文概念"] == "")
        corrected_df.loc[no_zh, "中文概念"] = corrected_df.loc[no_zh, "wikidata_zh_label"]
        existing_cp = [c for c in CORRECTED_PRODUCT_COLS if c in corrected_df.columns]
        corrected_df[existing_cp].to_csv(corrected_path, index=False, encoding="utf-8-sig")
        pbar.update(1)

        # 2. 需人工复核清单
        manual_path = output_dir / "output_needs_manual.csv"
        existing_mr = [c for c in MANUAL_REVIEW_COLS if c in df.columns]
        df[manual_mask][existing_mr].to_csv(manual_path, index=False, encoding="utf-8-sig")
        pbar.update(1)

        # 3. 修正后全量文件（含所有字段）
        all_corrected_path = output_dir / "output_corrected_full.csv"
        df.to_csv(all_corrected_path, index=False, encoding="utf-8-sig")
        pbar.update(1)

    auto_ok = auto_ok_mask.sum()
    manual  = manual_mask.sum()

    print(f"\n{'='*60}")
    print(f"  修正后成品  → {corrected_path.name}  ({auto_ok} 条，HIGH+MEDIUM+原OK)")
    print(f"  人工复核表  → {manual_path.name}  ({manual} 条，LOW+NEEDS_MANUAL)")
    print(f"  修正后全量  → {all_corrected_path.name}  ({len(df)} 条)")
    print(f"{'='*60}")

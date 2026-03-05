"""
main.py  —  概念词表验证脚本入口
─────────────────────────────────────────────────────────────
用法:
  python main.py                            # 完整验证（标签 + 分类）
  python main.py --skip-classify            # 仅验证标签，跳过分类推断
  python main.py --correct                  # 验证 + 对 MISMATCH/INVALID 自动修正 QID
  python main.py --correct --skip-classify  # 仅验证标签 + 自动修正（最快）
  python main.py --output-dir ./results     # 指定输出目录
  python main.py --csv-dir ../              # 指定 CSV 所在目录

输出（默认写到 validate/output/ 下）:
  output_full.csv              - 全量验证结果
  output_product.csv           - 成品文件（仅 OK 条目）
  output_audit.csv             - 审查清单（MISMATCH / INVALID / 分类不一致）

  (--correct 模式额外生成)
  output_corrected_product.csv - 修正后成品（HIGH+MEDIUM 置信度 + 原OK）
  output_corrected_full.csv    - 修正后全量文件
  output_needs_manual.csv      - 需人工复核（LOW 置信度 + 无结果）

置信度说明:
  CORRECTED_HIGH   - 中文或英文标签精确匹配，自动采用
  CORRECTED_MEDIUM - 关键词交集匹配，自动采用
  CORRECTED_LOW    - 弱匹配，写入候选但不纳入成品，需人工确认
  NEEDS_MANUAL     - 搜索无结果，需人工填写
─────────────────────────────────────────────────────────────
"""

import sys
import argparse
import time
from pathlib import Path

# 让脚本支持两种运行方式：
#   方式A: cd validate && python main.py
#   方式B: cd openlex && python siim_concept_list/validate/main.py
_THIS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(_THIS_DIR))

from loader     import load_all   # noqa: E402
from validator  import run_validation     # noqa: E402
from classifier import run_classification # noqa: E402
from corrector  import run_correction     # noqa: E402
from reporter   import generate_reports, generate_corrected_reports  # noqa: E402


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="SIIM 概念词表 Wikidata 验证工具",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--skip-classify",
        action="store_true",
        help="跳过 P31/P279 分类推断（只做标签验证）",
    )
    parser.add_argument(
        "--correct",
        action="store_true",
        help="对 MISMATCH/INVALID 条目自动搜索并更正 QID",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path(__file__).parent / "output",
        help="报告输出目录（默认: validate/output/）",
    )
    parser.add_argument(
        "--csv-dir",
        type=Path,
        default=None,
        help="CSV 文件所在目录（默认: validate/ 的上级目录）",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    t0 = time.time()

    print("=" * 60)
    print("  SIIM 概念词表验证工具")
    print("=" * 60)

    # ── 步骤 0：加载 CSV ──────────────────────────────────────────
    df = load_all(args.csv_dir.resolve() if args.csv_dir else None)

    # ── 步骤 1：标签验证 ──────────────────────────────────────────
    print()
    df = run_validation(df)

    # ── 步骤 2：分类推断（可跳过）────────────────────────────────
    if args.skip_classify:
        print("\n[跳过] 分类推断（--skip-classify）")
        df["wikidata_p31_types"] = ""
        df["wikidata_category"]  = ""
        df["category_match"]     = "SKIPPED"
    else:
        print()
        df = run_classification(df)

    # ── 步骤 3：生成验证报告 ──────────────────────────────────────
    print()
    generate_reports(df, args.output_dir)

    # ── 步骤 4：QID 自动修正（可选）──────────────────────────────
    if args.correct:
        print()
        # df_audit 是审查清单的子集，传入 run_correction 作为修正范围
        audit_mask = (df["label_status"] != "OK") | (df["category_match"] == "NO")
        df_audit = df[audit_mask].copy()
        df = run_correction(df, df_audit)
        print()
        generate_corrected_reports(df, args.output_dir)

    elapsed = time.time() - t0
    print(f"\n  总耗时: {elapsed:.1f}s")
    print("  完成！")


if __name__ == "__main__":
    main()

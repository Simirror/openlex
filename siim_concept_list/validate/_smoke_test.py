"""快速冒烟测试脚本（前10条，含修正流程）"""
import sys
import pathlib

root = pathlib.Path(__file__).parent
sys.path.insert(0, str(root))

from loader import load_all
from validator import run_validation
from corrector import run_correction
from reporter import generate_reports, generate_corrected_reports

df = load_all()
df = df.head(10).copy()
df = run_validation(df)
df["wikidata_p31_types"] = ""
df["wikidata_category"] = ""
df["category_match"] = "SKIPPED"

generate_reports(df, root / "output_test")

# 测试修正流程
print("\n--- 修正步骤 ---")
audit_mask = df["label_status"].isin(["MISMATCH", "INVALID"])
df_audit = df[audit_mask].copy()
print(f"需修正: {len(df_audit)} 条")

df_corrected = run_correction(df, df_audit)
generate_corrected_reports(df_corrected, root / "output_test")

print("\nSMOKE TEST PASSED")

# 打印修正结果一览
import pandas as pd
full = pd.read_csv("output_test/output_corrected_full.csv")
cols = ["Wikidata_ID", "corrected_qid", "中文概念", "corrected_en_label", "correction_status"]
print(full[cols].to_string(index=False))

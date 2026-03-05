"""
loader.py
读取 siim_concept_list/ 下所有 CSV 文件，合并为统一 DataFrame。
"""
from pathlib import Path
import pandas as pd

# CSV 文件所在目录（validate/ 的上级）
CSV_DIR = Path(__file__).parent.parent

EXPECTED_COLS = ["分类", "子分类", "中文概念", "英文概念", "Wikidata_ID"]


def load_all(csv_dir: Path | None = None) -> pd.DataFrame:
    """读取所有 CSV，拼接为单一 DataFrame，并做基础清洗。"""
    search_dir = csv_dir or CSV_DIR
    csv_files = sorted(search_dir.glob("*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"在 {CSV_DIR} 下未找到任何 CSV 文件")

    frames = []
    for f in csv_files:
        df = pd.read_csv(f, encoding="utf-8", dtype=str)
        missing = [c for c in EXPECTED_COLS if c not in df.columns]
        if missing:
            print(f"  [WARN] {f.name} 缺少列: {missing}，已跳过")
            continue
        df = df[EXPECTED_COLS].copy()
        df["source_file"] = f.name
        frames.append(df)

    combined = pd.concat(frames, ignore_index=True)

    # 基础清洗
    combined["Wikidata_ID"] = combined["Wikidata_ID"].str.strip().str.upper()
    combined["中文概念"] = combined["中文概念"].str.strip()
    combined["英文概念"] = combined["英文概念"].str.strip()

    # 过滤无效 QID 行
    valid_mask = combined["Wikidata_ID"].str.match(r"^Q\d+$", na=False)
    invalid = (~valid_mask).sum()
    if invalid:
        print(f"  [WARN] 过滤掉 {invalid} 行无效 Wikidata_ID")
    combined = combined[valid_mask].reset_index(drop=True)

    print(f"[Loader] 共加载 {len(combined)} 条概念，来自 {len(frames)} 个文件")
    return combined

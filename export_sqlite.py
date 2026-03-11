"""
OpenLex - SQLite 封卷导出脚本

在 rebuild_pg_pipeline 完成后，或手动补丁更新后运行本脚本。
将 PG 数仓漏斗过滤后的数据导出为 Wasm 引擎消费的 SQLite 文件。

用法:
    uv run python export_sqlite.py
或通过 poe:
    uv run poe export
"""
import os
import sys
os.environ.setdefault("PYTHONIOENCODING", "utf-8")

from data_forge.pipeline.definitions import defs

print("=" * 60)
print("OpenLex  export_job (PG → SQLite)")
print("=" * 60)

result = defs.resolve_job_def("export_job").execute_in_process()

if result.success:
    print("\n✅ SQLite 封卷完成!")
    os._exit(0)
else:
    print("\n❌ 封卷失败，请检查 Dagster 事件日志。")
    os._exit(1)

"""
OpenLex - Dagster 流水线执行入口

通过 Dagster Python API 执行 rebuild_pg_pipeline job。
reset-pg-db 之后运行本脚本，将从 concepticon seeder 开始依序重建所有 PG 数据。
MongoDB 数据（kaikki_raw_*）不受 PG reset 影响，不需要重新提取。
"""
import os
import sys
os.environ.setdefault("PYTHONIOENCODING", "utf-8")

from data_forge.pipeline.definitions import defs

print("=" * 60)
print("OpenLex  rebuild_pg_pipeline")
print("=" * 60)

result = defs.resolve_job_def("rebuild_pg_pipeline").execute_in_process()

if result.success:
    print("\nPipeline 完成!")
    os._exit(0)   # Dagster cleanup finalizers 可能抛异常导致 exit(1)，强制退出
else:
    print("\nPipeline 失败，请检查 Dagster 事件日志。")
    os._exit(1)
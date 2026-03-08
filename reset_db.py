"""
OpenLex v3.2 - 数据库核爆与重建脚本 (Database Nuke & Pave)
用于在单进程安全环境下，安全地重置 PostgreSQL Schema。
"""

from sqlalchemy import create_engine
from openlex_core.models_pg import Base

print("🛡️ [OpenLex Prime] 正在连接 PostgreSQL 终极防线...")
engine = create_engine("postgresql+psycopg2://postgres:openlex_pg_password@localhost:5432/openlex_warehouse")

print("💥 正在核爆旧数据库 (Drop All)...")
Base.metadata.drop_all(engine)

print("✨ 正在按照 DBML 宪法重新铸造表结构 (Create All)...")
Base.metadata.create_all(engine)

print("✅ PostgreSQL 漏斗矩阵已完美重建！一切准备就绪。")
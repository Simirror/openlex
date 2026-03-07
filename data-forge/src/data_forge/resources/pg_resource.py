"""
OpenLex v3.2 - PostgreSQL Resource Connector
架构师防线：连接严格的关系型数仓 (The PG Funnel)。
"""

from dagster import ConfigurableResource
from sqlalchemy import create_engine, Engine

class PostgresResource(ConfigurableResource):
    """
    配置化的 PostgreSQL 连接器。
    默认参数已对齐项目根目录的 docker-compose.yml
    """
    # ⚠️ 必须使用兼容 SQLAlchemy 2.0 的 URL 格式
    uri: str = "postgresql+psycopg2://postgres:openlex_pg_password@localhost:5432/openlex_warehouse"

    def get_engine(self) -> Engine:
        """返回 SQLAlchemy 引擎实例，供下游进行 ORM 操作"""
        # 设置 pool_pre_ping=True 防止数据库连接意外断开导致的报错
        return create_engine(self.uri, pool_pre_ping=True)
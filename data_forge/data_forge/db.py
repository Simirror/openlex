from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from data_forge.core_config import settings

_engine = None

def get_pg_engine() -> Engine:
    """
    单例模式获取 PostgreSQL 引擎。
    在真实运行中，它会读取 settings 里的 pg_uri。
    """
    global _engine
    if _engine is None:
        # 生产环境应当配置 pool_size 和 max_overflow 以防止并发耗尽连接
        _engine = create_engine(settings.database.pg_uri, pool_size=10, max_overflow=20)
    return _engine
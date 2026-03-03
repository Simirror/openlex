import mongomock
from unittest.mock import patch, MagicMock
from dagster import build_asset_context

# 导入你的全局配置与目标资产
from data_forge.core_config import settings
from data_forge.plugins.kaikki.assets_transform import kaikki_pg_warehouse

# 1. Patch MongoDB 客户端，将其替换为纯内存的 mongomock
@patch("data_forge.plugins.kaikki.assets_transform.MongoClient")
# 2. Patch PG Engine 工厂，阻断真实的物理写入
@patch("data_forge.plugins.kaikki.assets_transform.get_pg_engine")
def test_kaikki_transform_asset(mock_get_engine, mock_mongo_client):
    
    # --- 阶段 A: 伪造数据湖 (Data Lake Setup) ---
    mock_db = mongomock.MongoClient()
    mock_mongo_client.return_value = mock_db
    
    # 强行覆盖测试配置，只跑英语
    settings.plugins["kaikki"].target_languages = ["English"]
    
    # 往内存 Mongo 塞入一条好数据，一条脏数据
    collection = mock_db["openlex_lake"]["kaikki_raw_english"]
    collection.insert_many([
        {"word": "good_word", "pos": "noun", "lang": "English", "lang_code": "en"}, # 会成功
        {"word": "bad_word", "lang": "English"} # 缺失 pos，会触发 Validation Error 进入 DLQ
    ])
    
    # --- 阶段 B: 伪造数据仓连接 (Data Warehouse Setup) ---
    mock_conn = MagicMock()
    mock_engine = MagicMock()
    # 模拟 with engine.begin() as conn:
    mock_engine.begin.return_value.__enter__.return_value = mock_conn 
    mock_get_engine.return_value = mock_engine
    
    # --- 阶段 C: 触发 Dagster 资产执行 ---
    # build_asset_context() 能伪造 Dagster 的执行上下文 (提供 logger 等)
    context = build_asset_context()
    
    # 执行流水线，传入 dummy 的上游资产信号
    result_stats = kaikki_pg_warehouse(context, kaikki_mongodb_collection="dummy_signal")
    
    # --- 阶段 D: 断言状态流转 ---
    assert result_stats["processed"] == 2
    assert result_stats["inserted"] == 1      # 只有 good_word 被清洗并触发了 PG 写入
    assert result_stats["dlq_dropped"] == 1   # bad_word 被成功拦截并踢入 DLQ
    
    # 验证 PG 确实被调用了 execute (验证批量写入逻辑被触发)
    assert mock_conn.execute.call_count == 1
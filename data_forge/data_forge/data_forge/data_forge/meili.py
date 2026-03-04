import meilisearch
from data_forge.core_config import settings

_meili_client = None

def get_meili_client() -> meilisearch.Client:
    """
    单例模式获取 Meilisearch 客户端。
    它将作为我们进行“概念模糊搜索”的核心引擎。
    """
    global _meili_client
    if _meili_client is None:
        _meili_client = meilisearch.Client(
            settings.database.meili_url, 
            settings.database.meili_key
        )
    return _meili_client
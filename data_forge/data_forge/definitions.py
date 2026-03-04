from pathlib import Path
from dagster import Definitions, load_assets_from_modules, FilesystemIOManager

# 📥 导入阶段 1 & 2: 提取与入湖资产 (Extract & Load)
from data_forge.plugins.kaikki import assets_extract as kaikki_extract
from data_forge.plugins.tatoeba import assets_extract as tatoeba_extract

# ⚙️ 导入阶段 3: 转换与入仓资产 (Transform) - 🚀 这里是刚刚补上的缺失环！
from data_forge.plugins.kaikki import assets_transform as kaikki_transform
from data_forge.plugins.tatoeba import assets_transform as tatoeba_transform
from data_forge.plugins.concepts import assets_seed as concepts_seed
# 引入基建模块 🚀
from data_forge import assets_init
# 持久化 IO Manager
io_storage_dir = Path("data/dagster_io")
io_storage_dir.mkdir(parents=True, exist_ok=True)
persistent_io_manager = FilesystemIOManager(base_dir=str(io_storage_dir))

# 在加载模块列表中加入 assets_init
all_assets = load_assets_from_modules([
    assets_init,         # 🛡️ 注入基建资产
    kaikki_extract, 
    tatoeba_extract,
    kaikki_transform,
    tatoeba_transform,
    concepts_seed
])

defs = Definitions(
    assets=all_assets,
    resources={"io_manager": persistent_io_manager}
)
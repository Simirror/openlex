"""
OpenLex v3.2 - Sprint Valve Loader
架构师防线：强制 Dagster 只处理 languages.yaml 中激活的语种。
"""

import yaml
from pathlib import Path
from typing import List, Dict, Any

def load_active_sprint_languages() -> List[Dict[str, Any]]:
    """
    向上冒泡寻找项目根目录的 languages.yaml，返回当前允许冲刺的语言列表。
    """
    current_dir = Path(__file__).resolve()
    yaml_path = None
    
    # 工业级寻址：一层层往上找，直到找到目标文件或到达文件系统根目录
    for parent in current_dir.parents:
        potential_path = parent / "languages.yaml"
        if potential_path.exists():
            yaml_path = potential_path
            break
            
    if not yaml_path:
        raise FileNotFoundError(
            f"⚠️ [架构师警告] 在 {current_dir} 及其所有父目录中均未找到控制阀文件 languages.yaml。系统拒绝启动流水线。"
        )
        
    with open(yaml_path, "r", encoding="utf-8") as f:
        config = yaml.safe_load(f)
        
    active_langs = config.get("active_sprint_languages", [])
    if not active_langs:
        raise ValueError("⚠️ [架构师警告] languages.yaml 中未配置任何激活的语言！")
        
    return active_langs
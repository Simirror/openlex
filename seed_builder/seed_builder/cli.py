# seed_builder/seed_builder/cli.py
import typer
import asyncio
import json
from pathlib import Path

from .wikidata_client import fetch_qnodes
from .quota_loader import load_quota_matrix
# ⚠️ 注意：这里假设你已经或即将创建 matrix_runner.py
from .matrix_runner import run_matrix, StrictQuotaError

app = typer.Typer(help="OpenLex Seed Builder - The Ontology Generator")

@app.command()
def build_wikidata(
    qnodes: str = typer.Argument(..., help="逗号分隔的 Q-Nodes，如 Q144,Q146"),
    # 💡 架构师修正：将默认路径基于 Monorepo 根目录对齐
    output: str = typer.Option(
        "artifacts/seed_latest.jsonl", "--out", "-o",
        help="成功概念的 JSONL 输出路径"
    ),
    dlq_output: str = typer.Option(
        "artifacts/seed_failed.jsonl", "--dlq", "-d",
        help="DLQ 失败节点的 JSONL 输出路径"
    ),
):
    """
    从 Wikidata 批量抓取概念节点并生成 JSONL 静态契约文件。
    失败节点自动输出至 DLQ 文件，主流程永不阻断。
    """
    node_list = [q.strip() for q in qnodes.split(",") if q.strip()]
    if not node_list:
        typer.secho("❌ 未提供任何 Q-Node，请检查输入。", fg=typer.colors.RED)
        raise typer.Exit(1)

    typer.secho(f"🚀 开始向 Wikidata 萃取 {len(node_list)} 个本体节点...", fg=typer.colors.CYAN)

    concepts, failed = asyncio.run(fetch_qnodes(node_list))

    out_path = Path(output)
    dlq_path = Path(dlq_output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    dlq_path.parent.mkdir(parents=True, exist_ok=True)

    with open(out_path, "w", encoding="utf-8") as f:
        for concept in concepts:
            f.write(concept.model_dump_json(exclude_none=True) + "\n")

    with open(dlq_path, "w", encoding="utf-8") as f:
        for item in failed:
            f.write(json.dumps(item, ensure_ascii=False) + "\n")

    total = len(node_list)
    success = len(concepts)
    fail_cnt = len(failed)

    typer.secho(
        f"\n{'='*50}\n"
        f"  📊 锻造摘要\n"
        f"{'='*50}\n"
        f"  总请求节点:  {total}\n"
        f"  ✅ 成功导出:  {success}  → {out_path.absolute()}\n"
        f"  ⚠️  DLQ 拦截:  {fail_cnt}  → {dlq_path.absolute()}\n"
        f"{'='*50}",
        fg=typer.colors.GREEN if fail_cnt == 0 else typer.colors.YELLOW
    )

    if fail_cnt > 0:
        typer.secho(f"\n⚠️  {fail_cnt} 个节点进入死信队列，请运行 orphans_resolver 补洞。", fg=typer.colors.YELLOW)

@app.command()
def build_from_matrix(
    # 💡 架构师修正：锚定至根目录下的正确路径
    matrix: str = typer.Option(
        "artifacts/quota_matrix_v3.yaml", "--matrix", "-m",
        help="配额矩阵 YAML 路径"
    ),
    output: str = typer.Option(
        "artifacts/seed_latest.jsonl", "--out", "-o",
        help="成功概念的 JSONL 输出路径"
    ),
    dlq_output: str = typer.Option(
        "artifacts/seed_failed.jsonl", "--dlq", "-d",
        help="DLQ 失败节点的 JSONL 输出路径"
    ),
):
    """
    从配额矩阵 YAML 驱动全自动提取。
    strict_quota=true 的 bucket 缺口触发熔断，流水线立刻停止。
    """
    typer.secho(f"📋 加载配额矩阵: {matrix}", fg=typer.colors.CYAN)
    try:
        quota_matrix = load_quota_matrix(matrix)
    except FileNotFoundError as e:
        typer.secho(f"❌ {e}", fg=typer.colors.RED)
        raise typer.Exit(1)
    except Exception as e:
        typer.secho(f"❌ 配额矩阵校验失败: {e}", fg=typer.colors.RED)
        raise typer.Exit(1)

    # 💡 兼容处理：计算总 Bucket 数量
    total_buckets = sum(len(d.buckets) for d in quota_matrix.domains.values())
    
    typer.secho(
        f"✅ 矩阵加载成功 (v{quota_matrix.version})，"
        f"共 {total_buckets} 个 bucket，"
        f"目标总量 {quota_matrix.total_target} 词。",
        fg=typer.colors.GREEN
    )

    typer.secho("\n🚀 开始按矩阵逐桶提取...", fg=typer.colors.CYAN)
    try:
        run_result = asyncio.run(run_matrix(quota_matrix))
    except StrictQuotaError as e:
        typer.secho(f"\n{e}", fg=typer.colors.RED)
        typer.secho("🔴 流水线已熔断，输出文件未写入。请修复后重试。", fg=typer.colors.RED)
        raise typer.Exit(2)

    out_path = Path(output)
    dlq_path = Path(dlq_output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    dlq_path.parent.mkdir(parents=True, exist_ok=True)

    all_concepts = [c for br in run_result.bucket_results for c in br.concepts]
    all_failed   = [f for br in run_result.bucket_results for f in br.failed]

    with open(out_path, "w", encoding="utf-8") as f:
        for concept in all_concepts:
            f.write(concept.model_dump_json(exclude_none=True) + "\n")

    with open(dlq_path, "w", encoding="utf-8") as f:
        for item in all_failed:
            f.write(json.dumps(item, ensure_ascii=False) + "\n")

    rate = run_result.success_rate * 100
    typer.secho(
        f"\n{'='*55}\n"
        f"  📊 矩阵锻造摘要 (v{quota_matrix.version})\n"
        f"{'='*55}\n"
        f"  目标配额:    {run_result.total_target}\n"
        f"  ✅ 实际产出:  {run_result.total_produced}  ({rate:.1f}%)  → {out_path.absolute()}\n"
        f"  ⚠️  DLQ 拦截:  {run_result.total_failed}                → {dlq_path.absolute()}\n"
        f"  📦 Buffer:   {run_result.buffer_pool} 个宽松配额缺口（已转入补偿池）\n"
        f"{'='*55}",
        fg=typer.colors.GREEN if run_result.total_failed == 0 else typer.colors.YELLOW
    )

    shortfall_buckets = [br for br in run_result.bucket_results if br.shortfall > 0]
    if shortfall_buckets:
        typer.secho("\n  需人工补洞的 bucket:", fg=typer.colors.YELLOW)
        for br in shortfall_buckets:
            typer.secho(
                f"    - [{br.bucket_name}] 缺 {br.shortfall} 个"
                f"（产出 {br.produced}/{br.quota}）",
                fg=typer.colors.YELLOW
            )

if __name__ == "__main__":
    app()
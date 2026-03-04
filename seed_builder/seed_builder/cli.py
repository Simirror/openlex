# seed_builder/seed_builder/cli.py
import sys

# Windows GBK 终端强制使用 UTF-8
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

import asyncio
import json
from pathlib import Path
from typing import Optional

import typer

from .wikidata_client import fetch_qnodes
from .quota_loader import load_quota_matrix, BucketStrategy
from .matrix_runner import run_matrix, StrictQuotaError
from .auditor import audit_jsonl, render_console, render_markdown
from .matrix_generator import generate_matrix, write_matrix_yaml

app = typer.Typer(
    help="OpenLex Seed Builder - The Ontology Generator",
    no_args_is_help=True,
)


# ---------------------------------------------------------------------------
# 辅助
# ---------------------------------------------------------------------------
_PRINCIPLE_COLOR = {
    "A": typer.colors.CYAN,
    "B": typer.colors.BLUE,
    "C": typer.colors.MAGENTA,
}


def _file_status(path) -> str:
    if path is None:
        return "-"
    return "[OK]" if path.exists() else "[MISS]"


# ---------------------------------------------------------------------------
# inspect-matrix
# ---------------------------------------------------------------------------
@app.command("inspect-matrix")
def inspect_matrix(
    matrix: str = typer.Option(
        "artifacts/quota_matrix_v3.yaml", "--matrix", "-m",
        help="配额矩阵 YAML 路径",
    ),
    show_files: bool = typer.Option(
        True, "--files/--no-files",
        help="是否检查并显示各 bucket 的外部文件状态",
    ),
):
    """【第一步】加载并校验配额矩阵 YAML，以表格形式展示所有 bucket 配置。"""
    typer.secho(f"\n[inspect] 加载矩阵: {matrix}", fg=typer.colors.CYAN)
    try:
        quota_matrix = load_quota_matrix(matrix)
    except FileNotFoundError as e:
        typer.secho(f"[ERROR] {e}", fg=typer.colors.RED)
        raise typer.Exit(1)
    except Exception as e:
        typer.secho(f"[ERROR] 配额矩阵校验失败: {e}", fg=typer.colors.RED)
        raise typer.Exit(1)

    W = 72
    SEP  = "=" * W
    SEP2 = "-" * W

    typer.echo(f"\n{SEP}")
    typer.secho(
        f"  矩阵版本: {quota_matrix.version}   "
        f"目标总量: {quota_matrix.total_target} 词   "
        f"领域数: {len(quota_matrix.domains)}",
        fg=typer.colors.GREEN,
    )
    typer.echo(SEP)

    total_buckets = 0
    manual_count  = 0
    sparql_count  = 0
    lexeme_count  = 0
    file_issues   = 0

    for domain_name, domain in quota_matrix.domains.items():
        typer.secho(f"\n  【{domain_name.upper()}】  ({domain.total_quota} 词)", fg=typer.colors.YELLOW, bold=True)
        typer.echo(f"  {SEP2}")
        typer.echo(
            f"  {'Bucket':<28} {'配额':>5}  {'策略':<16} {'原则':>4}  "
            f"{'fallback':<8}  {'subtlex':<8}  {'cefr'}"
        )
        typer.echo(f"  {SEP2}")

        for b in domain.buckets:
            total_buckets += 1
            strat = b.strategy

            if strat == BucketStrategy.SPARQL_SHALLOW:
                sparql_count += 1
            elif strat == BucketStrategy.LEXEME_SPARQL:
                lexeme_count += 1
            elif strat in (BucketStrategy.MANUAL_CURATION,
                           BucketStrategy.HYBRID_CURATION,
                           BucketStrategy.SCRIPT_GENERATED):
                manual_count += 1

            principle = b.rank_principle
            p_color = _PRINCIPLE_COLOR.get(principle, typer.colors.WHITE)
            p_str = f"[{principle}]"

            fb = _file_status(b.resolve_fallback_path())
            sx = _file_status(b.resolve_subtlex_path())
            ce = _file_status(b.resolve_cefr_path())

            if "[MISS]" in (fb + sx + ce):
                file_issues += 1

            lock = " [L]" if b.strict_quota else ""

            typer.echo(f"  {b.name:<28} {b.quota:>5}  {strat.value:<16} ", nl=False)
            typer.secho(p_str, fg=p_color, nl=False)
            typer.echo(f"  {fb:<8}  {sx:<8}  {ce}{lock}")

    typer.echo(f"\n{SEP}")
    typer.echo(f"  Bucket 汇总:  共 {total_buckets} 个")
    typer.echo(f"    SPARQL (原则A/B) : {sparql_count:>4} 个")
    typer.echo(f"    Lexeme (原则C)   : {lexeme_count:>4} 个")
    typer.echo(f"    本地/脚本        : {manual_count:>4} 个")
    typer.echo("")
    typer.echo("  原则说明:")
    typer.secho("    [A] sitelinks 降序  - 专有名词的跨语言知名度", fg=typer.colors.CYAN)
    typer.secho("    [B] statements 降序 - 具象名词的本体成熟度",   fg=typer.colors.BLUE)
    typer.secho("    [C] SUBTLEX 词频    - 动词/形容词的真实语料频率", fg=typer.colors.MAGENTA)

    if file_issues > 0:
        typer.secho(
            f"\n  [WARN] {file_issues} 个 bucket 存在缺失文件，"
            "请检查后再执行: seed-build build-from-matrix",
            fg=typer.colors.YELLOW,
        )
    else:
        typer.secho(
            "\n  [OK] 所有文件路径检查通过，可执行: seed-build build-from-matrix",
            fg=typer.colors.GREEN,
        )
    typer.echo(SEP + "\n")


# ---------------------------------------------------------------------------
# build-wikidata
# ---------------------------------------------------------------------------
@app.command("build-wikidata")
def build_wikidata(
    qnodes: str = typer.Argument(..., help="逗号分隔的 Q-Nodes，如 Q144,Q146"),
    output: str = typer.Option(
        "artifacts/seed_latest.jsonl", "--out", "-o",
        help="成功概念的 JSONL 输出路径"
    ),
    dlq_output: str = typer.Option(
        "artifacts/seed_failed.jsonl", "--dlq", "-d",
        help="DLQ 失败节点的 JSONL 输出路径"
    ),
):
    """直接按 Q-Node 列表从 Wikidata 拉取并富化，生成 JSONL。"""
    node_list = [n.strip() for n in qnodes.split(",") if n.strip()]
    if not node_list:
        typer.secho("[ERROR] 未提供任何 Q-Node，请检查输入。", fg=typer.colors.RED)
        raise typer.Exit(1)

    typer.secho(f"[build-wikidata] 向 Wikidata 查询 {len(node_list)} 个节点...", fg=typer.colors.CYAN)
    success_concepts, failed_items = asyncio.run(fetch_qnodes(node_list))

    out_path = Path(output)
    dlq_path = Path(dlq_output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    dlq_path.parent.mkdir(parents=True, exist_ok=True)

    with open(out_path, "w", encoding="utf-8") as f:
        for concept in success_concepts:
            f.write(concept.model_dump_json(exclude_none=True) + "\n")
    with open(dlq_path, "w", encoding="utf-8") as f:
        for item in failed_items:
            f.write(json.dumps(item, ensure_ascii=False) + "\n")

    total_nodes = len(node_list)
    success     = len(success_concepts)
    fail_cnt    = len(failed_items)
    typer.secho(
        f"\n{'='*50}\n  [SUMMARY]\n{'='*50}\n"
        f"  总请求: {total_nodes}\n"
        f"  [OK] 成功: {success}  -> {out_path}\n"
        f"  [DLQ]:    {fail_cnt}  -> {dlq_path}\n{'='*50}",
        fg=typer.colors.GREEN if fail_cnt == 0 else typer.colors.YELLOW,
    )


# ---------------------------------------------------------------------------
# build-from-matrix
# ---------------------------------------------------------------------------
@app.command("build-from-matrix")
def build_from_matrix(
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
    """【第二步】按配额矩阵逐 bucket 向 Wikidata 查询，生成最终 JSONL 产出。"""
    typer.secho(f"[build] 加载配额矩阵: {matrix}", fg=typer.colors.CYAN)
    try:
        quota_matrix = load_quota_matrix(matrix)
    except FileNotFoundError as e:
        typer.secho(f"[ERROR] {e}", fg=typer.colors.RED)
        raise typer.Exit(1)
    except Exception as e:
        typer.secho(f"[ERROR] 配额矩阵校验失败: {e}", fg=typer.colors.RED)
        raise typer.Exit(1)

    total_buckets = sum(len(d.buckets) for d in quota_matrix.domains.values())
    typer.secho(
        f"\n  矩阵 v{quota_matrix.version}  |  {total_buckets} 个 bucket  |  目标 {quota_matrix.total_target} 词",
        fg=typer.colors.CYAN,
    )
    try:
        run_result = asyncio.run(run_matrix(quota_matrix))
    except StrictQuotaError as e:
        typer.secho(f"\n{e}", fg=typer.colors.RED)
        typer.secho("[ERROR] 流水线已熔断，输出文件未写入。", fg=typer.colors.RED)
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
        f"\n{'='*55}\n  [SUMMARY] 矩阵锻造摘要 (v{quota_matrix.version})\n{'='*55}\n"
        f"  目标配额: {run_result.total_target}\n"
        f"  [OK] 产出: {run_result.total_produced}  ({rate:.1f}%)  -> {out_path}\n"
        f"  [DLQ]:    {run_result.total_failed}                -> {dlq_path}\n"
        f"  Buffer:   {run_result.buffer_pool} 个宽松配额缺口\n{'='*55}",
        fg=typer.colors.GREEN if run_result.total_failed == 0 else typer.colors.YELLOW,
    )

    shortfall_buckets = [br for br in run_result.bucket_results if br.shortfall > 0]
    if shortfall_buckets:
        typer.secho("\n  需人工补洞的 bucket:", fg=typer.colors.YELLOW)
        for br in shortfall_buckets:
            typer.secho(
                f"    [{br.bucket_name}] 缺 {br.shortfall} 个（{br.produced}/{br.quota}）",
                fg=typer.colors.YELLOW,
            )


# ---------------------------------------------------------------------------
# audit
# ---------------------------------------------------------------------------
@app.command()
def audit(
    input_file: str = typer.Option(
        "artifacts/seed_latest.jsonl", "--input", "-i",
        help="待审计的 JSONL 文件路径"
    ),
    md_output: Optional[str] = typer.Option(
        None, "--md",
        help="可选：将报告导出为 Markdown 文件的路径"
    ),
    verbose: bool = typer.Option(
        False, "--verbose", "-v",
        help="是否在各 POS 分组下展示概念样本列表"
    ),
):
    """读取 JSONL 产出文件，生成多维度审计报表。"""
    in_path = Path(input_file)
    if not in_path.exists():
        typer.secho(f"[ERROR] 文件不存在: {in_path.absolute()}", fg=typer.colors.RED)
        raise typer.Exit(1)

    typer.secho(f"[audit] 正在分析: {in_path.absolute()}", fg=typer.colors.CYAN)
    report = audit_jsonl(in_path)
    typer.echo(render_console(report, verbose=verbose))

    if md_output:
        md_path = Path(md_output)
        md_path.parent.mkdir(parents=True, exist_ok=True)
        md_path.write_text(render_markdown(report), encoding="utf-8")
        typer.secho(f"[audit] Markdown 报告 -> {md_path.absolute()}", fg=typer.colors.GREEN)

    if report.parse_errors:
        typer.secho(f"[WARN] {len(report.parse_errors)} 行解析失败", fg=typer.colors.YELLOW)
    zh_missing = len(report.missing_chinese)
    if zh_missing > 0:
        typer.secho(
            f"[WARN] {zh_missing} 个概念缺少中文锚点（{zh_missing / report.total * 100:.1f}%）",
            fg=typer.colors.YELLOW,
        )


# ---------------------------------------------------------------------------
# generate-matrix
# ---------------------------------------------------------------------------
@app.command("generate-matrix")
def generate_matrix_cmd(
    cefr_file: Optional[str] = typer.Option(
        None, "--cefr-file", "-c",
        help="CEFR-J CSV 文件路径"
    ),
    total: int = typer.Option(3000, "--total", "-n", help="期望的总词条数"),
    levels: Optional[str] = typer.Option(
        "A1,A2,B1,B2", "--levels", "-l",
        help="纳入计算的 CEFR 等级，逗号分隔"
    ),
    output: str = typer.Option(
        "artifacts/quota_matrix_generated.yaml", "--output", "-o",
        help="输出的 YAML 文件路径"
    ),
    version: str = typer.Option("auto", "--version", "-V", help="写入 YAML 的版本字符串"),
):
    """根据 CEFR-J 词汇分布自动计算各 bucket 配额，生成完整的配额矩阵 YAML。"""
    if cefr_file:
        cefr_path = Path(cefr_file)
    else:
        cefr_path = Path(__file__).parents[1] / "data" / "cefrj-vocabulary-profile-1.5.csv"
        if not cefr_path.exists():
            cefr_path = Path("data") / "cefrj-vocabulary-profile-1.5.csv"

    if not cefr_path.exists():
        typer.secho(
            f"[ERROR] 找不到 CEFR-J 文件: {cefr_path}\n   请通过 --cefr-file 指定路径。",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1)

    level_list  = [lv.strip().upper() for lv in (levels or "A1,A2,B1,B2").split(",") if lv.strip()]
    output_path = Path(output)

    typer.secho(f"[generate] 读取 CEFR-J: {cefr_path.name}", fg=typer.colors.CYAN)
    typer.secho(f"   等级范围: {', '.join(level_list)}   目标总量: {total}", fg=typer.colors.CYAN)

    matrix = generate_matrix(
        cefr_path=cefr_path,
        total_target=total,
        levels=level_list,
        version=version,
    )
    write_matrix_yaml(matrix, output_path)

    typer.secho(f"\n[OK] 矩阵已生成: {output_path.absolute()}", fg=typer.colors.GREEN)
    typer.secho(
        f"\n   下一步: uv run seed-build inspect-matrix --matrix {output_path}",
        fg=typer.colors.BRIGHT_BLACK,
    )


# ---------------------------------------------------------------------------
# forge  (一条龙)
# ---------------------------------------------------------------------------
@app.command("forge")
def forge(
    matrix: str = typer.Option(
        "artifacts/quota_matrix_v3.yaml", "--matrix", "-m",
        help="配额矩阵 YAML 路径（--auto-matrix 时此路径为生成目标）",
    ),
    auto_matrix: bool = typer.Option(
        False, "--auto-matrix", "-a",
        help="先从 CEFR-J 算法生成矩阵再执行，而非直接使用现有 YAML",
    ),
    cefr_file: Optional[str] = typer.Option(
        None, "--cefr-file", "-c",
        help="CEFR-J CSV 路径（仅 --auto-matrix 时有效）",
    ),
    total: int = typer.Option(3000, "--total", "-n", help="目标词条总量（仅 --auto-matrix 时有效）"),
    levels: Optional[str] = typer.Option(
        "A1,A2,B1,B2", "--levels", "-l",
        help="CEFR 等级范围，逗号分隔（仅 --auto-matrix 时有效）",
    ),
    output: str = typer.Option("artifacts/seed_latest.jsonl", "--out", "-o", help="JSONL 产出路径"),
    dlq_output: str = typer.Option("artifacts/seed_failed.jsonl", "--dlq", "-d", help="DLQ JSONL 路径"),
    audit_md: Optional[str] = typer.Option(None, "--audit-md", help="审计报告 Markdown 输出路径"),
    dry_run: bool = typer.Option(False, "--dry-run", help="只校验配置，不发送任何 Wikidata 请求"),
):
    """
    一条龙串联全部步骤:

    \b
    1. [可选] --auto-matrix  -- 从 CEFR-J 算法生成配额矩阵 YAML
    2.        inspect        -- 校验矩阵，展示 bucket 概要
    3.        build          -- 向 Wikidata 查询，产出 JSONL
    4.        audit          -- 生成多维度审计报告

    \b
    常用示例:
      seed-build forge                              # 使用默认矩阵直接运行
      seed-build forge --dry-run                   # 只校验配置，不发请求
      seed-build forge --auto-matrix --total 3000  # 先算法生成矩阵再运行
      seed-build forge --auto-matrix --audit-md artifacts/report.md
    """
    W   = 62
    SEP = "=" * W

    def _banner(step: str, title: str, color=typer.colors.CYAN) -> None:
        typer.secho(f"\n{SEP}", fg=color)
        typer.secho(f"  {step}  {title}", fg=color, bold=True)
        typer.secho(SEP, fg=color)

    matrix_path = Path(matrix)

    # -- 1/4: 算法生成矩阵（可选）
    if auto_matrix:
        _banner("[1/4]", "算法生成配额矩阵")
        if cefr_file:
            cefr_path = Path(cefr_file)
        else:
            cefr_path = Path(__file__).parents[1] / "data" / "cefrj-vocabulary-profile-1.5.csv"
            if not cefr_path.exists():
                cefr_path = Path("data") / "cefrj-vocabulary-profile-1.5.csv"
        if not cefr_path.exists():
            typer.secho(f"  [ERROR] CEFR-J 文件未找到: {cefr_path}", fg=typer.colors.RED)
            raise typer.Exit(1)
        level_list = [lv.strip().upper() for lv in (levels or "A1,A2,B1,B2").split(",") if lv.strip()]
        typer.secho(
            f"   CEFR-J : {cefr_path.name}\n"
            f"   等级   : {', '.join(level_list)}\n"
            f"   目标   : {total} 词",
            fg=typer.colors.BRIGHT_BLACK,
        )
        mat_dict = generate_matrix(cefr_path=cefr_path, total_target=total, levels=level_list)
        write_matrix_yaml(mat_dict, matrix_path)
        typer.secho(f"   矩阵写入: {matrix_path}  (实际配额 {mat_dict['total_target']})", fg=typer.colors.GREEN)
    else:
        typer.secho(f"\n[1/4] 使用现有矩阵: {matrix_path}", fg=typer.colors.BRIGHT_BLACK)

    # -- 2/4: 加载 & 校验矩阵
    _banner("[2/4]", "校验配额矩阵")
    try:
        quota_matrix = load_quota_matrix(str(matrix_path))
    except FileNotFoundError as e:
        typer.secho(f"  [ERROR] {e}", fg=typer.colors.RED)
        raise typer.Exit(1)
    except Exception as e:
        typer.secho(f"  [ERROR] 矩阵校验失败: {e}", fg=typer.colors.RED)
        raise typer.Exit(1)

    total_buckets_count = sum(len(d.buckets) for d in quota_matrix.domains.values())
    typer.secho(
        f"   v{quota_matrix.version}  |  {total_buckets_count} 个 bucket  |  目标 {quota_matrix.total_target} 词",
        fg=typer.colors.GREEN,
    )

    missing_files: list = []
    for domain in quota_matrix.domains.values():
        for b in domain.buckets:
            for label, resolver in [
                ("fallback", b.resolve_fallback_path),
                ("subtlex",  b.resolve_subtlex_path),
                ("cefr",     b.resolve_cefr_path),
            ]:
                p = resolver()
                if p and not p.exists():
                    missing_files.append(f"[{b.name}] {label}: {p}")

    if missing_files:
        typer.secho("  [ERROR] 以下文件缺失，终止执行:", fg=typer.colors.RED)
        for mf in missing_files:
            typer.secho(f"    {mf}", fg=typer.colors.RED)
        raise typer.Exit(1)

    typer.secho("   [OK] 所有文件路径检查通过", fg=typer.colors.GREEN)

    if dry_run:
        typer.secho("\n  [--dry-run] 配置合法。未发送任何请求。", fg=typer.colors.YELLOW)
        raise typer.Exit(0)

    # -- 3/4: 执行矩阵查询
    _banner("[3/4]", "向 Wikidata 查询（数分钟）")
    try:
        run_result = asyncio.run(run_matrix(quota_matrix))
    except StrictQuotaError as e:
        typer.secho(f"\n  [ERROR] {e}", fg=typer.colors.RED)
        typer.secho("  流水线已熔断，输出未写入。", fg=typer.colors.RED)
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
        f"   产出 : {run_result.total_produced} 词 ({rate:.1f}%)  -> {out_path}\n"
        f"   DLQ  : {run_result.total_failed} 条             -> {dlq_path}",
        fg=typer.colors.GREEN if run_result.total_failed == 0 else typer.colors.YELLOW,
    )
    shortfall_buckets = [br for br in run_result.bucket_results if br.shortfall > 0]
    if shortfall_buckets:
        typer.secho("   缺口 bucket:", fg=typer.colors.YELLOW)
        for br in shortfall_buckets:
            typer.secho(
                f"     [{br.bucket_name}] 缺 {br.shortfall} 个（{br.produced}/{br.quota}）",
                fg=typer.colors.YELLOW,
            )

    # -- 4/4: 审计报告
    _banner("[4/4]", "生成审计报告")
    report = audit_jsonl(out_path)
    typer.echo(render_console(report, verbose=False))

    if audit_md:
        md_path = Path(audit_md)
        md_path.parent.mkdir(parents=True, exist_ok=True)
        md_path.write_text(render_markdown(report), encoding="utf-8")
        typer.secho(f"   Markdown 报告 -> {md_path.absolute()}", fg=typer.colors.GREEN)

    # 最终横幅
    status_color = typer.colors.GREEN if run_result.total_failed == 0 else typer.colors.YELLOW
    typer.secho(f"\n{SEP}", fg=status_color, bold=True)
    typer.secho(
        f"  Forge 完成  |  {run_result.total_produced} 词  |  成功率 {rate:.1f}%"
        + (f"  |  DLQ {run_result.total_failed}" if run_result.total_failed else ""),
        fg=status_color, bold=True,
    )
    typer.secho(f"{SEP}\n", fg=status_color, bold=True)


if __name__ == "__main__":
    app()

/**
 * OpenLex v3.2 - Engine Core: Deno 宿主服务器
 *
 * 职责：
 *   1. 加载 Rust 编译的 Wasm 模块（wasm32-wasip1）
 *   2. 通过 Deno KV 维护出题历史防重 + SRS 进度（外部状态）
 *   3. 暴露 HTTP API 供前端/游戏客户端调用
 *   4. 监听 SQLite 版本变更，发起热重载
 *
 * 构建 Wasm: cargo build --target wasm32-wasip1 --release
 * 运行:       deno run --allow-read --allow-net --allow-env --unstable-kv main.ts
 */

import { serve } from "https://deno.land/std@0.220.0/http/server.ts";

// ── 配置 ──────────────────────────────────────────────────────────────────────

const SQLITE_PATH = Deno.env.get("OPENLEX_SQLITE_PATH") ??
  "../data_lake/../exports/openlex_eng_est_fra_jpn_rus_spa_zho.sqlite";
const WASM_PATH = Deno.env.get("OPENLEX_WASM_PATH") ??
  "../target/wasm32-wasip1/release/libopenlex_engine.wasm";
const PORT = parseInt(Deno.env.get("OPENLEX_PORT") ?? "8787");

// SRS 间隔（天）：Spaced Repetition System 标准曲线
const SRS_INTERVALS = [1, 3, 7, 14, 30, 90];

// ── Wasm 模块加载 ─────────────────────────────────────────────────────────────

interface EngineExports {
  memory: WebAssembly.Memory;
  engine_init(pathPtr: number, pathLen: number): number;
  engine_version(): number;
  quiz_generate(reqPtr: number, reqLen: number): number;
  quiz_validate(
    reqPtr: number,
    reqLen: number,
    ansPtr: number,
    ansLen: number,
  ): number;
  free_string(ptr: number): void;
}

let wasmExports: EngineExports | null = null;
let currentDbVersionId = "";

/** 将 UTF-8 字符串写入 Wasm 内存，返回 (ptr, len) */
function writeString(
  mem: WebAssembly.Memory,
  str: string,
): [number, number] {
  const encoded = new TextEncoder().encode(str);
  // 使用 malloc 或直接在已知区域写入
  // ⚠️ WASI 目标下需要导出 malloc/free，此处简化为固定缓冲区策略
  // 生产环境应导出 alloc(size: i32) -> i32 函数
  const buf = new Uint8Array(mem.buffer, 0, encoded.length);
  // 实际实现: 调用 Wasm 侧的 alloc，此处为原型骨架
  buf.set(encoded);
  return [0, encoded.length];
}

/** 从 Wasm 内存读取 null-terminated C string */
function readCString(mem: WebAssembly.Memory, ptr: number): string {
  const bytes = new Uint8Array(mem.buffer, ptr);
  let end = 0;
  while (bytes[end] !== 0) end++;
  return new TextDecoder().decode(bytes.subarray(0, end));
}

async function loadWasm(): Promise<boolean> {
  try {
    const wasmBytes = await Deno.readFile(WASM_PATH);
    const { instance } = await WebAssembly.instantiate(wasmBytes, {
      // WASI imports（需要 Deno 的 WASI polyfill）
      wasi_snapshot_preview1: buildWasiImports(),
    });
    wasmExports = instance.exports as unknown as EngineExports;

    // 初始化引擎，传入 SQLite 路径
    const pathBytes = new TextEncoder().encode(SQLITE_PATH);
    const mem = wasmExports.memory;
    // TODO: 使用 Wasm 侧 alloc 函数分配内存（此处为骨架）
    const initResult = wasmExports.engine_init(0, pathBytes.length);
    if (initResult !== 0) {
      console.error(`[Engine] engine_init failed: code ${initResult}`);
      return false;
    }

    const versionPtr = wasmExports.engine_version();
    currentDbVersionId = readCString(mem, versionPtr);
    wasmExports.free_string(versionPtr);

    console.log(`✅ [Engine] Wasm 加载完成, DB version: ${currentDbVersionId}`);
    return true;
  } catch (err) {
    console.error(`❌ [Engine] Wasm 加载失败: ${err}`);
    return false;
  }
}

/** WASI 系统调用 shim（最小实现，供 rusqlite + std 使用） */
function buildWasiImports(): Record<string, CallableFunction> {
  return {
    proc_exit: (code: number) => { throw new Error(`WASI proc_exit: ${code}`); },
    fd_write: () => 0,
    fd_read: () => 0,
    fd_close: () => 0,
    fd_seek: () => 0,
    fd_prestat_get: () => 8, // EBADF
    fd_prestat_dir_name: () => 0,
    path_open: () => 0,
    clock_time_get: (_id: number, _precision: bigint, ptr: number) => {
      const mem = wasmExports!.memory;
      const view = new DataView(mem.buffer, ptr);
      view.setBigUint64(0, BigInt(Date.now()) * 1_000_000n, true);
      return 0;
    },
    random_get: (ptr: number, len: number) => {
      const mem = wasmExports!.memory;
      const buf = new Uint8Array(mem.buffer, ptr, len);
      crypto.getRandomValues(buf);
      return 0;
    },
    environ_get: () => 0,
    environ_sizes_get: () => 0,
    args_get: () => 0,
    args_sizes_get: () => 0,
  };
}

// ── Deno KV 状态管理 ──────────────────────────────────────────────────────────

const kv = await Deno.openKv();

/** 获取用户的出题历史（防重 word_id 列表） */
async function getHistory(userId: string, langId: string): Promise<number[]> {
  const key = ["history", userId, langId];
  const entry = await kv.get<number[]>(key);
  return entry.value ?? [];
}

/** 追加新出题词汇到历史记录 */
async function appendHistory(
  userId: string,
  langId: string,
  wordIds: number[],
): Promise<void> {
  const key = ["history", userId, langId];
  const existing = (await kv.get<number[]>(key)).value ?? [];
  // 保留最近 500 条防重，避免无限增长
  const updated = [...existing, ...wordIds].slice(-500);
  await kv.set(key, updated);
}

/** SRS 进度：记录某词汇的复习状态 */
interface SrsEntry {
  wordId: number;
  level: number;      // 当前 SRS 层级 (0-5)
  nextReview: number; // Unix timestamp (ms)
  lastCorrect: boolean;
}

async function getSrsEntry(
  userId: string,
  wordId: number,
): Promise<SrsEntry | null> {
  const key = ["srs", userId, wordId];
  return (await kv.get<SrsEntry>(key)).value;
}

async function updateSrsEntry(
  userId: string,
  wordId: number,
  correct: boolean,
): Promise<SrsEntry> {
  const key = ["srs", userId, wordId];
  const entry = (await kv.get<SrsEntry>(key)).value ?? {
    wordId,
    level: 0,
    nextReview: Date.now(),
    lastCorrect: false,
  };

  const newLevel = correct
    ? Math.min(entry.level + 1, SRS_INTERVALS.length - 1)
    : Math.max(0, entry.level - 1);

  const intervalDays = SRS_INTERVALS[newLevel];
  const updated: SrsEntry = {
    wordId,
    level: newLevel,
    nextReview: Date.now() + intervalDays * 86_400_000,
    lastCorrect: correct,
  };
  await kv.set(key, updated);
  return updated;
}

// ── HTTP 路由 ─────────────────────────────────────────────────────────────────

function corsHeaders(): Headers {
  return new Headers({
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Authorization",
    "Content-Type": "application/json",
  });
}

function jsonResponse(data: unknown, status = 200): Response {
  return new Response(JSON.stringify(data), {
    status,
    headers: corsHeaders(),
  });
}

function errorResponse(message: string, status = 500): Response {
  return jsonResponse({ error: message }, status);
}

async function handleRequest(req: Request): Promise<Response> {
  const url = new URL(req.url);

  // CORS preflight
  if (req.method === "OPTIONS") {
    return new Response(null, { headers: corsHeaders() });
  }

  // ── GET /health ───────────────────────────────────────────────────────────
  if (url.pathname === "/health" && req.method === "GET") {
    return jsonResponse({
      status: "ok",
      wasm_loaded: wasmExports !== null,
      db_version: currentDbVersionId,
    });
  }

  // ── POST /quiz/generate ───────────────────────────────────────────────────
  if (url.pathname === "/quiz/generate" && req.method === "POST") {
    if (!wasmExports) return errorResponse("Engine not initialized", 503);

    const body = await req.json().catch(() => null);
    if (!body) return errorResponse("Invalid JSON body", 400);

    const userId = body.user_id as string ?? "anonymous";
    const langId = body.target_lang_id as string ?? "eng";

    // 从 KV 注入历史防重
    const history = await getHistory(userId, langId);
    body.excluded_word_ids = [
      ...(body.excluded_word_ids ?? []),
      ...history,
    ];

    // 调用 Wasm 出题引擎
    // ⚠️ 完整实现需要正确的 Wasm 内存分配。此处为原型骨架，返回占位响应。
    // 生产实现：1) alloc(reqBytes.length) → ptr; 2) 写入内存; 3) quiz_generate(ptr, len)
    const reqJson = JSON.stringify(body);
    console.log(`[Engine] quiz/generate request: ${reqJson.slice(0, 100)}...`);

    // TODO: 实现完整的 Wasm 内存桥接后解注释
    // const [reqPtr, reqLen] = writeString(wasmExports.memory, reqJson);
    // const resultPtr = wasmExports.quiz_generate(reqPtr, reqLen);
    // const resultJson = readCString(wasmExports.memory, resultPtr);
    // wasmExports.free_string(resultPtr);

    // 骨架响应（待 Wasm ABI 完整实现后替换）
    return jsonResponse({
      _status: "wasm_bridge_pending",
      _message: "Wasm memory ABI bridge is being implemented. Engine logic is ready.",
      db_version: currentDbVersionId,
      request_echo: body,
    });
  }

  // ── POST /quiz/validate ───────────────────────────────────────────────────
  if (url.pathname === "/quiz/validate" && req.method === "POST") {
    if (!wasmExports) return errorResponse("Engine not initialized", 503);

    const body = await req.json().catch(() => null);
    if (!body) return errorResponse("Invalid JSON body", 400);

    const userId = body.user_id as string ?? "anonymous";
    const wordId = body.word_id as number;
    const isCorrect = body.is_correct as boolean ?? false;

    // 更新 SRS 进度
    const srsResult = await updateSrsEntry(userId, wordId, isCorrect);

    // 追加到防重历史（答对才加入防重，答错的词继续复习）
    if (isCorrect) {
      await appendHistory(userId, body.target_lang_id ?? "eng", [wordId]);
    }

    return jsonResponse({
      srs: srsResult,
      _message: "Wasm validate bridge pending",
    });
  }

  // ── GET /srs/due ──────────────────────────────────────────────────────────
  if (url.pathname === "/srs/due" && req.method === "GET") {
    const userId = url.searchParams.get("user_id") ?? "anonymous";
    const langId = url.searchParams.get("lang_id") ?? "eng";

    // 扫描该用户所有 SRS 条目，返回到期需复习的 word_id
    const prefix = ["srs", userId];
    const due: number[] = [];
    const now = Date.now();

    const iter = kv.list<SrsEntry>({ prefix });
    for await (const entry of iter) {
      if (entry.value.nextReview <= now) {
        due.push(entry.value.wordId);
      }
    }

    return jsonResponse({ user_id: userId, lang_id: langId, due_word_ids: due });
  }

  return errorResponse("Not found", 404);
}

// ── 热重载监控 ────────────────────────────────────────────────────────────────

async function watchDbVersion(): Promise<void> {
  // 每 60s 检查一次 SQLite 文件的 version_id（通过 _meta 表）
  // 实际生产中可通过文件 mtime 或 inotify 触发
  setInterval(async () => {
    try {
      // SQLite 直读 _meta: 无法在 Deno 中直接查询，需通过 Wasm 侧的 engine_version()
      if (wasmExports) {
        const versionPtr = wasmExports.engine_version();
        const newVersion = readCString(wasmExports.memory, versionPtr);
        wasmExports.free_string(versionPtr);

        if (newVersion !== currentDbVersionId && newVersion !== "NOT_INITIALIZED") {
          console.log(
            `🔄 [Engine] DB 版本变更: ${currentDbVersionId} → ${newVersion}，触发热重载...`,
          );
          currentDbVersionId = newVersion;
          // 热重载：重新初始化 Wasm 模块（无宕机切换）
          await loadWasm();
        }
      }
    } catch (e) {
      console.error(`[Engine] 热重载检查失败: ${e}`);
    }
  }, 60_000);
}

// ── 启动 ──────────────────────────────────────────────────────────────────────

console.log("🚀 [OpenLex Engine Core] 启动中...");
const loaded = await loadWasm();
if (!loaded) {
  console.warn(
    "⚠️  Wasm 加载失败（可能 .wasm 文件尚未编译），服务器以降级模式启动。",
  );
  console.warn(
    "   构建命令: cargo build --target wasm32-wasip1 --release",
  );
}

watchDbVersion();

console.log(`✅ [OpenLex Engine Core] 监听端口 ${PORT}`);
await serve(handleRequest, { port: PORT });

/// OpenLex v3.2 - Engine Core 入口
///
/// Wasm 公开 API（供 Deno 宿主调用）：
///   - `quiz_generate(request_json: &str) -> String`   → QuizBatch JSON
///   - `quiz_validate(request_json: &str, correct_answer: &str) -> String` → ValidateResult JSON
///
/// 在 WASI 环境下：
///   - SQLite 通过普通文件路径打开（由 Deno 通过 --allow-read 授权）
///   - 状态（历史防重/SRS 进度）完全由 Deno KV 外部管理，引擎无状态

pub mod db;
pub mod engine;
pub mod models;
pub mod validator;

use std::sync::OnceLock;

use crate::db::Db;
use crate::models::{QuizRequest, ValidateRequest};

// 模块级单例 DB，避免每次调用重新打开文件
static DB: OnceLock<Db> = OnceLock::new();

/// 初始化（由 Deno 在启动时调用一次）
/// 
/// # Arguments
/// * `db_path` - SQLite 文件路径（绝对路径，需 Deno --allow-read）
#[no_mangle]
pub extern "C" fn engine_init(db_path_ptr: *const u8, db_path_len: usize) -> i32 {
    let path = unsafe {
        let bytes = std::slice::from_raw_parts(db_path_ptr, db_path_len);
        match std::str::from_utf8(bytes) {
            Ok(s) => s,
            Err(_) => return -1,
        }
    };

    match Db::open(path) {
        Ok(db) => {
            let _ = DB.set(db);
            0
        }
        Err(e) => {
            eprintln!("[Engine] DB open failed: {e}");
            -2
        }
    }
}

/// 出题 API（JSON in → JSON out）
///
/// Returns: 序列化的 `QuizBatch` JSON，或错误字符串（以 `ERROR:` 前缀）
#[no_mangle]
pub extern "C" fn quiz_generate(req_ptr: *const u8, req_len: usize) -> *mut u8 {
    let json_str = unsafe {
        let bytes = std::slice::from_raw_parts(req_ptr, req_len);
        match std::str::from_utf8(bytes) {
            Ok(s) => s,
            Err(e) => return string_to_ptr(format!("ERROR:invalid utf8: {e}")),
        }
    };

    let request: QuizRequest = match serde_json::from_str(json_str) {
        Ok(r) => r,
        Err(e) => return string_to_ptr(format!("ERROR:invalid request JSON: {e}")),
    };

    let db = match DB.get() {
        Some(db) => db,
        None => return string_to_ptr("ERROR:engine not initialized, call engine_init first".to_string()),
    };

    match engine::generate_quiz(db, &request) {
        Ok(batch) => match serde_json::to_string(&batch) {
            Ok(json) => string_to_ptr(json),
            Err(e) => string_to_ptr(format!("ERROR:serialization failed: {e}")),
        },
        Err(e) => string_to_ptr(format!("ERROR:{e}")),
    }
}

/// 答案校验 API（JSON in → JSON out）
///
/// # Arguments
/// * `req_json` - 序列化的 `ValidateRequest` JSON
/// * `correct_answer` - 正确答案字符串
#[no_mangle]
pub extern "C" fn quiz_validate(
    req_ptr: *const u8,
    req_len: usize,
    ans_ptr: *const u8,
    ans_len: usize,
) -> *mut u8 {
    let req_str = unsafe {
        let bytes = std::slice::from_raw_parts(req_ptr, req_len);
        match std::str::from_utf8(bytes) {
            Ok(s) => s,
            Err(e) => return string_to_ptr(format!("ERROR:invalid utf8 req: {e}")),
        }
    };
    let ans_str = unsafe {
        let bytes = std::slice::from_raw_parts(ans_ptr, ans_len);
        match std::str::from_utf8(bytes) {
            Ok(s) => s,
            Err(e) => return string_to_ptr(format!("ERROR:invalid utf8 ans: {e}")),
        }
    };

    let request: ValidateRequest = match serde_json::from_str(req_str) {
        Ok(r) => r,
        Err(e) => return string_to_ptr(format!("ERROR:invalid request JSON: {e}")),
    };

    let result = validator::validate(&request, ans_str);
    match serde_json::to_string(&result) {
        Ok(json) => string_to_ptr(json),
        Err(e) => string_to_ptr(format!("ERROR:serialization failed: {e}")),
    }
}

/// 获取已加载数据库的版本 ID
#[no_mangle]
pub extern "C" fn engine_version() -> *mut u8 {
    match DB.get() {
        Some(db) => string_to_ptr(db.version_id.clone()),
        None => string_to_ptr("NOT_INITIALIZED".to_string()),
    }
}

// ── 内部 ABI 辅助 ─────────────────────────────────────────────────────────────

/// 将 Rust String 转为裸指针，转移所有权给 Deno 宿主
/// Deno 宿主负责调用 `free_string` 释放内存
fn string_to_ptr(s: String) -> *mut u8 {
    let mut bytes = s.into_bytes();
    bytes.push(0); // null terminator
    let ptr = bytes.as_mut_ptr();
    std::mem::forget(bytes);
    ptr
}

/// Deno 宿主调用以释放 `quiz_generate` / `quiz_validate` 返回的 Wasm 内存
#[no_mangle]
pub extern "C" fn free_string(ptr: *mut u8) {
    if ptr.is_null() {
        return;
    }
    unsafe {
        // 从裸指针重建 Vec 以正确释放内存
        let len = (0..).take_while(|&i| *ptr.add(i) != 0).count() + 1;
        drop(Vec::from_raw_parts(ptr, len, len));
    }
}

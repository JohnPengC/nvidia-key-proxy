//! 结构化失败日志——把非 2xx 上游结果与代理内部错误镜像到一份专门的
//! JSONL 文件（默认在二进制 CWD 旁的 `failure.log`，可用 `FAILURE_LOG_PATH`
//! 环境变量覆盖）。
//!
//! 每行一个 JSON 对象。设计上配合 `jq` 做 group-by 查询，让人能快速回答
//! "过去一小时里有多少 404 / 403 落到哪些 key 的哪些 model 上"。主 tracing
//! 日志流保持不变；这是一条独立的、只记失败的旁路。
//!
//! 跨版本保持稳定的字段：
//!   ts, req_id, client_req_id, endpoint, method, model, key, status,
//!   category, upstream_url,
//!   retry_attempt, retry_reason, error_kind
//! 仅 FAILURE_LOG_INCLUDE_DETAILS=1 记录 detail、body_excerpt 和 body_summary。
//!
//! FAILURE_LOG_MAX_BYTES 启用轮转，FAILURE_LOG_MAX_ARCHIVES 可选限制归档数。
//! 仅管理本程序生成的 .archive- 加 20 位时间戳文件，保留原有秒级归档。

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::sync::Mutex;

use serde_json::{json, Value};

use crate::key_pool::mask_key;

/// 把序列化好的单行 JSON + 换行，写入目标文件。`file` 已就绪。
fn write_line(file: &mut File, line: &str) -> std::io::Result<()> {
    file.write_all(line.as_bytes())?;
    file.write_all(b"\n")
}

/// 只在初始化和克隆发送端时加锁，磁盘 I/O 由单一后台线程执行。
static WRITER: Mutex<Option<WriterHandle>> = Mutex::new(None);

struct WriterHandle {
    tx: std::sync::mpsc::SyncSender<LogEntry>,
    done: std::sync::mpsc::Receiver<()>,
}

struct LogEntry {
    line: String,
}

/// 单个后台 writer 任务，串行刷盘。
fn spawn_writer_thread() -> WriterHandle {
    let (tx, rx) = std::sync::mpsc::sync_channel::<LogEntry>(1024);
    let (finished, done) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("failure-log-writer".to_string())
        .spawn(move || {
            // 失败日志聚合账号/上游错误体片段，应受进程文件权限保护。
            let mut state = open_rotation_state();
            for entry in rx.iter() {
                let path = log_path();
                let line_len = entry.line.len() as u64;
                state.before_write_rotate(&path, line_len);
                if let Some(st) = &mut state.inner {
                    if write_line(&mut st.file, &entry.line)
                        .and_then(|_| st.file.flush())
                        .is_ok()
                    {
                        st.written += line_len + 1;
                        continue;
                    }
                }
                crate::metrics::DROPPED_LOGS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            let _ = finished.send(());
        })
        .expect("failure-log-writer thread spawn");
    WriterHandle { tx, done }
}

fn enqueue(tx: &std::sync::mpsc::SyncSender<LogEntry>, line: String) {
    if tx.try_send(LogEntry { line }).is_err() {
        crate::metrics::DROPPED_LOGS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// 主服务停止接单后关闭发送端，限制慢磁盘导致的退出等待时间。
pub fn shutdown() {
    let writer = WRITER.lock().unwrap_or_else(|p| p.into_inner()).take();
    if let Some(WriterHandle { tx, done }) = writer {
        drop(tx);
        if done
            .recv_timeout(std::time::Duration::from_secs(2))
            .is_err()
        {
            eprintln!("failure_log: 关停时未能排空日志");
        }
    }
}

/// 持有打开文件 handle + 轮转状态。
struct RotationState {
    inner: Option<RotationFile>,
    max_bytes: u64,
    max_archives: usize,
}
struct RotationFile {
    file: File,
    written: u64,
}

impl RotationState {
    /// 在写入 `line` 前，若它会让当前文件超过 `max_bytes`，则轮转旧文件到
    /// 带时间戳归档名并开新文件。全程尽力而为：roll/reopen 失败就回退到
    /// 继续用旧 handle，绝不丢日志。
    fn before_write_rotate(&mut self, path: &str, line_len: u64) {
        if self.max_bytes == 0 {
            return;
        }
        let Some(st) = self.inner.as_mut() else {
            return;
        };
        if st.written > 0 && st.written.saturating_add(line_len) >= self.max_bytes {
            let _ = st.file.flush();
            let mut stamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let archive = loop {
                let name = format!("{path}.archive-{stamp:020}");
                if std::fs::symlink_metadata(&name).is_err() {
                    break name;
                }
                stamp += 1;
            };
            match std::fs::rename(path, archive) {
                Ok(_) => match OpenOptions::new().create(true).append(true).open(path) {
                    Ok(new) => {
                        set_private_perms(path, &new);
                        st.file = new;
                        st.written = 0;
                        if self.max_archives > 0 {
                            if let Err(e) = prune_archives(path, self.max_archives) {
                                eprintln!("failure_log: 清理归档失败 ({path}): {e}");
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("failure_log: 轮转 reopen 失败（{}）：{}", path, e);
                        // roll 走的旧 inode fd 仍可写；归零 written 避免活锁。
                        st.written = 0;
                    }
                },
                Err(e) => {
                    eprintln!("failure_log: 轮转 rename 失败（{}）：{}", path, e);
                    st.written = 0;
                }
            }
        }
    }
}

fn prune_archives(path: &str, max: usize) -> std::io::Result<()> {
    use std::path::Path;
    let path = Path::new(path);
    let dir = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return Ok(());
    };
    let prefix = format!("{name}.archive-");
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let filename = entry.file_name();
        let Some(suffix) = filename.to_str().and_then(|n| n.strip_prefix(&prefix)) else {
            continue;
        };
        if suffix.len() == 20
            && suffix.bytes().all(|b| b.is_ascii_digit())
            && entry.file_type()?.is_file()
        {
            files.push(entry.path());
        }
    }
    files.sort_unstable();
    let excess = files.len().saturating_sub(max);
    for archive in files.into_iter().take(excess) {
        std::fs::remove_file(archive)?;
    }
    Ok(())
}

fn open_rotation_state() -> RotationState {
    RotationState {
        inner: open_failure_file(),
        max_bytes: max_bytes_setting(),
        max_archives: std::env::var("FAILURE_LOG_MAX_ARCHIVES")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0),
    }
}

/// 在创建时设置 `0600` 权限（Unix），防其它本地用户读含 key/账号 id 的日志。
fn open_failure_file() -> Option<RotationFile> {
    let path = log_path();
    let f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .ok()?;
    set_private_perms(&path, &f);
    let written = f.metadata().map(|m| m.len()).unwrap_or_default();
    Some(RotationFile { file: f, written })
}

/// 尽力把日志文件权限收到 `0600`（owner-only）。跨平台 no-op 在 Windows。
fn set_private_perms(_path: &str, file: &File) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = file.metadata() {
            // 仅当当前权限放得比 0600 宽松时才 tighten，免干扰运维预设
            // 更高隔离的部署。
            let cur = meta.permissions().mode() & 0o777;
            if cur & 0o077 != 0 {
                let _ = file.set_permissions(std::fs::Permissions::from_mode(cur & !0o077));
            }
        }
    }
    let _ = file;
}

/// `FAILURE_LOG_MAX_BYTES` 对当前文件的上限。0 = 关闭（无限 append——旧行为）。
fn max_bytes_setting() -> u64 {
    std::env::var("FAILURE_LOG_MAX_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

fn log_path() -> String {
    std::env::var("FAILURE_LOG_PATH").unwrap_or_else(|_| "failure.log".to_string())
}

/// 生成一个短的、近单调的请求 id：unix 秒数 + per-process 计数。不是全局
/// 唯一，但在一个代理生命周期内足以把同一 client 请求的重试关联起来。
fn gen_req_id(counter: u64) -> String {
    let secs = time::OffsetDateTime::now_utc().unix_timestamp();
    format!("r{:x}_{:x}", secs, counter)
}

/// 内部入口。`category` 是个短字符串 tag，由调用方从下面那组里挑；其余字段
/// 都从调用点派生。
///
/// 故意保留位置参数：每个调用点都已经把所有字段放在作用域里，套个 struct
/// 只是把参数列表挪个地方。
#[allow(clippy::too_many_arguments)]
pub fn write_failure(
    method: &str,
    endpoint: &str,
    upstream_url: &str,
    model: &str,
    raw_key: &str,
    status: Option<u16>,
    category: &str,
    detail: &str,
    body_excerpt: &str,
    body_summary: &str,
    retry_attempt: u32,
    retry_reason: Option<&str>,
    req_counter: u64,
    client_req_id: &str,
    error_kind: Option<&str>,
) {
    // 测试/CI 退出开关：设了 `FAILURE_LOG_DISABLE`（任意值）就跳过写入，
    // 避免集成测试污染用于生产诊断的 on-disk failure.log。生产环境保持不设。
    if std::env::var("FAILURE_LOG_DISABLE").is_ok() {
        return;
    }
    let tx = {
        let mut writer = WRITER.lock().unwrap_or_else(|p| p.into_inner());
        writer.get_or_insert_with(spawn_writer_thread).tx.clone()
    };

    let ts = crate::local_timestamp(false);

    let mut entry = json!({
        "ts": ts,
        "error_time": ts.clone(),
        "req_id": gen_req_id(req_counter),
        "client_req_id": client_req_id,
        "method": method,
        "endpoint": endpoint,
        "upstream_url": upstream_url,
        "model": model,
        "key": mask_key(raw_key),
        "status": status,
        "category": category,
        "retry_attempt": retry_attempt,
    });
    // 上游的错误描述可能回显用户输入或账户标识。调试信息须显式启用。
    if std::env::var("FAILURE_LOG_INCLUDE_DETAILS").as_deref() == Ok("1") {
        for (name, value) in [
            ("detail", detail),
            ("body_excerpt", body_excerpt),
            ("body_summary", body_summary),
        ] {
            if !value.is_empty() {
                entry[name] = Value::String(value.to_owned());
            }
        }
    }
    if let Some(k) = retry_reason {
        entry["retry_reason"] = Value::String(k.to_string());
    }
    if let Some(k) = error_kind {
        entry["error_kind"] = Value::String(k.to_string());
    }

    // 序列化后追加换行。失败时回退 stderr，绝不 panic 阻塞热路径。
    match serde_json::to_string(&entry) {
        Ok(line) => enqueue(&tx, line),
        Err(e) => {
            eprintln!("failure_log: 序列化失败：{}", e);
        }
    }
}

/// 从上游错误 body 里抽 `Function '<uuid>': Not found for account '<acct>'`
/// 模式。命中则返回 (function_id, account_id)，否则都返回空串。为保持 crate
/// 依赖零额外，不用 regex；对 NVIDIA 已知的错误形态，简单子串匹配就够。
pub fn extract_nvidia_function_detail(body: &str) -> (String, String) {
    let mut function_id = String::new();
    let mut account_id = String::new();
    if let Some(start) = body.find("Function '") {
        let rest = &body[start + "Function '".len()..];
        if let Some(end) = rest.find('\'') {
            function_id = rest[..end].to_string();
        }
    }
    if let Some(start) = body.find("account '") {
        let rest = &body[start + "account '".len()..];
        if let Some(end) = rest.find('\'') {
            account_id = rest[..end].to_string();
        }
    }
    (function_id, account_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturated_log_queue_drops_and_counts_without_overwriting() {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let before = crate::metrics::DROPPED_LOGS.load(std::sync::atomic::Ordering::Relaxed);
        enqueue(&tx, "first".into());
        enqueue(&tx, "second".into());
        assert_eq!(rx.try_recv().unwrap().line, "first");
        assert_eq!(
            crate::metrics::DROPPED_LOGS.load(std::sync::atomic::Ordering::Relaxed),
            before + 1
        );
    }
}

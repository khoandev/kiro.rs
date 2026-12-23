//! PostgreSQL 持久化存储
//!
//! 设置 `KIRO_RS_DATABASE_URL`（或回退 `DATABASE_URL`）后，程序的配置、凭据、客户端 Key、
//! 分组、代理池、统计缓存、余额缓存、cache metering 快照、额度告警状态以及用量日志
//! 统一写入 PostgreSQL，不再读写对应的 JSON / JSONL 文件。
//!
//! 访问通过独立线程上的 Tokio current-thread 运行时执行，同步调用方以短请求/响应方式
//! 等待结果。启动时自动建表（`kiro_rs_state`、`kiro_rs_usage`）。

use std::sync::mpsc::{self, Sender, SyncSender};
use std::sync::{Arc, OnceLock};
use std::thread;

use anyhow::{Context, Result, anyhow};
use parking_lot::Mutex;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio_postgres::Client;

use crate::admin::usage_stats::UsageRecord;

pub const CREDENTIALS_KEY: &str = "credentials";
pub const CREDENTIAL_STATS_KEY: &str = "credential_stats";
pub const CLIENT_KEYS_KEY: &str = "client_api_keys";
pub const GROUPS_KEY: &str = "groups";
pub const PROXY_POOL_KEY: &str = "proxy_pool";
pub const BALANCE_CACHE_KEY: &str = "balance_cache";
pub const CACHE_METERING_KEY: &str = "cache_metering";
pub const QUOTA_ALERTS_KEY: &str = "quota_alerts";

static STORAGE: OnceLock<Option<Arc<Storage>>> = OnceLock::new();

pub fn init_from_env() -> Result<bool> {
    let uri = std::env::var("KIRO_RS_DATABASE_URL")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| {
            std::env::var("DATABASE_URL")
                .ok()
                .filter(|v| !v.trim().is_empty())
        });
    let storage = match uri {
        Some(uri) => Some(Arc::new(Storage::connect(uri.trim())?)),
        None => None,
    };
    let enabled = storage.is_some();
    STORAGE
        .set(storage)
        .map_err(|_| anyhow!("PostgreSQL 存储已初始化"))?;
    Ok(enabled)
}

/// 是否启用了 PostgreSQL 存储。
pub fn is_enabled() -> bool {
    STORAGE.get().is_some_and(|storage| storage.is_some())
}

fn current() -> Option<&'static Arc<Storage>> {
    STORAGE.get().and_then(|storage| storage.as_ref())
}

/// 从 PostgreSQL 读取一个 JSON 状态文档。
pub fn load_state<T: DeserializeOwned>(key: &str) -> Result<Option<T>> {
    let Some(storage) = current() else {
        return Ok(None);
    };
    match storage.load_state(key)? {
        Some(value) => serde_json::from_value(value)
            .map(Some)
            .with_context(|| format!("解析 PostgreSQL 状态失败: {key}")),
        None => Ok(None),
    }
}

/// 向 PostgreSQL 写入一个 JSON 状态文档。
pub fn save_state<T: Serialize + ?Sized>(key: &str, value: &T) -> Result<()> {
    let Some(storage) = current() else {
        return Ok(());
    };
    let value = serde_json::to_value(value)
        .with_context(|| format!("序列化 PostgreSQL 状态失败: {key}"))?;
    storage.save_state(key, &value)
}

/// 追加一条用量记录。失败仅记录日志，不阻塞请求。
pub fn append_usage(rec: &UsageRecord) -> bool {
    let Some(storage) = current() else {
        return false;
    };
    storage.append_usage(rec.clone());
    true
}

/// 读取指定毫秒时间戳之后（含）的用量记录。
pub fn load_usage_since_ms(ts_ms: i64) -> Result<Vec<UsageRecord>> {
    let Some(storage) = current() else {
        return Ok(Vec::new());
    };
    storage.load_usage_since_ms(ts_ms)
}

/// 删除指定毫秒时间戳之前的用量记录，返回删除行数。
pub fn cleanup_usage_before_ms(ts_ms: i64) -> Result<u64> {
    let Some(storage) = current() else {
        return Ok(0);
    };
    storage.cleanup_usage_before_ms(ts_ms)
}

/// 轻量健康检查：启用 PostgreSQL 时执行 `SELECT 1`，未启用时直接返回成功。
pub fn ping() -> Result<()> {
    match current() {
        Some(storage) => storage.ping(),
        None => Ok(()),
    }
}

enum Command {
    LoadState {
        key: String,
        reply: SyncSender<Result<Option<Value>>>,
    },
    SaveState {
        key: String,
        value: Value,
        reply: SyncSender<Result<()>>,
    },
    AppendUsage(UsageRecord),
    LoadUsage {
        since_ms: i64,
        reply: SyncSender<Result<Vec<UsageRecord>>>,
    },
    CleanupUsage {
        before_ms: i64,
        reply: SyncSender<Result<u64>>,
    },
    Ping {
        reply: SyncSender<Result<()>>,
    },
}

struct Storage {
    tx: Mutex<Sender<Command>>,
}

impl Storage {
    fn connect(uri: &str) -> Result<Self> {
        let (tx, rx) = mpsc::channel::<Command>();
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<()>>(1);
        let uri = uri.to_string();
        thread::Builder::new()
            .name("kiro-rs-postgres".to_string())
            .spawn(move || worker_main(&uri, rx, ready_tx))
            .context("启动 PostgreSQL 工作线程失败")?;
        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                tx: Mutex::new(tx),
            }),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(anyhow!("PostgreSQL 工作线程提前退出")),
        }
    }

    fn request<T>(&self, build: impl FnOnce(SyncSender<Result<T>>) -> Command) -> Result<T> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.tx
            .lock()
            .send(build(reply_tx))
            .map_err(|_| anyhow!("PostgreSQL 工作线程已退出"))?;
        reply_rx
            .recv()
            .map_err(|_| anyhow!("PostgreSQL 工作线程未返回结果"))?
    }

    fn load_state(&self, key: &str) -> Result<Option<Value>> {
        let key = key.to_string();
        self.request(|reply| Command::LoadState { key, reply })
    }

    fn save_state(&self, key: &str, value: &Value) -> Result<()> {
        let key = key.to_string();
        let value = value.clone();
        self.request(|reply| Command::SaveState { key, value, reply })
    }

    fn append_usage(&self, rec: UsageRecord) {
        if self
            .tx
            .lock()
            .send(Command::AppendUsage(rec))
            .is_err()
        {
            tracing::warn!("PostgreSQL 工作线程已退出，用量记录未写入");
        }
    }

    fn load_usage_since_ms(&self, since_ms: i64) -> Result<Vec<UsageRecord>> {
        self.request(|reply| Command::LoadUsage { since_ms, reply })
    }

    fn cleanup_usage_before_ms(&self, before_ms: i64) -> Result<u64> {
        self.request(|reply| Command::CleanupUsage { before_ms, reply })
    }

    fn ping(&self) -> Result<()> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.tx
            .lock()
            .send(Command::Ping { reply: reply_tx })
            .map_err(|_| anyhow!("PostgreSQL 工作线程已退出"))?;
        match reply_rx.recv_timeout(std::time::Duration::from_secs(2)) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => Err(anyhow!("PostgreSQL 健康检查超时")),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                Err(anyhow!("PostgreSQL 工作线程已退出"))
            }
        }
    }
}

fn worker_main(uri: &str, rx: mpsc::Receiver<Command>, ready: SyncSender<Result<()>>) {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = ready.send(Err(error).context("创建 PostgreSQL 运行时失败"));
            return;
        }
    };
    let client = match runtime.block_on(connect_client(uri)) {
        Ok(client) => client,
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    if ready.send(Ok(())).is_err() {
        return;
    }
    while let Ok(command) = rx.recv() {
        match command {
            Command::LoadState { key, reply } => {
                let result = runtime.block_on(state_load(&client, &key));
                let _ = reply.send(result);
            }
            Command::SaveState { key, value, reply } => {
                let result = runtime.block_on(state_save(&client, &key, &value));
                let _ = reply.send(result);
            }
            Command::AppendUsage(rec) => {
                if let Err(error) = runtime.block_on(usage_insert(&client, &rec)) {
                    tracing::warn!("写入 PostgreSQL 用量失败: {:#}", error);
                }
            }
            Command::LoadUsage { since_ms, reply } => {
                let result = runtime.block_on(usage_load_since(&client, since_ms));
                let _ = reply.send(result);
            }
            Command::CleanupUsage { before_ms, reply } => {
                let result = runtime.block_on(usage_cleanup_before(&client, before_ms));
                let _ = reply.send(result);
            }
            Command::Ping { reply } => {
                let result = runtime.block_on(ping_db(&client));
                let _ = reply.send(result);
            }
        }
    }
}

async fn ping_db(client: &Client) -> Result<()> {
    client
        .simple_query("SELECT 1")
        .await
        .context("PostgreSQL 健康检查失败")?;
    Ok(())
}

async fn connect_client(uri: &str) -> Result<Client> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let tls = tokio_postgres_rustls::MakeRustlsConnect::with_webpki_roots();
    let (client, connection) = tokio_postgres::connect(uri, tls)
        .await
        .with_context(|| format!("连接 PostgreSQL 失败: {}", redact_uri(uri)))?;
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            tracing::error!(%error, "PostgreSQL 连接断开");
        }
    });
    client
        .batch_execute(SCHEMA)
        .await
        .context("初始化 PostgreSQL 表结构失败")?;
    Ok(client)
}

fn redact_uri(uri: &str) -> String {
    match (uri.find("://"), uri.find('@')) {
        (Some(scheme_end), Some(at)) if at > scheme_end + 3 => {
            format!("{}://***@{}", &uri[..scheme_end], &uri[at + 1..])
        }
        _ => uri.to_string(),
    }
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS kiro_rs_state (
    key TEXT PRIMARY KEY,
    value JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS kiro_rs_usage (
    id BIGSERIAL PRIMARY KEY,
    ts TEXT NOT NULL,
    ts_ms BIGINT NOT NULL,
    key_id BIGINT NOT NULL,
    credential_id BIGINT NOT NULL,
    model TEXT NOT NULL,
    input_tokens BIGINT NOT NULL,
    output_tokens BIGINT NOT NULL,
    cache_creation_tokens BIGINT NOT NULL,
    cache_read_tokens BIGINT NOT NULL,
    credits DOUBLE PRECISION NOT NULL,
    duration_ms BIGINT NOT NULL,
    status TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_kiro_rs_usage_ts_ms ON kiro_rs_usage (ts_ms);
";

async fn state_load(client: &Client, key: &str) -> Result<Option<Value>> {
    let row = client
        .query_opt("SELECT value FROM kiro_rs_state WHERE key = $1", &[&key])
        .await
        .context("读取 PostgreSQL 状态失败")?;
    Ok(row.map(|row| row.get::<_, Value>(0)))
}

async fn state_save(client: &Client, key: &str, value: &Value) -> Result<()> {
    client
        .execute(
            "INSERT INTO kiro_rs_state (key, value, updated_at) VALUES ($1, $2, now())
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
            &[&key, value],
        )
        .await
        .context("写入 PostgreSQL 状态失败")?;
    Ok(())
}

fn usage_ts_ms(rec: &UsageRecord) -> i64 {
    chrono::DateTime::parse_from_rfc3339(&rec.ts)
        .map(|ts| ts.timestamp_millis())
        .unwrap_or_else(|_| chrono::Utc::now().timestamp_millis())
}

async fn usage_insert(client: &Client, rec: &UsageRecord) -> Result<()> {
    let ts_ms = usage_ts_ms(rec);
    let key_id = rec.key_id as i64;
    let credential_id = rec.credential_id as i64;
    let input_tokens = rec.input_tokens as i64;
    let output_tokens = rec.output_tokens as i64;
    let cache_creation_tokens = rec.cache_creation_tokens as i64;
    let cache_read_tokens = rec.cache_read_tokens as i64;
    let duration_ms = rec.duration_ms as i64;
    client
        .execute(
            "INSERT INTO kiro_rs_usage
             (ts, ts_ms, key_id, credential_id, model, input_tokens, output_tokens,
              cache_creation_tokens, cache_read_tokens, credits, duration_ms, status)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            &[
                &rec.ts,
                &ts_ms,
                &key_id,
                &credential_id,
                &rec.model,
                &input_tokens,
                &output_tokens,
                &cache_creation_tokens,
                &cache_read_tokens,
                &rec.credits,
                &duration_ms,
                &rec.status,
            ],
        )
        .await
        .context("写入 PostgreSQL 用量失败")?;
    Ok(())
}

async fn usage_load_since(client: &Client, since_ms: i64) -> Result<Vec<UsageRecord>> {
    let rows = client
        .query(
            "SELECT ts, key_id, credential_id, model, input_tokens, output_tokens,
                    cache_creation_tokens, cache_read_tokens, credits, duration_ms, status
             FROM kiro_rs_usage
             WHERE ts_ms >= $1
             ORDER BY ts_ms ASC, id ASC",
            &[&since_ms],
        )
        .await
        .context("读取 PostgreSQL 用量失败")?;
    Ok(rows
        .into_iter()
        .map(|row| UsageRecord {
            ts: row.get::<_, String>(0),
            key_id: row.get::<_, i64>(1).max(0) as u64,
            credential_id: row.get::<_, i64>(2).max(0) as u64,
            model: row.get::<_, String>(3),
            input_tokens: row.get::<_, i64>(4).max(0) as u64,
            output_tokens: row.get::<_, i64>(5).max(0) as u64,
            cache_creation_tokens: row.get::<_, i64>(6).max(0) as u64,
            cache_read_tokens: row.get::<_, i64>(7).max(0) as u64,
            credits: row.get::<_, f64>(8),
            duration_ms: row.get::<_, i64>(9).max(0) as u64,
            status: row.get::<_, String>(10),
        })
        .collect())
}

async fn usage_cleanup_before(client: &Client, before_ms: i64) -> Result<u64> {
    client
        .execute(
            "DELETE FROM kiro_rs_usage WHERE ts_ms < $1",
            &[&before_ms],
        )
        .await
        .context("清理 PostgreSQL 用量失败")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_roundtrip_when_test_database_configured() {
        let Ok(uri) = std::env::var("KIRO_RS_TEST_DATABASE_URL") else {
            return;
        };
        let storage = Storage::connect(uri.trim()).expect("connect PostgreSQL");
        storage.ping().expect("ping PostgreSQL");
        let id = uuid::Uuid::new_v4();
        let key = format!("test_{id}");

        let value = serde_json::json!({
            "config": { "host": "127.0.0.1", "port": 8990 },
            "enabled": true,
        });
        storage.save_state(&key, &value).unwrap();
        assert_eq!(storage.load_state(&key).unwrap(), Some(value));

        let model = format!("model-{id}");
        let now = chrono::Utc::now();
        let rec = UsageRecord {
            ts: now.to_rfc3339(),
            key_id: 7,
            credential_id: 3,
            model: model.clone(),
            input_tokens: 11,
            output_tokens: 5,
            cache_creation_tokens: 2,
            cache_read_tokens: 1,
            credits: 0.25,
            duration_ms: 123,
            status: "success".to_string(),
        };
        storage.append_usage(rec);
        let loaded = storage
            .load_usage_since_ms((now - chrono::Duration::minutes(1)).timestamp_millis())
            .unwrap();
        let found = loaded
            .iter()
            .find(|item| item.model == model)
            .expect("usage record persisted");
        assert_eq!(found.key_id, 7);
        assert_eq!(found.credential_id, 3);
        assert_eq!(found.input_tokens, 11);
        assert_eq!(found.output_tokens, 5);
        assert_eq!(found.cache_creation_tokens, 2);
        assert_eq!(found.cache_read_tokens, 1);
        assert_eq!(found.credits, 0.25);
        assert_eq!(found.duration_ms, 123);
        assert_eq!(found.status, "success");

        let before = (now - chrono::Duration::days(1)).timestamp_millis();
        let _ = storage.cleanup_usage_before_ms(before).unwrap();
    }
}

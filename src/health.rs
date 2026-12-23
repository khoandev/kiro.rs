//! 无需认证的 `GET /health`：检查服务与主存储是否可用。

use std::time::Duration;

use axum::{http::StatusCode, routing::get, Json, Router};
use serde_json::{json, Value};

use crate::storage;

const PROBE_TIMEOUT: Duration = Duration::from_secs(3);

/// 挂载健康检查路由。
pub fn router() -> Router {
    Router::new().route("/health", get(check))
}

async fn check() -> (StatusCode, Json<Value>) {
    let postgres = storage::is_enabled();
    let db = if postgres { "postgres" } else { "file" };
    if !postgres {
        return (StatusCode::OK, Json(json!({ "status": "ok", "db": db })));
    }
    let result = match tokio::time::timeout(
        PROBE_TIMEOUT,
        tokio::task::spawn_blocking(storage::ping),
    )
    .await
    {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => Err(anyhow::anyhow!("健康检查任务失败: {error}")),
        Err(_) => Err(anyhow::anyhow!("健康检查超时")),
    };
    match result {
        Ok(()) => (StatusCode::OK, Json(json!({ "status": "ok", "db": db }))),
        Err(error) => {
            tracing::warn!(%error, db, "健康检查失败");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "status": "error", "db": db })),
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reports_file_storage_when_postgres_disabled() {
        let (status, body) = check().await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.0["status"], "ok");
        assert_eq!(body.0["db"], "file");
    }
}

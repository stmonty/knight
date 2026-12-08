use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use knight::{Error, Queue, Submit};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
type Shared = Arc<Mutex<Queue>>;
struct ApiError(Error);
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match self.0 {
            Error::Invalid(_) => StatusCode::BAD_REQUEST,
            Error::Conflict(_) => StatusCode::CONFLICT,
            Error::Missing => StatusCode::NOT_FOUND,
            Error::Storage(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, Json(json!({"error": self.0.to_string()}))).into_response()
    }
}
fn now() -> knight::Result<i64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| Error::Storage("clock predates Unix epoch".into()))?
        .as_millis()
        .try_into()
        .map_err(|_| Error::Storage("timestamp overflow".into()))
}
async fn run<T: serde::Serialize + Send + 'static>(
    state: Shared,
    f: impl FnOnce(&mut Queue, i64) -> knight::Result<T> + Send + 'static,
) -> Result<Json<T>, ApiError> {
    tokio::task::spawn_blocking(move || {
        let mut queue = state
            .lock()
            .map_err(|_| ApiError(Error::Storage("queue lock poisoned".into())))?;
        f(&mut queue, now().map_err(ApiError)?)
            .map(Json)
            .map_err(ApiError)
    })
    .await
    .map_err(|e| ApiError(Error::Storage(e.to_string())))?
}
async fn submit(
    State(s): State<Shared>,
    Json(r): Json<Submit>,
) -> Result<Json<knight::Task>, ApiError> {
    run(s, move |q, n| q.submit(r, n)).await
}
async fn inspect(
    State(s): State<Shared>,
    Path(id): Path<String>,
) -> Result<Json<knight::Task>, ApiError> {
    run(s, move |q, n| q.get(&id, n)).await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Claim {
    queue: String,
    worker: String,
    lease_ms: i64,
}
async fn claim(
    State(s): State<Shared>,
    Json(r): Json<Claim>,
) -> Result<Json<Option<knight::Task>>, ApiError> {
    run(s, move |q, n| q.claim(&r.queue, &r.worker, r.lease_ms, n)).await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Renew {
    worker: String,
    generation: u32,
    lease_ms: i64,
}
async fn renew(
    State(s): State<Shared>,
    Path(id): Path<String>,
    Json(r): Json<Renew>,
) -> Result<Json<knight::Task>, ApiError> {
    run(s, move |q, n| {
        q.update(&id, n, |t| t.renew(&r.worker, r.generation, r.lease_ms, n))
    })
    .await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Complete {
    worker: String,
    generation: u32,
    result: Value,
}
async fn complete(
    State(s): State<Shared>,
    Path(id): Path<String>,
    Json(r): Json<Complete>,
) -> Result<Json<knight::Task>, ApiError> {
    run(s, move |q, n| {
        q.update(&id, n, |t| t.complete(&r.worker, r.generation, r.result, n))
    })
    .await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fail {
    worker: String,
    generation: u32,
    error: String,
}
async fn fail(
    State(s): State<Shared>,
    Path(id): Path<String>,
    Json(r): Json<Fail>,
) -> Result<Json<knight::Task>, ApiError> {
    run(s, move |q, n| {
        q.update(&id, n, |t| t.fail(&r.worker, r.generation, r.error, n))
    })
    .await
}
async fn cancel(
    State(s): State<Shared>,
    Path(id): Path<String>,
) -> Result<Json<knight::Task>, ApiError> {
    run(s, move |q, n| q.update(&id, n, |t| t.cancel())).await
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    const USAGE: &str = "Usage: knight-queue serve [database=knight.sqlite] [port=7448]\nStarts the local task queue on 127.0.0.1.";
    if args.len() == 2 {
        match args[1].as_str() {
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(());
            }
            "-V" | "--version" => {
                println!("knight-queue {}", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            _ => {}
        }
    }
    if args.get(1).map(String::as_str) != Some("serve") || args.len() > 4 {
        eprintln!("{USAGE}");
        std::process::exit(2);
    }
    let database = args.get(2).map(String::as_str).unwrap_or("knight.sqlite");
    let port: u16 = args.get(3).map(String::as_str).unwrap_or("7448").parse()?;
    let state = Arc::new(Mutex::new(Queue::open(database)?));
    let app = Router::new()
        .route("/health", get(|| async { Json(json!({"status":"ok"})) }))
        .route("/tasks", post(submit))
        .route("/claims", post(claim))
        .route("/tasks/{id}", get(inspect))
        .route("/tasks/{id}/renew", post(renew))
        .route("/tasks/{id}/complete", post(complete))
        .route("/tasks/{id}/fail", post(fail))
        .route("/tasks/{id}/cancel", post(cancel))
        .layer(axum::extract::DefaultBodyLimit::max(1024 * 1024))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).await?;
    eprintln!(
        "Knight listening on http://{} using {database}",
        listener.local_addr()?
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

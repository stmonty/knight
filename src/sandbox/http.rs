use super::{
    model::*,
    runtime::Runtimes,
    service::Shared,
    store::{Result, Store},
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State as App},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;

#[derive(Deserialize)]
struct Wait {
    #[serde(default)]
    wait_ms: u64,
}

#[derive(Deserialize)]
struct HistoryQuery {
    after: Option<String>,
    limit: Option<usize>,
}

#[derive(Clone)]
struct Api {
    store: Shared,
    runtimes: Arc<Runtimes>,
    capacity: usize,
}
struct Failure(String);
impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let status = match self.0.split(':').next() {
            Some("not found") => StatusCode::NOT_FOUND,
            Some("invalid") => StatusCode::BAD_REQUEST,
            Some("capacity") => StatusCode::TOO_MANY_REQUESTS,
            Some("unavailable") => StatusCode::SERVICE_UNAVAILABLE,
            Some("conflict") => StatusCode::CONFLICT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, Json(json!({"error":self.0}))).into_response()
    }
}
impl Api {
    async fn db<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Store) -> Result<T> + Send + 'static,
    ) -> std::result::Result<T, Failure> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            let mut db = store.lock().map_err(|_| "store poisoned".to_string())?;
            f(&mut db)
        })
        .await
        .map_err(|e| Failure(e.to_string()))?
        .map_err(Failure)
    }
    async fn read<T: Send + 'static>(
        &self,
        wait: Wait,
        load: impl Fn(&mut Store) -> Result<T> + Clone + Send + 'static,
        subscribe: fn(&mut Store, &T) -> Option<watch::Receiver<()>>,
    ) -> std::result::Result<Json<T>, Failure> {
        if wait.wait_ms > 3000 {
            return Err(Failure("invalid: wait_ms must be 0..3000".into()));
        }
        let first_read = load.clone();
        let (record, listener) = self
            .db(move |db| {
                let record = first_read(db)?;
                // Inspect and subscribe under the same lock as the committing writer.
                let listener = if wait.wait_ms == 0 {
                    None
                } else {
                    subscribe(db, &record)
                };
                Ok((record, listener))
            })
            .await?;
        if let Some(mut listener) = listener {
            let _ =
                tokio::time::timeout(Duration::from_millis(wait.wait_ms), listener.changed()).await;
            return self.db(load).await.map(Json);
        }
        Ok(Json(record))
    }
}
pub fn router(store: Shared, runtimes: Arc<Runtimes>, capacity: usize) -> Router {
    Router::new()
        .route("/health", get(|| async { Json(json!({"status":"ok"})) }))
        .route(
            "/capabilities",
            get(|App(api): App<Api>| async move {
                let mut value = api.runtimes.capabilities();
                value["capacity"] = json!(api.capacity);
                value["step_history"] = json!(true);
                Json(value)
            }),
        )
        .route(
            "/capacity",
            get(|App(api): App<Api>, Query(wait): Query<Wait>| async move {
                api.read(
                    wait,
                    |db| db.capacity(),
                    |db, status| (status.available == 0).then(|| db.slot_released.subscribe()),
                )
                .await
            }),
        )
        .route(
            "/sandboxes",
            post(|App(api): App<Api>, Json(spec): Json<Create>| async move {
                let rt = api.runtimes.clone();
                let result = api
                    .db(move |db| {
                        if let Some(old) = db.existing(&spec)? {
                            return Ok(old);
                        }
                        let template = rt.resolve(&spec.template)?;
                        db.create(spec, template)
                    })
                    .await?;
                Ok::<_, Failure>((StatusCode::ACCEPTED, Json(result)))
            }),
        )
        .route(
            "/sandboxes/{id}",
            get(
                |App(api): App<Api>, Path(id): Path<String>, Query(wait): Query<Wait>| async move {
                    api.read(
                        wait,
                        move |db| db.inspect(&id),
                        |db, s| {
                            matches!(s.state, State::Pending | State::Closing)
                                .then(|| db.subscribe(&s.id))
                        },
                    )
                    .await
                },
            )
            .delete(|App(api): App<Api>, Path(id): Path<String>| async move {
                api.db(move |db| db.close(&id, None))
                    .await
                    .map(|s| (StatusCode::ACCEPTED, Json(s)))
            }),
        )
        .route(
            "/sandboxes/{id}/exec",
            post(
                |App(api): App<Api>, Path(id): Path<String>, Json(spec): Json<Execute>| async move {
                    api.db(move |db| db.execute(&id, spec))
                        .await
                        .map(|op| (StatusCode::ACCEPTED, Json(op)))
                },
            ),
        )
        .route(
            "/sandboxes/{id}/steps",
            get(|App(api): App<Api>, Path(id): Path<String>, Query(page): Query<HistoryQuery>| async move {
                api.db(move |db| db.history(&id, page.after.as_deref(), page.limit.unwrap_or(32)))
                    .await.map(Json)
            }),
        )
        .route(
            "/operations/{id}",
            get(
                |App(api): App<Api>, Path(id): Path<String>, Query(wait): Query<Wait>| async move {
                    api.read(
                        wait,
                        move |db| db.operation(&id),
                        |db, op| {
                            matches!(op.state, StepState::Pending | StepState::Running)
                                .then(|| db.subscribe(&op.sandbox_id))
                        },
                    )
                    .await
                },
            ),
        )
        .layer(DefaultBodyLimit::max(256 * 1024))
        .with_state(Api {
            store,
            runtimes,
            capacity,
        })
}

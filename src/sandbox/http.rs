use super::{
    Error,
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
struct AttemptQuery {
    attempt_id: String,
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
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = match self {
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::Gone(_) => StatusCode::GONE,
            Self::Invalid(_) => StatusCode::BAD_REQUEST,
            Self::Capacity(_) => StatusCode::TOO_MANY_REQUESTS,
            Self::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            Self::Conflict(_) => StatusCode::CONFLICT,
            Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, Json(json!({"error":self.to_string()}))).into_response()
    }
}
impl Api {
    async fn db<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            let mut db = store
                .lock()
                .map_err(|_| Error::Internal("store poisoned".into()))?;
            f(&mut db)
        })
        .await
        .map_err(|e| Error::Internal(e.to_string()))?
    }
    async fn read<T: Send + 'static>(
        &self,
        wait: Wait,
        load: impl Fn(&mut Store) -> Result<T> + Clone + Send + 'static,
        subscribe: fn(&mut Store, &T) -> Option<watch::Receiver<()>>,
    ) -> Result<Json<T>> {
        if wait.wait_ms > 3000 {
            return Err(Error::Invalid("wait_ms must be 0..3000".into()));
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
                value["file_limit_bytes"] = json!(FILE_LIMIT);
                value["attempt_cancellation"] = json!(true);
                value["step_history"] = json!(true);
                value["grading_verdicts"] = json!(true);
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
        .route("/attempts", get(|App(api): App<Api>, Query(key): Query<AttemptQuery>| async move {
            api.db(move |db| db.by_attempt(&key.attempt_id)).await.map(Json)
        }))
        .route("/attempts/close", post(|App(api): App<Api>, Json(spec): Json<Create>| async move {
            api.db(move |db| db.cancel_attempt(&spec)).await.map(Json)
        }))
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
                Ok::<_, Error>((StatusCode::ACCEPTED, Json(result)))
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
            "/operations/{id}/verdict",
            get(|App(api): App<Api>, Path(id): Path<String>| async move {
                api.db(move |db| db.verdict(&id)).await.map(Json)
            }).post(|App(api): App<Api>, Path(id): Path<String>, Json(grade): Json<Grade>| async move {
                api.db(move |db| db.record_verdict(&id, grade)).await.map(Json)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_is_independent_of_diagnostic_text() {
        let diagnostic = "conflict: upstream detail";
        for (error, expected) in [
            (
                Error::Internal(diagnostic.into()),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                Error::Unavailable(diagnostic.into()),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (Error::Conflict(diagnostic.into()), StatusCode::CONFLICT),
            (Error::Invalid(diagnostic.into()), StatusCode::BAD_REQUEST),
            (Error::Gone(diagnostic.into()), StatusCode::GONE),
            (
                Error::Capacity(diagnostic.into()),
                StatusCode::TOO_MANY_REQUESTS,
            ),
            (Error::NotFound, StatusCode::NOT_FOUND),
        ] {
            assert_eq!(error.into_response().status(), expected);
        }
    }
}

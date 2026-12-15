use axum::{Json, Router, routing::get};
use utoipa::OpenApi;
use utoipa_axum::{router::OpenApiRouter, routes};
use crate::services::payment_service::PaymentService;
use crate::services::recovery::RecoveryWorker;
use crate::bank::client::BankClient;
use crate::storage::repository::Repository;
use std::net::SocketAddr;
use std::time::Duration;

#[derive(Clone)]
pub struct AppState {
    pub service: PaymentService,
}

pub fn router(state: AppState) -> Router {
    // Single source of truth: `routes!` registers each handler from its
    // `#[utoipa::path]` annotation and contributes the same path to the
    // generated OpenAPI document served at /openapi.json.
    // NOTE: one `routes!` call per handler — a single call folds all handlers
    // into one MethodRouter, which panics on the second handler sharing a
    // method (e.g. POST). Chained single-handler calls register each path.
    let (router, api) = OpenApiRouter::with_openapi(crate::api::handlers::ApiDoc::openapi())
        .routes(routes!(crate::api::handlers::authorize))
        .routes(routes!(crate::api::handlers::capture))
        .routes(routes!(crate::api::handlers::void_payment))
        .routes(routes!(crate::api::handlers::refund))
        .routes(routes!(crate::api::handlers::get_payment))
        .routes(routes!(crate::api::handlers::get_by_order))
        .routes(routes!(crate::api::handlers::list_by_customer))
        .split_for_parts();
    router
        .route("/openapi.json", get(move || {
            let api = api.clone();
            async move { Json(api) }
        }))
        .route("/docs", get(crate::api::handlers::swagger_ui))
        .with_state(state)
}

pub async fn run(addr: SocketAddr, state: AppState) {
    let app = router(state);
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

pub fn spawn_recovery(repo: Repository, bank: BankClient, interval: Duration) -> tokio::task::JoinHandle<()> {
    let worker = RecoveryWorker::new(repo, bank, interval);
    tokio::spawn(async move { worker.run().await })
}

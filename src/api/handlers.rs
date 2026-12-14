use axum::{Json, extract::{State, Path}, http::{HeaderMap, StatusCode}};
use serde::{Deserialize, Serialize};
use crate::api::router::AppState;
use crate::domain::errors::GatewayError;
use crate::domain::models::{CardToken, Payment};
use uuid::Uuid;
use tracing::error;
use utoipa::OpenApi;

#[derive(Serialize, utoipa::ToSchema)]
pub struct ErrorResponse {
    pub error: String,
}

fn gateway_err_to_http(context: &str, err: GatewayError) -> (StatusCode, Json<ErrorResponse>) {
    let status = match &err {
        GatewayError::NotFound(_) => StatusCode::NOT_FOUND,
        GatewayError::InvalidTransition { .. } | GatewayError::Validation(_) => StatusCode::BAD_REQUEST,
        GatewayError::IdempotencyConflict | GatewayError::DuplicateActivePayment(_) => StatusCode::CONFLICT,
        GatewayError::Bank(_) => StatusCode::BAD_GATEWAY,
        GatewayError::Storage(_) | GatewayError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    error!("{context}: {err}");
    (status, Json(ErrorResponse { error: err.to_string() }))
}

#[derive(Deserialize, utoipa::ToSchema)]
pub struct AuthorizeRequest {
    pub order_id: String,
    pub customer_id: String,
    pub amount_cents: i64,
    pub card_number: String,
    pub cvv: String,
    pub card_last_four: String,
    pub card_expiry_month: u8,
    pub card_expiry_year: u16,
}

#[derive(Serialize, utoipa::ToSchema)]
pub struct AuthorizeResponse {
    pub payment_id: String,
    pub state: String,
}

#[derive(Serialize, utoipa::ToSchema)]
pub struct PaymentSummary {
    pub payment_id: String,
    pub order_id: String,
    pub customer_id: String,
    pub amount_cents: i64,
    pub currency: String,
    pub state: String,
    pub bank_reference: Option<String>,
    pub last_four: Option<String>,
}

impl From<Payment> for PaymentSummary {
    fn from(p: Payment) -> Self {
        Self {
            payment_id: p.id.to_string(),
            order_id: p.order_id,
            customer_id: p.customer_id,
            amount_cents: p.amount_cents,
            currency: p.currency,
            state: format!("{:?}", p.state),
            bank_reference: p.bank_reference,
            last_four: p.last_four,
        }
    }
}

#[utoipa::path(
    post,
    path = "/payments/authorize",
    params(("Idempotency-Key" = String, Header, description = "Required idempotency key (one per logical authorize attempt; reuse on retries)")),
    request_body = AuthorizeRequest,
    responses(
        (status = 200, description = "Authorization created", body = AuthorizeResponse),
        (status = 400, description = "Validation or invalid transition error", body = ErrorResponse),
        (status = 409, description = "Idempotency conflict or active payment already exists for this order", body = ErrorResponse),
        (status = 502, description = "Bank error", body = ErrorResponse),
        (status = 500, description = "Internal server error", body = ErrorResponse),
    ),
    tag = "payments",
)]
pub async fn authorize(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<AuthorizeRequest>,
) -> Result<Json<AuthorizeResponse>, (StatusCode, Json<ErrorResponse>)> {
    let card_token = CardToken {
        card_number: req.card_number,
        cvv: req.cvv,
        last_four: req.card_last_four,
        expiry_month: req.card_expiry_month,
        expiry_year: req.card_expiry_year,
    };

    let idempotency_key = idempotency_key_from_headers(&headers);

    let payment = state.service.authorize(
        req.order_id,
        req.customer_id,
        req.amount_cents,
        card_token,
        idempotency_key,
    ).await.map_err(|e| gateway_err_to_http("authorize failed", e))?;

    Ok(Json(AuthorizeResponse {
        payment_id: payment.id.to_string(),
        state: format!("{:?}", payment.state),
    }))
}

fn idempotency_key_from_headers(headers: &HeaderMap) -> Option<String> {
    headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Shared boilerplate for capture/void/refund: run a transition
/// (`200` on success) and map any gateway error with the given context.
async fn run_transition(
    fut: impl std::future::Future<Output = Result<Payment, GatewayError>>,
    context: String,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    fut.await
        .map(|_| StatusCode::OK)
        .map_err(|e| gateway_err_to_http(&context, e))
}

/// Shared `404` mapping for single-payment lookups.
fn payment_or_404(payment: Option<Payment>) -> Result<Payment, (StatusCode, Json<ErrorResponse>)> {
    payment.ok_or((StatusCode::NOT_FOUND, Json(ErrorResponse { error: "not found".into() })))
}

#[utoipa::path(
    post,
    path = "/payments/{id}/capture",
    params(
        ("id" = Uuid, Path, description = "Payment ID"),
        ("Idempotency-Key" = Option<String>, Header, description = "Optional idempotency key"),
    ),
    responses(
        (status = 200, description = "Captured"),
        (status = 400, description = "Validation or invalid transition error", body = ErrorResponse),
        (status = 404, description = "Payment not found", body = ErrorResponse),
        (status = 409, description = "Idempotency conflict", body = ErrorResponse),
        (status = 502, description = "Bank error", body = ErrorResponse),
        (status = 500, description = "Internal server error", body = ErrorResponse),
    ),
    tag = "payments",
)]
pub async fn capture(
    State(state): State<AppState>,
    Path(payment_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    let idempotency_key = idempotency_key_from_headers(&headers);
    run_transition(
        state.service.capture(payment_id, idempotency_key),
        format!("capture failed for payment {}", payment_id),
    ).await
}

#[utoipa::path(
    post,
    path = "/payments/{id}/void",
    params(
        ("id" = Uuid, Path, description = "Payment ID"),
        ("Idempotency-Key" = Option<String>, Header, description = "Optional idempotency key"),
    ),
    responses(
        (status = 200, description = "Voided"),
        (status = 400, description = "Validation or invalid transition error", body = ErrorResponse),
        (status = 404, description = "Payment not found", body = ErrorResponse),
        (status = 409, description = "Idempotency conflict", body = ErrorResponse),
        (status = 502, description = "Bank error", body = ErrorResponse),
        (status = 500, description = "Internal server error", body = ErrorResponse),
    ),
    tag = "payments",
)]
pub async fn void_payment(
    State(state): State<AppState>,
    Path(payment_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    let idempotency_key = idempotency_key_from_headers(&headers);
    run_transition(
        state.service.void(payment_id, idempotency_key),
        format!("void failed for payment {}", payment_id),
    ).await
}

#[utoipa::path(
    post,
    path = "/payments/{id}/refund",
    params(
        ("id" = Uuid, Path, description = "Payment ID"),
        ("Idempotency-Key" = Option<String>, Header, description = "Optional idempotency key"),
    ),
    responses(
        (status = 200, description = "Refunded"),
        (status = 400, description = "Validation or invalid transition error", body = ErrorResponse),
        (status = 404, description = "Payment not found", body = ErrorResponse),
        (status = 409, description = "Idempotency conflict", body = ErrorResponse),
        (status = 502, description = "Bank error", body = ErrorResponse),
        (status = 500, description = "Internal server error", body = ErrorResponse),
    ),
    tag = "payments",
)]
pub async fn refund(
    State(state): State<AppState>,
    Path(payment_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    let idempotency_key = idempotency_key_from_headers(&headers);
    run_transition(
        state.service.refund(payment_id, idempotency_key),
        format!("refund failed for payment {}", payment_id),
    ).await
}

#[utoipa::path(
    get,
    path = "/payments/{id}",
    params(("id" = Uuid, Path, description = "Payment ID")),
    responses(
        (status = 200, description = "Payment details", body = PaymentSummary),
        (status = 404, description = "Payment not found", body = ErrorResponse),
        (status = 500, description = "Internal server error", body = ErrorResponse),
    ),
    tag = "payments",
)]
pub async fn get_payment(
    State(state): State<AppState>,
    Path(payment_id): Path<Uuid>,
) -> Result<Json<PaymentSummary>, (StatusCode, Json<ErrorResponse>)> {
    let payment = payment_or_404(
        state.service.get(payment_id).await
            .map_err(|e| gateway_err_to_http(&format!("get_payment failed for {}", payment_id), e))?,
    )?;

    Ok(Json(payment.into()))
}

#[utoipa::path(
    get,
    path = "/orders/{order_id}/payments",
    params(("order_id" = String, Path, description = "Merchant order ID")),
    responses(
        (status = 200, description = "Payment for order", body = PaymentSummary),
        (status = 404, description = "Payment not found", body = ErrorResponse),
        (status = 500, description = "Internal server error", body = ErrorResponse),
    ),
    tag = "payments",
)]
pub async fn get_by_order(
    State(state): State<AppState>,
    Path(order_id): Path<String>,
) -> Result<Json<PaymentSummary>, (StatusCode, Json<ErrorResponse>)> {
    let payment = payment_or_404(
        state.service.get_by_order(&order_id).await
            .map_err(|e| gateway_err_to_http(&format!("get_by_order failed for {}", order_id), e))?,
    )?;

    Ok(Json(payment.into()))
}

#[utoipa::path(
    get,
    path = "/customers/{customer_id}/payments",
    params(("customer_id" = String, Path, description = "Customer ID")),
    responses(
        (status = 200, description = "Payments for customer", body = Vec<PaymentSummary>),
        (status = 500, description = "Internal server error", body = ErrorResponse),
    ),
    tag = "payments",
)]
pub async fn list_by_customer(
    State(state): State<AppState>,
    Path(customer_id): Path<String>,
) -> Result<Json<Vec<PaymentSummary>>, (StatusCode, Json<ErrorResponse>)> {
    let payments = state.service.list_by_customer(&customer_id).await
        .map_err(|e| gateway_err_to_http(&format!("list_by_customer failed for {}", customer_id), e))?;

    Ok(Json(payments.into_iter().map(Into::into).collect()))
}

/// OpenAPI documentation derived from the handler `#[utoipa::path]` annotations
/// and DTO schemas above — single source of truth, no hand-written spec JSON.
#[derive(OpenApi)]
#[openapi(
    paths(
        authorize,
        capture,
        void_payment,
        refund,
        get_payment,
        get_by_order,
        list_by_customer
    ),
    components(schemas(
        AuthorizeRequest,
        AuthorizeResponse,
        PaymentSummary,
        ErrorResponse
    )),
    info(
        title = "Uno Payment Gateway",
        description = "Payment gateway with idempotency, state machine transitions, and crash recovery",
        version = "0.1.0"
    ),
    servers((url = "http://localhost:8080", description = "Local development server")),
    tags((name = "payments", description = "Payment lifecycle operations"))
)]
struct ApiDoc;

/// Serve the OpenAPI JSON specification (generated by utoipa).
pub async fn openapi_spec() -> Json<utoipa::openapi::OpenApi> {
    Json(ApiDoc::openapi())
}

/// Serve the Swagger UI HTML page.
pub async fn swagger_ui() -> impl axum::response::IntoResponse {
    axum::response::Html(r##"<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Uno Payment Gateway - Swagger UI</title>
    <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css">
</head>
<body>
    <div id="swagger-ui"></div>
    <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
    <script>
        window.onload = () => {
            const ui = SwaggerUIBundle({
                url: "/openapi.json",
                dom_id: "#swagger-ui",
                presets: [
                    SwaggerUIBundle.presets.apis,
                ],
            });
        };
    </script>
</body>
</html>"##)
}

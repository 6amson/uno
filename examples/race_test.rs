//! Concurrency showcase test for the Uno gateway.
//!
//! For each run: authorize a fresh payment, then fire capture and void at
//! the same instant. Exactly one should win (200) and the other should lose
//! (409 TransitionInProgress from the CAS inflight claim, or 400
//! InvalidTransition if it arrives after the winner committed) — never both,
//! never a double bank side-effect.
//!
//! Usage:  cargo run --example race_test -- [runs]     (default: 3 runs)
//! Env:    BASE_URL (default http://127.0.0.1:8080)

use std::process::ExitCode;

fn base_url() -> &'static str {
    static BASE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    BASE.get_or_init(|| {
        std::env::var("BASE_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".to_string())
    })
}

async fn request(
    client: &reqwest::Client,
    method: reqwest::Method,
    path: &str,
    body: Option<serde_json::Value>,
    key: Option<&str>,
) -> (u16, serde_json::Value) {
    let mut req = client.request(method, format!("{}{path}", base_url()));
    if let Some(key) = key {
        req = req.header("Idempotency-Key", key);
    }
    if let Some(body) = body {
        req = req.json(&body);
    }
    match req.send().await {
        Ok(resp) => {
            let status = resp.status().as_u16();
            let value = resp.json().await.unwrap_or(serde_json::Value::Null);
            (status, value)
        }
        Err(e) => (0, serde_json::json!({ "error": e.to_string() })),
    }
}

fn fmt_body(v: &serde_json::Value) -> String {
    if v.is_null() { String::new() } else { v.to_string() }
}

async fn one_race(client: reqwest::Client, run_no: usize) -> bool {
    let order = format!("race-{}", &uuid::Uuid::new_v4().simple().to_string()[..10]);
    let body = serde_json::json!({
        "order_id": order,
        "customer_id": "demo-customer",
        "amount_cents": 1000,
        "card_number": "4111111111111111",
        "cvv": "123",
        "card_last_four": "1111",
        "card_expiry_month": 12,
        "card_expiry_year": 2030,
    });
    let (status, auth) = request(
        &client,
        reqwest::Method::POST,
        "/payments/authorize",
        Some(body),
        Some(&format!("auth-{order}")),
    )
    .await;
    assert_eq!(status, 200, "authorize failed: {status} {auth}");
    let pid = auth["payment_id"].as_str().expect("payment_id in authorize response");
    println!("[run {run_no}] authorized payment {pid} (order {order})");

    let cap_client = client.clone();
    let void_client = client.clone();
    let (cap_pid, void_pid) = (pid.to_string(), pid.to_string());
    let (cap_order, void_order) = (order.clone(), order.clone());
    let capture = tokio::spawn(async move {
        request(
            &cap_client,
            reqwest::Method::POST,
            &format!("/payments/{cap_pid}/capture"),
            None,
            Some(&format!("cap-{cap_order}")),
        )
        .await
    });
    let void = tokio::spawn(async move {
        request(
            &void_client,
            reqwest::Method::POST,
            &format!("/payments/{void_pid}/void"),
            None,
            Some(&format!("void-{void_order}")),
        )
        .await
    });
    let (capture, void) = tokio::join!(capture, void);
    let (cap_status, cap_body) = capture.expect("capture task");
    let (void_status, void_body) = void.expect("void task");

    let (_, final_state) = request(&client, reqwest::Method::GET, &format!("/payments/{pid}"), None, None).await;
    let winner = if cap_status == 200 {
        "capture"
    } else if void_status == 200 {
        "void"
    } else {
        "none"
    };
    let expected_final = match winner {
        "capture" => "Captured",
        "void" => "Voided",
        _ => "",
    };
    let mut codes = [cap_status, void_status];
    codes.sort_unstable();
    let ok = (codes == [200, 409] || codes == [200, 400]) && final_state["state"] == expected_final;

    println!("[run {run_no}] capture -> {cap_status} {}", fmt_body(&cap_body));
    println!("[run {run_no}] void    -> {void_status} {}", fmt_body(&void_body));
    println!("[run {run_no}] final state: {} | winner: {winner} | {}\n", final_state["state"], if ok { "PASS" } else { "FAIL" });
    ok
}

#[tokio::main]
async fn main() -> ExitCode {
    let runs: usize = std::env::args().nth(1).and_then(|a| a.parse().ok()).unwrap_or(3);
    println!("Uno race test against {} -- {runs} run(s)\n", base_url());

    let client = reqwest::Client::new();
    let (status, _) = request(&client, reqwest::Method::GET, "/openapi.json", None, None).await;
    if status == 0 || status == 404 {
        println!("ERROR: gateway not reachable or /openapi.json missing (status {status}). Is Uno running at {}?", base_url());
        return ExitCode::FAILURE;
    }

    let mut passed = 0;
    for i in 1..=runs {
        if one_race(client.clone(), i).await {
            passed += 1;
        }
    }
    println!("Result: {passed}/{runs} races had exactly one winner with consistent final state");
    if passed == runs {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

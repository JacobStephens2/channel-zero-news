//! Regression test for framing restriction (clickjacking protection).
//!
//! No site may frame a client response, so every response from the
//! application router carries `Content-Security-Policy: frame-ancestors
//! 'none'` and `X-Frame-Options: DENY`, and each Apache proxy vhost in
//! `deploy/` sets the same headers for the responses it serves.

use std::path::PathBuf;

use channel_zero::app::{build_router, AppState};
use channel_zero::state::PromptSet;

#[path = "common/mod.rs"]
#[allow(dead_code)]
mod common;

use common::http;

fn prompt_sets() -> Vec<PromptSet> {
    vec![PromptSet {
        id: 1,
        name: "Test".into(),
        author: "Eric".into(),
        prompts: vec!["one ".into()],
    }]
}

async fn spawn_server(prompts: Vec<PromptSet>) -> String {
    let state = AppState::in_memory(prompts);
    let app = build_router(state, "static");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("{addr}")
}

fn assert_framing_headers(headers: &reqwest::header::HeaderMap, context: &str) {
    for (name, expected) in [
        ("content-security-policy", "frame-ancestors 'none'"),
        ("x-frame-options", "DENY"),
    ] {
        let values: Vec<_> = headers.get_all(name).iter().collect();
        assert_eq!(
            values.len(),
            1,
            "{context}: expected exactly one {name} header, got {values:?}"
        );
        assert_eq!(values[0].to_str().unwrap(), expected, "{context}: {name}");
    }
}

#[tokio::test]
async fn client_responses_carry_framing_restriction_headers_so_no_site_can_frame_them() {
    let addr = spawn_server(prompt_sets()).await;
    let client = http();

    // Handlers, nested API routes and the static fallback.
    for (context, response) in [
        (
            "GET /",
            client.get(format!("http://{addr}/")).send().await.unwrap(),
        ),
        (
            "GET /room-session.mjs",
            client
                .get(format!("http://{addr}/room-session.mjs"))
                .send()
                .await
                .unwrap(),
        ),
        (
            "GET /health",
            client
                .get(format!("http://{addr}/health"))
                .send()
                .await
                .unwrap(),
        ),
        (
            "GET /api/prompt-sets",
            client
                .get(format!("http://{addr}/api/prompt-sets"))
                .send()
                .await
                .unwrap(),
        ),
        (
            "GET /api/rooms/ZZZZ",
            client
                .get(format!("http://{addr}/api/rooms/ZZZZ"))
                .send()
                .await
                .unwrap(),
        ),
        (
            "POST /api/rooms",
            client
                .post(format!("http://{addr}/api/rooms"))
                .send()
                .await
                .unwrap(),
        ),
    ] {
        assert!(
            response.status().is_success(),
            "{context}: {}",
            response.status()
        );
        assert_framing_headers(response.headers(), context);
    }

    // Responses the router and fallback generate without a handler result.
    let not_found = client
        .get(format!("http://{addr}/no-such-file"))
        .send()
        .await
        .unwrap();
    assert_eq!(not_found.status(), reqwest::StatusCode::NOT_FOUND);
    assert_framing_headers(not_found.headers(), "GET /no-such-file");

    let method_not_allowed = client
        .delete(format!("http://{addr}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(
        method_not_allowed.status(),
        reqwest::StatusCode::METHOD_NOT_ALLOWED
    );
    assert_framing_headers(method_not_allowed.headers(), "DELETE /health");

    let ws_without_upgrade = client
        .get(format!("http://{addr}/ws"))
        .send()
        .await
        .unwrap();
    assert!(
        ws_without_upgrade.status().is_client_error(),
        "GET /ws: {}",
        ws_without_upgrade.status()
    );
    assert_framing_headers(ws_without_upgrade.headers(), "GET /ws");

    let (_socket, upgrade) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
        .await
        .unwrap();
    assert_eq!(upgrade.status().as_u16(), 101, "GET /ws (upgrade)");
    assert_framing_headers(upgrade.headers(), "GET /ws (upgrade)");

    let preflight = client
        .request(reqwest::Method::OPTIONS, format!("http://{addr}/api/rooms"))
        .header("origin", "https://example.com")
        .header("access-control-request-method", "POST")
        .send()
        .await
        .unwrap();
    assert!(
        preflight.status().is_success(),
        "OPTIONS /api/rooms: {}",
        preflight.status()
    );
    assert_framing_headers(preflight.headers(), "OPTIONS /api/rooms");

    // An `AppError` result: with no prompt sets, creating a room fails.
    let empty_addr = spawn_server(Vec::new()).await;
    let internal_error = client
        .post(format!("http://{empty_addr}/api/rooms"))
        .send()
        .await
        .unwrap();
    assert_eq!(
        internal_error.status(),
        reqwest::StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_framing_headers(internal_error.headers(), "POST /api/rooms (error)");
}

/// Split an Apache directive line into tokens, keeping a double-quoted
/// value as one token without its quotes. Directive and header names are
/// compared case-insensitively by the caller; values keep their case.
fn apache_tokens(line: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut in_token = false;
    for ch in line.chars() {
        match ch {
            '"' => {
                in_quotes = !in_quotes;
                in_token = true;
            }
            c if c.is_whitespace() && !in_quotes => {
                if in_token {
                    tokens.push(std::mem::take(&mut current));
                    in_token = false;
                }
            }
            c => {
                current.push(c);
                in_token = true;
            }
        }
    }
    if in_token {
        tokens.push(current);
    }
    tokens
}

#[test]
fn every_proxy_vhost_sets_framing_restriction_headers_so_apache_cannot_serve_a_framable_response() {
    let deploy = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("deploy");
    let mut configs: Vec<PathBuf> = std::fs::read_dir(&deploy)
        .unwrap_or_else(|e| panic!("read {}: {e}", deploy.display()))
        .map(|entry| entry.expect("deploy entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "conf"))
        .collect();
    configs.sort();
    assert!(!configs.is_empty(), "no Apache configs under deploy/");

    let mut proxy_vhosts = Vec::new();
    for config in &configs {
        let text = std::fs::read_to_string(config)
            .unwrap_or_else(|e| panic!("read {}: {e}", config.display()));
        let name = config.file_name().unwrap().to_string_lossy();
        let mut block: Option<Vec<String>> = None;
        for line in text.lines() {
            let trimmed = line.trim().to_ascii_lowercase();
            if trimmed.starts_with("<virtualhost") {
                block = Some(Vec::new());
            }
            if let Some(lines) = &mut block {
                lines.push(line.to_string());
            }
            if trimmed.starts_with("</virtualhost") {
                let lines = block.take().expect("closing an open VirtualHost");
                let proxies = lines.iter().any(|line| {
                    apache_tokens(line)
                        .first()
                        .is_some_and(|first| first.eq_ignore_ascii_case("proxypass"))
                });
                if proxies {
                    proxy_vhosts.push((name.to_string(), lines));
                }
            }
        }
        assert!(block.is_none(), "{name}: unclosed VirtualHost block");
    }

    assert!(
        !proxy_vhosts.is_empty(),
        "no deploy/ VirtualHost uses ProxyPass, so this test would pass vacuously"
    );
    for (name, lines) in &proxy_vhosts {
        for (header, expected) in [
            ("content-security-policy", "frame-ancestors 'none'"),
            ("x-frame-options", "DENY"),
        ] {
            let mut values = Vec::new();
            for line in lines {
                if line.trim_start().starts_with('#') {
                    continue;
                }
                let tokens = apache_tokens(line);
                // Header [always|onsuccess] set <name> <value>
                let mut rest = tokens.iter().map(String::as_str);
                if !rest
                    .next()
                    .is_some_and(|t| t.eq_ignore_ascii_case("header"))
                {
                    continue;
                }
                let mut action = rest.next().unwrap_or_default();
                if action.eq_ignore_ascii_case("always") || action.eq_ignore_ascii_case("onsuccess")
                {
                    action = rest.next().unwrap_or_default();
                }
                if !action.eq_ignore_ascii_case("set") {
                    continue;
                }
                let Some(header_name) = rest.next() else {
                    continue;
                };
                if !header_name.eq_ignore_ascii_case(header) {
                    continue;
                }
                let value: Vec<_> = rest.collect();
                values.push(value.join(" "));
            }
            assert_eq!(
                values,
                [expected.to_string()],
                "{name} must set {header} to {expected:?} exactly once in \
                 the proxy VirtualHost"
            );
        }
    }
}

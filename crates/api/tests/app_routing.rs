//! The shipped app: the API, `/auth` and the web UI behind one guard, and the UI fallback never
//! answering for an API or asset path.

use walle_api::app::NO_UI_BODY;
use walle_api::config::ApiConfig;
use walle_api::server::{ApiServer, bind, serve};
use walle_api::state::ApiState;

const HTML: &str = "text/html,application/xhtml+xml,*/*;q=0.8";

async fn start(yaml: &str) -> (ApiServer, String, Option<String>) {
    let config: ApiConfig = serde_saphyr::from_str(yaml).unwrap();
    config.validate().unwrap();
    let bound = bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let server = serve(bound, ApiState::for_tests_with_config(&config));
    let base = format!("http://{}", server.addr());
    (server, base, None)
}

/// The app with a tokens-only chain and the token that signs in.
async fn start_tokens(extra: &str) -> (ApiServer, String, String) {
    let (token, hash) = walle_api::auth::tokens::generate("ci-bot").unwrap();
    let (server, base, _) = start(&format!(
        "listen: \"127.0.0.1:0\"
auth: {{ methods: [tokens], tokens: [{{ id: ci-bot, hash: \"{hash}\", role: viewer }}] }}
{extra}"
    ))
    .await;
    (server, base, token)
}

async fn content_type(response: &reqwest::Response) -> String {
    response
        .headers()
        .get("content-type")
        .map(|value| value.to_str().unwrap().to_owned())
        .unwrap_or_default()
}

#[tokio::test]
async fn spa_fallback_never_masks_api_or_assets() {
    let (server, base, token) = start_tokens("").await;
    let client = reqwest::Client::new();
    let get = |path: &str| client.get(format!("{base}{path}"));

    // An unknown API path is a problem, `401` before `404`, even for a browser.
    let response = get("/api/v1/nope")
        .header("accept", HTML)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);
    assert_eq!(content_type(&response).await, "application/problem+json");
    let response = get("/api/v1/nope")
        .header("accept", HTML)
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    assert_eq!(content_type(&response).await, "application/problem+json");
    assert_eq!(
        response.json::<serde_json::Value>().await.unwrap()["status"],
        404
    );

    // So is the API root, which the UI must not answer.
    for path in ["/api/v1", "/api/v1/"] {
        let response = get(path).header("accept", HTML).send().await.unwrap();
        assert_eq!(response.status(), 401, "{path}");
        assert_eq!(content_type(&response).await, "application/problem+json");
    }

    // An unknown `/auth` path is a `404`, never the UI.
    let response = get("/auth/nope")
        .header("accept", HTML)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    assert!(!content_type(&response).await.contains("html"));

    // A missing asset is a `404`, never HTML.
    let response = get("/assets/missing.js")
        .header("accept", HTML)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    assert!(!content_type(&response).await.contains("html"));

    // The UI itself needs no credentials.
    let response = get("/").header("accept", HTML).send().await.unwrap();
    assert_eq!(response.status(), 200);
    assert!(content_type(&response).await.starts_with("text/html"));
    assert!(response.headers().contains_key("content-security-policy"));
    let index = response.text().await.unwrap();

    let response = get("/pipelines/a")
        .header("accept", HTML)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert!(content_type(&response).await.starts_with("text/html"));
    assert_eq!(response.text().await.unwrap(), index);

    // Without an HTML accept, a client route is a `404` too.
    let response = get("/pipelines/a")
        .header("accept", "application/json")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    server.stop().await;
}

#[tokio::test]
async fn guard_covers_the_ui() {
    // Auth `none`: only a loopback Host reaches anything, the UI included.
    let (server, base, _) = start("{}").await;
    let client = reqwest::Client::new();
    for path in ["/", "/pipelines/a", "/auth/nope", "/api/v1/me"] {
        let response = client
            .get(format!("{base}{path}"))
            .header("host", "evil.example")
            .header("accept", HTML)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 403, "{path}");
        assert_eq!(content_type(&response).await, "application/problem+json");
    }
    let response = client
        .get(format!("{base}/"))
        .header("accept", HTML)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    // An unsafe method needs a JSON body type, on any path.
    let response = client
        .post(format!("{base}/"))
        .body("a=1")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 415);
    let response = client
        .post(format!("{base}/"))
        .header("content-type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 405);
    server.stop().await;
}

#[tokio::test]
async fn ui_disabled_answers_404_text() {
    let (server, base, token) = start_tokens("ui: { enabled: false }").await;
    let client = reqwest::Client::new();
    for path in ["/", "/pipelines/a", "/assets/x.js"] {
        let response = client
            .get(format!("{base}{path}"))
            .header("accept", HTML)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 404, "{path}");
        assert!(content_type(&response).await.starts_with("text/plain"));
        assert_eq!(response.text().await.unwrap(), NO_UI_BODY, "{path}");
    }
    // The API is unaffected.
    let response = client
        .get(format!("{base}/api/v1/me"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    server.stop().await;
}

//! The shipped router runs the request guard (D4) before routing and authentication.

use walle_api::state::ApiState;

async fn start() -> (walle_api::server::ApiServer, String) {
    let bound = walle_api::server::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let server = walle_api::server::serve(bound, ApiState::for_tests());
    let base = format!("http://{}", server.addr());
    (server, base)
}

fn assert_problem(response: &reqwest::Response, status: u16, what: &str) {
    assert_eq!(response.status(), status, "{what}");
    assert_eq!(
        response.headers()["content-type"],
        "application/problem+json",
        "{what}"
    );
}

#[tokio::test]
async fn rebound_host_and_form_post_are_refused() {
    let (server, base) = start().await;
    let client = reqwest::Client::new();

    let response = client
        .get(format!("{base}/api/v1/me"))
        .header("host", "evil.example:8464")
        .send()
        .await
        .unwrap();
    assert_problem(&response, 403, "rebound Host");

    // `/api/v1/me` has no POST: a 415 rather than a 405 shows the guard runs before routing.
    let response = client
        .post(format!("{base}/api/v1/me"))
        .body("a=1")
        .send()
        .await
        .unwrap();
    assert_problem(&response, 415, "POST without a content type");

    let response = client
        .post(format!("{base}/api/v1/me"))
        .header("content-type", "application/json")
        .header("origin", "https://evil.example")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_problem(&response, 403, "foreign Origin");

    server.stop().await;
}

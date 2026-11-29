//! OIDC sign-in against a real Dex (D24, needs Docker): the API on a random port with the
//! system DB's session and audit stores, Dex's login form driven with reqwest, then group roles,
//! the D13 denial, RP-initiated logout and the `walle.audit` rows.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{CONTENT_TYPE, COOKIE, LOCATION, SET_COOKIE};
use reqwest::{Method, StatusCode};
use walle_api::config::ApiConfig;
use walle_api::state::{ApiState, InstanceInfo, Stores};
use walle_core::audit::{AuditFilter, AuditResult, AuditStore};
use walle_testkit::dex::{self, ALICE, BOB, DexUser};

const KEY_B64: &str =
    "KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKg==";

/// A browser without redirects: cookies per host, set and sent by hand.
struct Browser {
    client: reqwest::Client,
    cookies: HashMap<String, HashMap<String, String>>,
}

struct Page {
    url: url::Url,
    status: StatusCode,
    location: Option<url::Url>,
    text: String,
}

impl Browser {
    fn new() -> Self {
        Self {
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(20))
                .build()
                .unwrap(),
            cookies: HashMap::new(),
        }
    }

    fn host(url: &url::Url) -> String {
        format!(
            "{}:{}",
            url.host_str().unwrap(),
            url.port_or_known_default().unwrap()
        )
    }

    fn cookie(&self, url: &url::Url, name: &str) -> Option<String> {
        self.cookies.get(&Self::host(url))?.get(name).cloned()
    }

    async fn send(
        &mut self,
        method: Method,
        url: &url::Url,
        headers: &[(&str, &str)],
        body: Option<(&str, String)>,
    ) -> Page {
        let mut request = self.client.request(method, url.clone());
        if let Some(jar) = self.cookies.get(&Self::host(url))
            && !jar.is_empty()
        {
            let header: Vec<String> = jar.iter().map(|(k, v)| format!("{k}={v}")).collect();
            request = request.header(COOKIE, header.join("; "));
        }
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        if let Some((content_type, body)) = body {
            request = request.header(CONTENT_TYPE, content_type).body(body);
        }
        let response = request.send().await.unwrap();
        let jar = self.cookies.entry(Self::host(url)).or_default();
        for value in response.headers().get_all(SET_COOKIE) {
            let full = value.to_str().unwrap();
            let pair = full.split(';').next().unwrap();
            let (name, value) = pair.split_once('=').unwrap();
            if value.is_empty() || full.to_ascii_lowercase().contains("max-age=0") {
                jar.remove(name);
            } else {
                jar.insert(name.to_owned(), value.to_owned());
            }
        }
        let status = response.status();
        let location = response
            .headers()
            .get(LOCATION)
            .map(|l| url.join(l.to_str().unwrap()).unwrap());
        Page {
            url: url.clone(),
            status,
            location,
            text: response.text().await.unwrap(),
        }
    }

    /// GETs `url` and follows redirects, stopping before `stop_at`'s host is reached.
    async fn follow(&mut self, url: url::Url, stop_at: &url::Url) -> Page {
        let mut url = url;
        for _ in 0..10 {
            let page = self.send(Method::GET, &url, &[], None).await;
            match &page.location {
                Some(next) if page.status.is_redirection() => {
                    if Self::host(next) == Self::host(stop_at) {
                        return Page {
                            location: Some(next.clone()),
                            ..page
                        };
                    }
                    url = next.clone();
                }
                _ => return page,
            }
        }
        panic!("too many redirects from {url}");
    }
}

/// The login form's `action` in Dex's page.
fn form_action(page: &Page) -> url::Url {
    let at = page.text.find("<form").expect("a login form");
    let form = &page.text[at..];
    let start = form.find("action=\"").expect("a form action") + "action=\"".len();
    let action = &form[start..start + form[start..].find('"').unwrap()];
    page.url.join(&action.replace("&amp;", "&")).unwrap()
}

/// Signs `user` in through Dex; returns the callback's answer and the browser.
async fn sign_in(api: &url::Url, user: &DexUser) -> (Browser, Page) {
    let mut browser = Browser::new();
    let login = api.join("/auth/login?return_to=/pipelines/a").unwrap();
    let start = browser.send(Method::GET, &login, &[], None).await;
    assert_eq!(start.status, 302, "{}", start.text);
    let idp = start.location.clone().unwrap();
    let form = browser.follow(idp, api).await;
    assert_eq!(form.status, 200, "{}: {}", form.url, form.text);
    assert!(
        form.url.path().ends_with("/auth/local/login"),
        "{}",
        form.url
    );
    let action = form_action(&form);
    let body = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("login", user.email)
        .append_pair("password", user.password)
        .finish();
    let posted = browser
        .send(
            Method::POST,
            &action,
            &[],
            Some(("application/x-www-form-urlencoded", body)),
        )
        .await;
    assert!(
        posted.status.is_redirection(),
        "{}: {}",
        posted.status,
        posted.text
    );
    let mut back = posted.location.clone().unwrap();
    if Browser::host(&back) != Browser::host(api) {
        back = browser
            .follow(back, api)
            .await
            .location
            .expect("back to walle");
    }
    assert_eq!(back.path(), "/auth/callback", "{back}");
    let callback = browser.send(Method::GET, &back, &[], None).await;
    (browser, callback)
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn dex_sign_in_maps_groups_and_logs_out() {
    let pg = walle_testkit::pg::PgContainer::start().await;
    pg.create_db("walle").await;
    let db = pg.url("walle");
    walle_log_sql::migrations::apply(&db, Duration::from_secs(30))
        .await
        .unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&db)
        .await
        .unwrap();
    let audit: Arc<dyn AuditStore> = Arc::new(
        walle_log_sql::PgAudit::from_pool(pool.clone())
            .await
            .unwrap(),
    );

    let bound = walle_api::server::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let api = url::Url::parse(&format!("http://{}", bound.addr())).unwrap();
    let redirect = api.join("/auth/callback").unwrap();
    let idp = dex::start(redirect.as_str(), &[ALICE, BOB]).await;

    let yaml = format!(
        "listen: \"{}\"
auth:
  methods: [oidc]
  oidc: {{ issuer: \"{}\", client_id: {}, client_secret: {}, redirect_url: \"{redirect}\", scopes: [groups] }}
  group_roles: {{ walle-operators: operator }}
session: {{ key: \"{KEY_B64}\" }}
",
        bound.addr(),
        idp.issuer,
        dex::CLIENT_ID,
        dex::CLIENT_SECRET,
    );
    let config: ApiConfig = serde_saphyr::from_str(&yaml).unwrap();
    config.validate().unwrap();
    let state = ApiState::new(
        &config,
        common::catalog(),
        InstanceInfo::new("test", vec!["api".into()]),
        opentelemetry::metrics::MeterProvider::meter(
            &opentelemetry::metrics::noop::NoopMeterProvider::new(),
            "walle",
        ),
        Stores {
            audit: audit.clone(),
            sessions: Some(Arc::new(walle_log_sql::PgSessions::new(pool.clone()))),
            ..Stores::memory()
        },
    )
    .unwrap();
    let provider = Arc::clone(&state.oidc.as_ref().unwrap().provider);
    let server = walle_api::server::serve(bound, state);
    for _ in 0..500 {
        if provider.current().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(provider.current().is_some(), "dex was never discovered");

    // alice: walle-operators maps to operator.
    let (mut alice, callback) = sign_in(&api, &ALICE).await;
    assert_eq!(callback.status, 200, "{}", callback.text);
    assert!(
        callback
            .text
            .contains(r#"<meta http-equiv="refresh" content="0;url=/pipelines/a">"#),
        "{}",
        callback.text
    );
    assert!(alice.cookie(&api, "walle_session").is_some());
    assert!(alice.cookie(&api, "walle_oidc").is_none());
    let me = alice
        .send(Method::GET, &api.join("/api/v1/me").unwrap(), &[], None)
        .await;
    assert_eq!(me.status, 200, "{}", me.text);
    let me: serde_json::Value = serde_json::from_str(&me.text).unwrap();
    assert_eq!(me["kind"], "oidc");
    assert_eq!(me["role"], "operator");
    assert_eq!(me["subject"], ALICE.email);
    assert!(
        me["groups"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("walle-operators")),
        "{me}"
    );
    let csrf = me["session"]["csrf_token"].as_str().unwrap().to_owned();

    // bob: no group, no role, no session (D13).
    let (bob, callback) = sign_in(&api, &BOB).await;
    assert_eq!(callback.status, 403, "{}", callback.text);
    assert!(
        callback
            .text
            .contains(r#"content="0;url=/sign-in?error=no_role""#),
        "{}",
        callback.text
    );
    assert!(bob.cookie(&api, "walle_session").is_none());

    // RP-initiated logout through Dex.
    let logout = alice
        .send(
            Method::POST,
            &api.join("/auth/logout").unwrap(),
            &[("x-walle-csrf", &csrf)],
            Some(("application/json", "{}".into())),
        )
        .await;
    assert_eq!(logout.status, 200, "{}", logout.text);
    let logout: serde_json::Value = serde_json::from_str(&logout.text).unwrap();
    let redirect = url::Url::parse(logout["redirect"].as_str().unwrap()).unwrap();
    assert!(
        redirect.as_str().starts_with(&format!("{}/", idp.issuer)),
        "{redirect}"
    );
    assert!(redirect.path().ends_with("/logout"), "{redirect}");
    let query: HashMap<String, String> = redirect.query_pairs().into_owned().collect();
    assert!(
        query
            .get("id_token_hint")
            .is_some_and(|t| t.split('.').count() == 3),
        "{query:?}"
    );
    assert_eq!(query["client_id"], dex::CLIENT_ID);
    assert_eq!(
        query["post_logout_redirect_uri"],
        api.join("/signed-out").unwrap().as_str()
    );
    let me = alice
        .send(Method::GET, &api.join("/api/v1/me").unwrap(), &[], None)
        .await;
    assert_eq!(me.status, 401);

    let mut rows = audit
        .list(AuditFilter {
            after: None,
            limit: 10,
            actor: None,
            action: None,
        })
        .await
        .unwrap();
    rows.reverse();
    let summary: Vec<(String, String, AuditResult)> = rows
        .iter()
        .map(|r| (r.action.clone(), r.actor.clone(), r.result))
        .collect();
    assert_eq!(
        summary,
        [
            ("sign_in".into(), ALICE.email.into(), AuditResult::Ok),
            ("sign_in".into(), BOB.email.into(), AuditResult::Denied),
            ("sign_out".into(), ALICE.email.into(), AuditResult::Ok),
        ],
        "{rows:?}"
    );
    assert_eq!(rows[0].params["iss"], idp.issuer);
    assert_eq!(rows[0].params["role"], "operator");
    assert_eq!(rows[1].params["role"], serde_json::Value::Null);
    server.stop().await;
}

//! The feedback and score routes (RFC 0017): feedback on runs, the scores of a run or a
//! trace, the tenant's scores, who may see and delete what, and tenant isolation.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use krusta_core::connector::{RunStore, ScoreStore};
use krusta_core::feedback::{ScoreRecord, ScoreSource, ScoreTarget};
use krusta_core::id::{AgentId, ProjectId, RunId, ScorerName, TenantId, UserId};
use krusta_core::memory::{MemoryScoreStore, MemoryStore};
use krusta_core::principal::{Caller, Principal, ProjectRole};
use krusta_core::run::Run;
use krusta_core::runner::RequestContext;
use krusta_core::scope::Scope;
use krusta_core::score::{Score, ScoreDirection, ScoreValue, ScorerKind};
use krusta_core::time::Timestamp;
use krusta_core::trace::{SpanId, TraceId};
use krusta_core::{Error, Result};
use krusta_server::{Authenticator, Server, TenancyMode};
use serde_json::{Value, json};
use tower::ServiceExt;

/// Reads the caller from its token, `<tenant>:<role>:<user>` (`owner` or `member`;
/// `project-owner` is an owner of one project only).
struct RoleAuth;

#[async_trait::async_trait]
impl Authenticator for RoleAuth {
    async fn authenticate(&self, headers: &HeaderMap) -> Result<RequestContext> {
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or_else(|| Error::unauthorized("no token"))?;
        let mut parts = token.split(':');
        let (Some(tenant), Some(role), Some(user)) = (parts.next(), parts.next(), parts.next())
        else {
            return Err(Error::unauthorized("unknown token"));
        };
        let mut scope = Scope::tenant(tenant.try_into()?);
        let roles = match role {
            "owner" => vec![ProjectRole::Owner],
            "member" => vec![ProjectRole::Member],
            "project-owner" => {
                scope.project_id = Some(ProjectId::try_from("support")?);
                vec![ProjectRole::Owner]
            }
            _ => return Err(Error::unauthorized("unknown role")),
        };
        let principal = if user == "robot" {
            // A kind of principal this version does not know.
            serde_json::from_value(json!({"type": "robot"})).unwrap()
        } else {
            Principal::User {
                user_id: UserId::try_from(user)?,
            }
        };
        Ok(RequestContext::new(
            Caller::new(Some(principal), scope).with_roles(roles),
        ))
    }
}

const ANA: Option<&str> = Some("acme:member:ana");
const BOB: Option<&str> = Some("acme:member:bob");
const OWNER: Option<&str> = Some("acme:owner:olga");
const PROJECT_OWNER: Option<&str> = Some("acme:project-owner:olga");
const OTHER_TENANT: Option<&str> = Some("globex:owner:ana");

struct Fixture {
    router: Router,
    store: Arc<MemoryStore>,
    scores: Arc<MemoryScoreStore>,
}

fn fixture() -> Fixture {
    let store = Arc::new(MemoryStore::default());
    let scores = Arc::new(MemoryScoreStore::default());
    let router = Server::builder()
        .auth(Arc::new(RoleAuth))
        .tenancy(TenancyMode::Multi)
        .store(store.clone())
        .scores(scores.clone())
        .build()
        .unwrap()
        .router();
    Fixture {
        router,
        store,
        scores,
    }
}

fn acme() -> TenantId {
    TenantId::try_from("acme").unwrap()
}

fn trace_id() -> TraceId {
    TraceId::from_u128(0xabc)
}

fn root_span() -> SpanId {
    SpanId::from_u64(7)
}

/// Stores a run of `user` in acme, traced when `traced`, and returns its id.
async fn run_of(store: &MemoryStore, user: &str, traced: bool) -> RunId {
    let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
    run.tenant_id = acme();
    run.owner = Some(Principal::User {
        user_id: UserId::try_from(user).unwrap(),
    });
    if traced {
        run.trace_id = Some(trace_id());
        run.root_span_id = Some(root_span());
    }
    store.put_run(&run).await.unwrap();
    run.id
}

/// An online score of `run`, written straight to the store (machine records are not
/// created through these routes).
async fn online_score(fixture: &Fixture, run: &RunId) -> ScoreRecord {
    let score = Score::new(
        ScorerName::try_from("helpfulness").unwrap(),
        ScoreValue::try_from(0.4).unwrap(),
        ScoreDirection::HigherIsBetter,
        ScorerKind::Judge,
    );
    let target = ScoreTarget::Trace {
        trace_id: trace_id(),
        span_id: Some(root_span()),
        run_id: Some(run.clone()),
    };
    let record = ScoreRecord::new(
        acme(),
        target,
        ScoreSource::Online,
        score,
        None,
        Timestamp(5),
    )
    .unwrap();
    fixture
        .scores
        .put_scores(&acme(), std::slice::from_ref(&record))
        .await
        .unwrap();
    record
}

fn request(token: Option<&str>, method: Method, uri: &str, body: Option<Value>) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    match body {
        Some(body) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    }
}

/// Sends a request and returns the status and the JSON body (`Null` when empty).
async fn call(
    router: &Router,
    token: Option<&str>,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let response = router
        .clone()
        .oneshot(request(token, method, uri, body))
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

fn thumbs(run: &RunId, up: bool) -> Value {
    json!({"run_id": run, "name": "thumbs", "value": {"type": "boolean", "value": up}})
}

/// The ids of a page of scores.
fn ids(page: &Value) -> Vec<String> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|record| record["id"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn feedback_on_a_traced_run_lands_on_its_root_span_and_replaces_earlier_feedback() {
    let fixture = fixture();
    let run = run_of(&fixture.store, "ana", true).await;

    let (status, body) = call(
        &fixture.router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(thumbs(&run, true)),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let record = &body["scores"][0];
    assert_eq!(
        record["target"],
        json!({"type": "trace", "trace_id": trace_id(), "span_id": root_span(), "run_id": run})
    );
    assert_eq!(record["source"], json!({"type": "feedback"}));
    assert_eq!(record["author"], "user:ana");
    assert_eq!(record["score"]["value"], 1.0);
    assert_eq!(record["score"]["kind"], "human");
    let id = record["id"].as_str().unwrap().to_owned();
    let created_at = record["created_at"].clone();

    // Changing the thumb replaces the record: same id, new value, first `created_at`.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let (status, body) = call(
        &fixture.router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(json!([thumbs(&run, false)])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["scores"][0]["id"], id);
    assert_eq!(body["scores"][0]["score"]["value"], 0.0);
    assert_eq!(body["scores"][0]["created_at"], created_at);

    let (status, page) = call(
        &fixture.router,
        ANA,
        Method::GET,
        &format!("/v1/runs/{run}/scores"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(ids(&page), std::slice::from_ref(&id));

    // Sending it by trace id too names the same run: the same record.
    let mut by_both = thumbs(&run, true);
    by_both["trace_id"] = json!(trace_id());
    let (status, body) = call(
        &fixture.router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(by_both),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["scores"][0]["id"], id);
}

#[tokio::test]
async fn feedback_on_an_untraced_run_targets_the_run() {
    let fixture = fixture();
    let run = run_of(&fixture.store, "ana", false).await;
    let feedback = json!({
        "run_id": run,
        "name": "stars",
        "value": {"type": "scale", "value": 4.0, "min": 1.0, "max": 5.0},
        "comment": "Close, but too long.",
    });
    let (status, body) = call(
        &fixture.router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(feedback),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let record = &body["scores"][0];
    assert_eq!(record["target"], json!({"type": "run", "run_id": run}));
    assert_eq!(record["score"]["value"], 0.75);
    assert_eq!(record["comment"], "Close, but too long.");
}

#[tokio::test]
async fn feedback_is_checked_before_anything_is_written() {
    let fixture = fixture();
    let run = run_of(&fixture.store, "ana", true).await;
    let bobs = run_of(&fixture.store, "bob", true).await;

    // Another caller's run answers like an unknown one, and the batch writes nothing.
    let (status, body) = call(
        &fixture.router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(json!([thumbs(&run, true), thumbs(&bobs, true)])),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["code"], "not_found");
    let (_, page) = call(&fixture.router, OWNER, Method::GET, "/v1/scores", None).await;
    assert_eq!(ids(&page), Vec::<String>::new());

    // A run of another trace.
    let mut wrong = thumbs(&run, true);
    wrong["trace_id"] = json!(TraceId::from_u128(0xdef));
    let (status, body) = call(
        &fixture.router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(wrong),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // Neither a run nor a trace, an empty batch, a batch over 100, a value out of range.
    let bad = [
        json!({"name": "thumbs", "value": {"type": "boolean", "value": true}}),
        json!([]),
        Value::Array(vec![thumbs(&run, true); 101]),
        json!({"run_id": run, "name": "stars", "value": {"type": "scale", "value": 6.0, "min": 1.0, "max": 5.0}}),
    ];
    for body in bad {
        let (status, answer) = call(
            &fixture.router,
            ANA,
            Method::POST,
            "/v1/feedback",
            Some(body),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
        assert_eq!(answer["error"]["code"], "invalid_input");
    }

    // By trace id alone, without a trace store.
    let by_trace = json!({"trace_id": trace_id(), "name": "thumbs", "value": {"type": "boolean", "value": true}});
    let (_, body) = call(
        &fixture.router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(by_trace),
    )
    .await;
    assert_eq!(body["error"]["code"], "unsupported");
}

#[tokio::test]
async fn readers_see_their_own_feedback_and_owners_see_every_score() {
    let fixture = fixture();
    let run = run_of(&fixture.store, "ana", true).await;
    let (_, body) = call(
        &fixture.router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(thumbs(&run, true)),
    )
    .await;
    let feedback = body["scores"][0]["id"].as_str().unwrap().to_owned();
    let online = online_score(&fixture, &run).await.id.to_string();

    // The tenant owner sees every record of the run and of its trace.
    for uri in [
        format!("/v1/runs/{run}/scores"),
        format!("/v1/traces/{}/scores", trace_id()),
    ] {
        let (status, page) = call(&fixture.router, OWNER, Method::GET, &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        let mut all = ids(&page);
        all.sort();
        let mut expected = vec![feedback.clone(), online.clone()];
        expected.sort();
        assert_eq!(all, expected, "{uri}");
    }
    // Ana reads her run: only her feedback, not the judge's score.
    let (status, page) = call(
        &fixture.router,
        ANA,
        Method::GET,
        &format!("/v1/runs/{run}/scores"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(ids(&page), std::slice::from_ref(&feedback));

    // Bob may not read Ana's run.
    let (status, _) = call(
        &fixture.router,
        BOB,
        Method::GET,
        &format!("/v1/runs/{run}/scores"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn authors_and_owners_read_and_delete_scores() {
    let fixture = fixture();
    let run = run_of(&fixture.store, "ana", true).await;
    let (_, body) = call(
        &fixture.router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(thumbs(&run, true)),
    )
    .await;
    let feedback = body["scores"][0]["id"].as_str().unwrap().to_owned();
    let online = online_score(&fixture, &run).await.id.to_string();
    let uri = |id: &str| format!("/v1/scores/{id}");

    // Ana reads her feedback; not the judge's score, and Bob reads neither.
    let (status, _) = call(&fixture.router, ANA, Method::GET, &uri(&feedback), None).await;
    assert_eq!(status, StatusCode::OK);
    for (token, id) in [(ANA, &online), (BOB, &feedback)] {
        let (status, _) = call(&fixture.router, token, Method::GET, &uri(id), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    // Deleting what one may not touch answers `204` and deletes nothing.
    for (token, id) in [(ANA, &online), (BOB, &feedback)] {
        let (status, _) = call(&fixture.router, token, Method::DELETE, &uri(id), None).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }
    let (status, _) = call(&fixture.router, OWNER, Method::GET, &uri(&online), None).await;
    assert_eq!(status, StatusCode::OK);

    // The author deletes her feedback, the owner the judge's score.
    for (token, id) in [(ANA, &feedback), (OWNER, &online)] {
        let (status, _) = call(&fixture.router, token, Method::DELETE, &uri(id), None).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let (status, _) = call(&fixture.router, OWNER, Method::GET, &uri(id), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn authors_and_owners_change_scores() {
    let fixture = fixture();
    let run = run_of(&fixture.store, "ana", true).await;
    let (_, body) = call(
        &fixture.router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(thumbs(&run, true)),
    )
    .await;
    let feedback = body["scores"][0]["id"].as_str().unwrap().to_owned();
    let online = online_score(&fixture, &run).await.id.to_string();
    let uri = |id: &str| format!("/v1/scores/{id}");
    let down = json!({"value": {"type": "boolean", "value": false}, "comment": "Wrong."});

    // The author changes her feedback's value and comment.
    let (status, changed) = call(
        &fixture.router,
        ANA,
        Method::PUT,
        &uri(&feedback),
        Some(down.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{changed}");
    assert_eq!(changed["score"]["value"], 0.0);
    assert_eq!(changed["comment"], "Wrong.");
    assert_eq!(changed["id"], feedback.as_str());
    let (_, stored) = call(&fixture.router, ANA, Method::GET, &uri(&feedback), None).await;
    assert_eq!(stored, changed);

    // Bob may not touch it, nor Ana the judge's score: like an unknown id.
    for (token, id) in [(BOB, &feedback), (ANA, &online)] {
        let (status, _) = call(
            &fixture.router,
            token,
            Method::PUT,
            &uri(id),
            Some(json!({"comment": "mine"})),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
    // The owner notes the judge's score, but cannot change its value.
    let (status, noted) = call(
        &fixture.router,
        OWNER,
        Method::PUT,
        &uri(&online),
        Some(json!({"comment": "Checked."})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(noted["comment"], "Checked.");
    assert_eq!(noted["score"]["value"], 0.4);
    let (status, body) = call(
        &fixture.router,
        OWNER,
        Method::PUT,
        &uri(&online),
        Some(down),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_input");
    let (status, _) = call(
        &fixture.router,
        OWNER,
        Method::PUT,
        &uri("no-such-score"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn without_a_score_store_the_routes_are_unsupported() {
    let router = Server::builder()
        .auth(Arc::new(RoleAuth))
        .tenancy(TenancyMode::Multi)
        .build()
        .unwrap()
        .router();
    let (_, body) = call(&router, OWNER, Method::GET, "/v1/scores", None).await;
    assert_eq!(body["error"]["code"], "unsupported");
    let aggregation = json!({"filter": {"from": 0, "to": 1000}, "measures": [{"type": "count"}]});
    let (status, body) = call(
        &router,
        OWNER,
        Method::POST,
        "/v1/scores/stats",
        Some(aggregation),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert_eq!(body["error"]["code"], "unsupported");
    let run = RunId::generate();
    let (_, body) = call(
        &router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(thumbs(&run, true)),
    )
    .await;
    assert_eq!(body["error"]["code"], "unsupported");
}

#[tokio::test]
async fn feedback_by_trace_needs_a_trace_the_caller_may_read() {
    use krusta_core::connector::TraceStore;
    use krusta_core::memory::MemoryTraceStore;
    use krusta_core::trace::{SpanKind, SpanRecord, SpanStatus, UnixNanos, attr};

    let store = Arc::new(MemoryStore::default());
    let traces = Arc::new(MemoryTraceStore::new(100).unwrap());
    let router = Server::builder()
        .auth(Arc::new(RoleAuth))
        .tenancy(TenancyMode::Multi)
        .store(store.clone())
        .trace_store(traces.clone())
        .scores(Arc::new(MemoryScoreStore::default()))
        .build()
        .unwrap()
        .router();
    let run = run_of(&store, "ana", true).await;
    let mut attributes = serde_json::Map::new();
    attributes.insert(attr::KRUSTA_RUN_ID.into(), run.as_str().into());
    let span = SpanRecord {
        trace_id: trace_id(),
        span_id: SpanId::from_u64(9),
        parent_span_id: None,
        name: "invoke_agent support".into(),
        kind: SpanKind::Agent,
        start_time_unix_nano: UnixNanos(1),
        end_time_unix_nano: UnixNanos(2),
        status: SpanStatus::Ok,
        attributes,
    };
    traces.write_spans(&acme(), &[span]).await.unwrap();

    let feedback = json!({
        "trace_id": trace_id(),
        "span_id": SpanId::from_u64(9),
        "name": "correct",
        "value": {"type": "text", "text": "The refund window is 30 days."},
    });
    let (status, body) = call(
        &router,
        BOB,
        Method::POST,
        "/v1/feedback",
        Some(feedback.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = call(&router, ANA, Method::POST, "/v1/feedback", Some(feedback)).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let record = &body["scores"][0];
    assert_eq!(
        record["target"],
        json!({"type": "trace", "trace_id": trace_id(), "span_id": SpanId::from_u64(9)})
    );
    assert_eq!(record["comment"], "The refund window is 30 days.");

    let uri = format!("/v1/traces/{}/scores", trace_id());
    let (status, page) = call(&router, ANA, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(ids(&page).len(), 1);

    // Feedback by trace on the run's root span has the id of the feedback sent by run id,
    // and replacing it keeps the run, so it stays in the run's scores.
    let (_, body) = call(
        &router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(thumbs(&run, true)),
    )
    .await;
    let by_run = body["scores"][0]["id"].clone();
    let by_trace = json!({
        "trace_id": trace_id(),
        "span_id": root_span(),
        "name": "thumbs",
        "value": {"type": "boolean", "value": false},
    });
    let (status, body) = call(&router, ANA, Method::POST, "/v1/feedback", Some(by_trace)).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["scores"][0]["id"], by_run);
    assert_eq!(body["scores"][0]["target"]["run_id"], json!(run));
    let (status, _) = call(&router, BOB, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_tenant_scores_are_for_tenant_owners() {
    let fixture = fixture();
    let run = run_of(&fixture.store, "ana", true).await;
    let (_, body) = call(
        &fixture.router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(thumbs(&run, true)),
    )
    .await;
    let feedback = body["scores"][0]["id"].as_str().unwrap().to_owned();
    online_score(&fixture, &run).await;

    // The tenant's scores are for tenant owners, filtered as asked.
    for token in [ANA, PROJECT_OWNER] {
        let (status, body) = call(&fixture.router, token, Method::GET, "/v1/scores", None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["error"]["code"], "policy_denied");
    }
    let (status, page) = call(
        &fixture.router,
        OWNER,
        Method::GET,
        "/v1/scores?source=feedback&author=user:ana&limit=10",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(ids(&page), std::slice::from_ref(&feedback));
    let (status, _) = call(
        &fixture.router,
        OWNER,
        Method::GET,
        "/v1/scores?from=10&to=5",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Another tenant sees nothing.
    let (_, page) = call(
        &fixture.router,
        OTHER_TENANT,
        Method::GET,
        "/v1/scores",
        None,
    )
    .await;
    assert_eq!(ids(&page), Vec::<String>::new());
    let (status, _) = call(
        &fixture.router,
        OTHER_TENANT,
        Method::GET,
        &format!("/v1/scores/{feedback}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn feedback_names_runs_the_caller_may_read() {
    let fixture = fixture();
    let run = run_of(&fixture.store, "ana", true).await;
    let send = async |token, body| {
        call(
            &fixture.router,
            token,
            Method::POST,
            "/v1/feedback",
            Some(body),
        )
        .await
    };

    // Another tenant, a tenant owner who did not start the run, and a project owner
    // cannot send feedback on Ana's run: it reads as unknown.
    for token in [OTHER_TENANT, OWNER, PROJECT_OWNER, BOB] {
        let (status, body) = send(token, thumbs(&run, true)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    }
    // Ownership is checked before the trace matches: Bob learns nothing from a wrong trace.
    let mut wrong = thumbs(&run, true);
    wrong["trace_id"] = json!(TraceId::from_u128(0xdef));
    let (status, _) = send(BOB, wrong).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // The same feedback twice in one batch writes nothing.
    let (status, body) = send(ANA, json!([thumbs(&run, true), thumbs(&run, false)])).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (_, page) = call(&fixture.router, OWNER, Method::GET, "/v1/scores", None).await;
    assert_eq!(ids(&page), Vec::<String>::new());

    // A malformed request names the field.
    let (status, body) = send(
        ANA,
        json!({"run_id": run, "value": {"type": "boolean", "value": true}}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body["error"]["message"].as_str().unwrap().contains("name"),
        "{body}"
    );
}

#[tokio::test]
async fn project_owners_and_members_are_not_tenant_owners() {
    let fixture = fixture();
    let run = run_of(&fixture.store, "ana", true).await;
    let (_, body) = call(
        &fixture.router,
        ANA,
        Method::POST,
        "/v1/feedback",
        Some(thumbs(&run, true)),
    )
    .await;
    let feedback = body["scores"][0]["id"].as_str().unwrap().to_owned();

    let reads = [
        format!("/v1/runs/{run}/scores"),
        format!("/v1/scores/{feedback}"),
    ];
    for uri in &reads {
        let (status, _) = call(&fixture.router, PROJECT_OWNER, Method::GET, uri, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
    }
    let (status, _) = call(
        &fixture.router,
        PROJECT_OWNER,
        Method::DELETE,
        &format!("/v1/scores/{feedback}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = call(&fixture.router, ANA, Method::GET, &reads[1], None).await;
    assert_eq!(status, StatusCode::OK, "the project owner deleted nothing");

    // The tenant's scores refuse a member before reading the query.
    let (status, body) = call(
        &fixture.router,
        ANA,
        Method::GET,
        "/v1/scores?source=bogus",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

#[tokio::test]
async fn an_unknown_principal_cannot_send_feedback() {
    let fixture = fixture();
    let run = run_of(&fixture.store, "ana", true).await;
    let (status, body) = call(
        &fixture.router,
        Some("acme:member:robot"),
        Method::POST,
        "/v1/feedback",
        Some(thumbs(&run, true)),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["error"]["code"], "policy_denied");
}

#[tokio::test]
async fn score_stats_are_for_tenant_owners() {
    let fixture = fixture();
    let run = run_of(&fixture.store, "ana", true).await;
    let bobs = run_of(&fixture.store, "bob", false).await;
    for (token, run, up) in [(ANA, &run, true), (BOB, &bobs, false)] {
        let (status, body) = call(
            &fixture.router,
            token,
            Method::POST,
            "/v1/feedback",
            Some(thumbs(run, up)),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
    }
    online_score(&fixture, &run).await;
    let now = Timestamp::now().0;
    let query = json!({
        "filter": {"from": now - 3_600_000, "to": now + 60_000},
        "group_by": [{"type": "source"}],
        "measures": [{"type": "count"}, {"type": "value", "agg": {"type": "avg"}}],
    });

    // The tenant's scores of the last hour, grouped by source: the two feedback records,
    // not the online score written at 5 ms after the epoch.
    let (status, body) = call(
        &fixture.router,
        OWNER,
        Method::POST,
        "/v1/scores/stats",
        Some(query.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({
            "rows": [
                {"group": ["feedback"], "values": [2.0, 0.5]},
            ],
            "truncated": false,
        })
    );

    // Members and project owners are refused before the body is read.
    for token in [ANA, PROJECT_OWNER] {
        let (status, body) = call(
            &fixture.router,
            token,
            Method::POST,
            "/v1/scores/stats",
            Some(json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["error"]["code"], "policy_denied");
    }

    // A query without a bounded range, or with an unknown field, is refused.
    for bad in [
        json!({"filter": {"from": 0}, "measures": [{"type": "count"}]}),
        json!({"filter": {"from": 0, "to": 1, "scorer_nme": "x"}, "measures": [{"type": "count"}]}),
        json!({"filter": {"from": 0, "to": 1}, "measures": [{"type": "median"}]}),
    ] {
        let (status, body) = call(
            &fixture.router,
            OWNER,
            Method::POST,
            "/v1/scores/stats",
            Some(bad),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"]["code"], "invalid_input");
    }

    // Another tenant sees nothing.
    let (status, body) = call(
        &fixture.router,
        OTHER_TENANT,
        Method::POST,
        "/v1/scores/stats",
        Some(query),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["rows"], json!([]));
}

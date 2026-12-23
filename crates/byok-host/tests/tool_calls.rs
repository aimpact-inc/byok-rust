//! What a device sends when an agent calls a tool of the product. `device.rs` has the real device.
#![allow(clippy::unwrap_used)]

mod support;

use async_trait::async_trait;
use byok_host::extensions::Caller;
use byok_host::http::{Accounts, Failure, ToolCalls};
use byok_host::runs::Runs;
use byok_wire::proof::{AgentRef, DeviceSigningKey, Envelope, TaskAssertionClaims, Valid};
use http::{Method, Request, StatusCode};
use serde_json::{Value, json};
use std::sync::Arc;
use support::{
    AUDIENCE, Device, Host, PRODUCT, START, TOOLSET, message, offer_payload, run_id, submit_offer,
    tenant, text, tool_calls,
};

const ISSUER: &str = "https://host.example";

/// [`START`] and a minute later.
const ISSUED: &str = "2027-01-15T08:00:00.000Z";
const EXPIRES: &str = "2027-01-15T08:01:00.000Z";

fn claims(device: &Device, jti: u8) -> TaskAssertionClaims {
    TaskAssertionClaims {
        version: 1,
        issuer: ISSUER.into(),
        product_id: PRODUCT.into(),
        device_id: device.id.clone(),
        audience: AUDIENCE.into(),
        jti: format!("{jti:022}"),
        issued_at: ISSUED.into(),
        expires_at: EXPIRES.into(),
        task_id: "run.1".into(),
        agent_ref: AgentRef {
            agent_id: "agent".into(),
            profile_revision: "1".into(),
        },
        toolset_id: TOOLSET.into(),
    }
}

fn call(device: &Device, claims: TaskAssertionClaims) -> Value {
    let key = DeviceSigningKey::from_seed(device.key.as_bytes());
    let assertion = Envelope::sign(Valid::new(claims).unwrap(), &key).unwrap();
    json!({
        "assertion": serde_json::from_str::<Value>(&assertion.encode().unwrap()).unwrap(),
        "requestId": "00000000-0000-4000-8000-000000000001",
        "toolset": TOOLSET,
        "tool": "repeat",
        "input": { "a": 1 },
    })
}

async fn send(host: &Host, call: &Value) -> (StatusCode, String) {
    send_to(&tool_calls(&host.app, ISSUER), call).await
}

async fn send_to(tools: &ToolCalls, call: &Value) -> (StatusCode, String) {
    let request = Request::post("/").body(call.to_string()).unwrap();
    text(tools.handle(request).await)
}

/// The user cancels while the call looks for its account.
struct Cancelling(Runs);

#[async_trait]
impl Accounts for Cancelling {
    async fn connection(&self, _: Caller<'_>, _: &str) -> Result<Option<String>, Failure> {
        let (owner, run) = (tenant("a"), run_id("run"));
        self.0.cancel(&owner, &run, "enough".into(), START).await?;
        Ok(None)
    }
}

/// A device that works on `run.1`.
async fn at_work() -> (Host, Device) {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let mut offer = offer_payload("agent");
    offer["requiredToolsets"] = json!([TOOLSET]);
    let submitted = submit_offer(&host.app, "a", "run", &device.id, &offer);
    submitted.await.unwrap();
    let claim = message(1, "task.claim", "run.1", json!({ "deviceId": device.id }));
    assert_eq!(host.outcome_of(&device, claim).await, "accepted -");
    (host, device)
}

#[tokio::test]
async fn an_agent_at_work_calls_the_tools_of_its_offer() {
    let (host, device) = at_work().await;
    let first = call(&device, claims(&device, 1));
    let answer = json!({ "result": "a agent run run.1: {\"a\":1}" }).to_string();
    assert_eq!(send(&host, &first).await, (StatusCode::OK, answer));
    // Somebody saw it on the way.
    assert_eq!(send(&host, &first).await.0, StatusCode::FORBIDDEN);

    let mut failing = call(&device, claims(&device, 2));
    failing["input"] = json!({});
    let failed = json!({ "error": "the tool failed" }).to_string();
    assert_eq!(send(&host, &failing).await, (StatusCode::OK, failed));
    let failures = std::mem::take(&mut *host.clock.failures.lock().unwrap());
    assert!(failures[0].contains("db://"), "{failures:?}");

    // A mistake of the product, which a second try does not mend. The assertion is still good.
    let empty = ToolCalls {
        registry: Arc::default(),
        ..tool_calls(&host.app, ISSUER)
    };
    let third = call(&device, claims(&device, 3));
    assert_eq!(send_to(&empty, &third).await.0, StatusCode::NOT_FOUND);
    let failures = std::mem::take(&mut *host.clock.failures.lock().unwrap());
    assert!(failures[0].contains(TOOLSET), "{failures:?}");
    assert_eq!(send(&host, &third).await.0, StatusCode::OK);

    // From the cancellation on, before the device has stopped, and after the end.
    let cancelling = ToolCalls {
        accounts: Arc::new(Cancelling(host.app.runs.clone())),
        ..tool_calls(&host.app, ISSUER)
    };
    let fourth = call(&device, claims(&device, 4));
    assert_eq!(send_to(&cancelling, &fourth).await.0, StatusCode::FORBIDDEN);
    let late = call(&device, claims(&device, 5));
    assert_eq!(send(&host, &late).await.0, StatusCode::FORBIDDEN);
    let end = message(2, "task.cancelled", "run.1", json!({}));
    assert_eq!(host.outcome_of(&device, end).await, "accepted -");
    assert_eq!(send(&host, &late).await.0, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn everybody_else_is_refused_and_no_tool_runs() {
    let (host, device) = at_work().await;
    let other = host.pair("a", 2).await;
    let mut offer = offer_payload("agent");
    let plain = submit_offer(&host.app, "a", "plain", &other.id, &offer);
    plain.await.unwrap();
    let claim = message(1, "task.claim", "plain.1", json!({ "deviceId": other.id }));
    assert_eq!(host.outcome_of(&other, claim).await, "accepted -");
    offer["requiredToolsets"] = json!([TOOLSET]);
    offer["agentRef"]["agentId"] = json!("idle");
    let unclaimed = submit_offer(&host.app, "a", "unclaimed", &device.id, &offer);
    unclaimed.await.unwrap();

    let changed = |change: fn(&mut TaskAssertionClaims)| {
        let mut claims = claims(&device, 1);
        change(&mut claims);
        call(&device, claims)
    };
    let mut of_another_key = claims(&device, 1);
    of_another_key.device_id = other.id.clone();
    let mut without_tools = claims(&other, 1);
    without_tools.task_id = "plain.1".into();
    let mut names_another = changed(|_| {});
    names_another["toolset"] = json!("other");
    for (what, call) in [
        (
            "issuer",
            changed(|claims| claims.issuer = "https://other.example".into()),
        ),
        (
            "product",
            changed(|claims| claims.product_id = "other".into()),
        ),
        (
            "audience",
            changed(|claims| claims.audience = "other".into()),
        ),
        (
            "device",
            changed(|claims| claims.device_id = "dev_unknown".into()),
        ),
        ("key", call(&device, of_another_key)),
        (
            "the task of another device",
            call(&other, claims(&other, 1)),
        ),
        ("task", changed(|claims| claims.task_id = "none.1".into())),
        ("a task that nobody has claimed", {
            changed(|claims| {
                claims.task_id = "unclaimed.1".into();
                claims.agent_ref.agent_id = "idle".into();
            })
        }),
        ("a task without tools", call(&other, without_tools)),
        (
            "agent",
            changed(|claims| claims.agent_ref.agent_id = "other".into()),
        ),
        (
            "revision",
            changed(|claims| claims.agent_ref.profile_revision = "2".into()),
        ),
        (
            "toolset",
            changed(|claims| claims.toolset_id = "other".into()),
        ),
        ("another toolset than the assertion", names_another),
        (
            "too early",
            changed(|claims| claims.issued_at = "2027-01-15T08:00:00.001Z".into()),
        ),
    ] {
        let (status, body) = send(&host, &call).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{what}: {body}");
    }

    let mut wrong = changed(|_| {});
    wrong["input"] = json!([]);
    assert_eq!(send(&host, &wrong).await.0, StatusCode::BAD_REQUEST);
    let get = Request::builder().method(Method::GET);
    let answer = tool_calls(&host.app, ISSUER)
        .handle(get.body(String::new()).unwrap())
        .await;
    assert_eq!(answer.status(), StatusCode::METHOD_NOT_ALLOWED);

    // None of these has used up the assertion.
    assert_eq!(send(&host, &changed(|_| {})).await.0, StatusCode::OK);
    host.advance(60_000);
    assert_eq!(host.app.environment.now(), START + 60_000);
    let late = changed(|claims| claims.jti = format!("{:022}", 2));
    assert_eq!(send(&host, &late).await.0, StatusCode::FORBIDDEN);
}

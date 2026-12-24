//! Every verdict and output here comes from the TypeScript decoder.
//! `tests/golden/README.md` says how `generate-payloads.ts` recorded them.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

use byok_wire::v9::agent::OpaqueJson;
use byok_wire::v9::common::{
    AgentId, AgentProfileRevision, AgentRef, ClaimedExecutor, HarnessId, SessionRef,
};
use byok_wire::v9::event::ToolValue;
use byok_wire::v9::http::{self, Body};
use byok_wire::v9::json::{Json, Object};
use byok_wire::v9::lifecycle::{Decline, Started, SteerRefusalReason};
use byok_wire::v9::lifecycle::{DeclineCode, DeclineDetails, PlainDecline};
use byok_wire::v9::offer::SessionSelection;
use byok_wire::v9::offer::{ExecutionTarget, Instruction, Offer, OfferTerms, PlainOffer};
use byok_wire::v9::split::Output as Outgoing;
use byok_wire::v9::terminal::{
    AgentEvidence, Cancelled, PlainCancelled, ResultDocument, TaskFailure,
};
use byok_wire::v9::{
    Checked, DecodeError, Envelope, FailureReason, Header, MessageType, Payload, PayloadError,
    ResultSchema, Rule,
};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::{BTreeMap, HashSet};

const ENVELOPES: &str = include_str!("golden/v9.envelopes.ndjson");
const OUTPUTS: &str = include_str!("golden/v9.outputs.ndjson");
const HTTP: &str = include_str!("golden/v9.http.ndjson");
const HTTP_OUTPUTS: &str = include_str!("golden/v9.http-outputs.ndjson");
const CASES: &str = include_str!("golden/v9.cases.ndjson");

/// The messages that must not carry a `task_id`.
const WITHOUT_TASK_ID: [&str; 5] = [
    "agent.home.projection",
    "agent.input.preparation",
    "provider.provisioning.available",
    "agent.memory.intent.available",
    "e2ee.key_package.available",
];

// The outputs of the TypeScript codec for the golden lines

#[derive(Deserialize)]
struct Output<'a> {
    line: usize,
    #[serde(borrow)]
    output: &'a RawValue,
}

#[test]
fn a_typed_golden_payload_has_the_bytes_of_the_typescript_codec() {
    let golden: Vec<&str> = ENVELOPES.lines().collect();
    let mut checked = HashSet::new();
    let mut unchanged = 0;
    for row in OUTPUTS.lines() {
        let Output { line, output } = serde_json::from_str(row).unwrap();
        let envelope = Envelope::decode(golden[line - 1]).unwrap();
        let payload = envelope.typed();
        let payload = payload.unwrap_or_else(|error| panic!("line {line}: {error}"));
        let encoded = payload.encode();

        let expected = if output.get() == r#""unchanged""# {
            unchanged += 1;
            envelope.payload()
        } else {
            output.get()
        };
        assert_eq!(encoded, expected, "line {line}");
        assert!(
            same_but_key_order(&encoded, envelope.payload()),
            "line {line}"
        );
        assert_eq!(payload.message_type(), envelope.message_type());
        checked.insert(line);
    }
    let mut retired = 0;
    for (index, line) in golden.iter().enumerate() {
        let number = index + 1;
        if checked.contains(&number) {
            continue;
        }
        let envelope = Envelope::decode(line).unwrap();
        let error = envelope.typed().unwrap_err();
        assert_eq!(error.path(), "sealed.v", "line {number}: {error}");
        assert_eq!(error.rule(), &Rule::Integer(2, 2), "line {number}: {error}");
        retired += 1;
    }
    assert_eq!(
        (checked.len(), retired, golden.len(), unchanged),
        (562, 210, 772, 233)
    );
}

#[derive(Deserialize)]
struct HttpLine {
    surface: String,
    body: String,
}

#[test]
fn a_golden_http_body_has_the_bytes_of_the_typescript_codec() {
    let golden: Vec<&str> = HTTP.lines().collect();
    let mut surfaces = HashSet::new();
    let mut unchanged = 0;
    for row in HTTP_OUTPUTS.lines() {
        let Output { line, output } = serde_json::from_str(row).unwrap();
        let HttpLine { surface, body } = serde_json::from_str(golden[line - 1]).unwrap();
        let encoded =
            body_of(&surface, &body).unwrap_or_else(|error| panic!("line {line}: {error}"));
        let expected = if output.get() == r#""unchanged""# {
            unchanged += 1;
            &body
        } else {
            output.get()
        };
        assert_eq!(encoded, expected, "line {line}");
        assert!(same_but_key_order(&encoded, &body), "line {line}");
        surfaces.insert(surface);
    }
    assert_eq!(
        (HTTP_OUTPUTS.lines().count(), golden.len(), unchanged),
        (119, 119, 103)
    );
    assert_eq!(surfaces.len(), GOLDEN_SURFACES);
}

#[test]
fn a_batch_keeps_the_received_bytes_of_an_envelope() {
    let envelope = r#"{ "v":9, "id":"00000000-0000-4000-8000-000000000001", "extra":1.0 }"#;
    let body = format!(r#"{{"messages":[{envelope}]}}"#);
    let request = http::MessagesSendRequest::decode(&body).unwrap();
    assert_eq!(request.messages()[0].text(), envelope);
    assert_eq!(request.encode(), body);
}

#[test]
fn a_body_does_not_print_its_secrets() {
    let pair = http::PairRequest::decode(
        r#"{"pairingCode":"sesame","deviceName":"d","devicePublicKey":"k","expectedDeviceDigest":null}"#,
    )
    .unwrap();
    let paired = http::PairResponse::decode(
        r#"{"deviceId":"d","accessToken":"sesame","expiresIn":1,"tenantId":"t"}"#,
    )
    .unwrap();
    let request =
        http::TokenRequest::decode(r#"{"deviceId":"d","nonce":"n","signature":"sesame"}"#).unwrap();
    let token = http::TokenResponse::decode(r#"{"accessToken":"sesame","expiresIn":1}"#).unwrap();
    let upload =
        http::CreateBlobResponse::decode(r#"{"blobId":"b","uploadUrl":"/b?sig=sesame"}"#).unwrap();
    let download =
        http::BlobDownloadUrlResponse::decode(r#"{"downloadUrl":"/b?sig=sesame"}"#).unwrap();
    for (printed, encoded) in [
        (format!("{upload:?}"), upload.encode()),
        (format!("{download:?}"), download.encode()),
        (format!("{pair:?}"), pair.encode()),
        (format!("{paired:?}"), paired.encode()),
        (format!("{request:?}"), request.encode()),
        (format!("{token:?}"), token.encode()),
    ] {
        assert!(!printed.contains("sesame"), "{printed}");
        assert!(encoded.contains("sesame"), "{encoded}");
    }
}

/// The golden lines have no such body. The schema is `DeviceNotRegisteredResponseSchema`.
#[test]
fn a_revoked_device_has_a_typed_401() {
    let decode = http::DeviceNotRegisteredResponse::decode;
    let body = decode(r#"{"code":"device_not_registered","error":"gone","more":1}"#).unwrap();
    assert_eq!(
        body.encode(),
        r#"{"error":"gone","code":"device_not_registered"}"#
    );
    for refused in [
        r#"{"error":"gone","code":"pairing_code_invalid"}"#,
        r#"{"error":"gone"}"#,
        r#"{"code":"device_not_registered"}"#,
    ] {
        assert!(decode(refused).is_err(), "{refused}");
    }
}

/// The golden lines have no such body. The schemas are `AgentHomeProjectionCompletionRequestSchema`
/// and `AgentHomeProjectionReadbackSchema`.
#[test]
fn a_device_answers_a_home_projection() {
    let id = "00000000-0000-4000-8000-000000000001";
    let hash = format!("sha256:{}", "1".repeat(64));
    let same = format!(
        r#""requestId":"{id}","agentRef":{{"agentId":"a","profileRevision":"2"}},"projectionHash":"{hash}""#
    );
    let sent = format!(r#"{{{same},"outcome":"applied"}}"#);
    let completion = http::HomeProjectionCompletion::decode(&sent).unwrap();
    assert_eq!(completion.encode(), sent);
    let path = format!("/byok/agent-home-projections/{id}/completion");
    assert_eq!(completion.path(), path);
    let more = sent.replace(r#","outcome""#, r#","more":1,"outcome""#);
    assert!(http::HomeProjectionCompletion::decode(&more).is_err());

    let at = r#","completedAt":"2026-01-01T00:00:00.000Z""#;
    for (status, at) in [("pending", ""), ("conflict", at)] {
        let stored = format!(r#"{{"tenantId":"t","deviceId":"d",{same},"status":"{status}"{at}}}"#);
        let readback = http::HomeProjectionReadback::decode(&stored).unwrap();
        assert_eq!(readback.encode(), stored);
    }
}

/// The golden lines have no body of a blob. The counterexamples have every surface.
const GOLDEN_SURFACES: usize = 15;
const SURFACES: usize = GOLDEN_SURFACES + 3;

#[test]
fn an_input_preparation_completion_builds_its_path() {
    let id = "00000000-0000-4000-8000-000000000001";
    let body = format!(
        r#"{{"outcome":"rejected","requestId":"{id}","agentRef":{{"agentId":"a","profileRevision":"1"}},"profileId":"p","policyRevision":"r","reason":"scope_denied"}}"#
    );
    let completion = http::InputPreparationCompletionRequest::decode(&body).unwrap();
    assert_eq!(
        completion.path(),
        format!("/byok/input-preparations/{id}/completion")
    );
}

fn body_of(surface: &str, body: &str) -> Result<String, PayloadError> {
    fn through<T: Body>(body: &str) -> Result<String, PayloadError> {
        T::decode(body).map(|body| body.encode())
    }
    match surface {
        "PairRequest" => through::<http::PairRequest>(body),
        "PairResponse" => through::<http::PairResponse>(body),
        "PairSupersededResponse" => through::<http::PairSupersededResponse>(body),
        "PairingCodeInvalidResponse" => through::<http::PairingCodeInvalidResponse>(body),
        "ChallengeRequest" => through::<http::ChallengeRequest>(body),
        "ChallengeResponse" => through::<http::ChallengeResponse>(body),
        "TokenRequest" => through::<http::TokenRequest>(body),
        "TokenResponse" => through::<http::TokenResponse>(body),
        "PresencePublishRequest" => through::<http::PresencePublishRequest>(body),
        "EventsPollQuery" => through::<http::EventsPollQuery>(body),
        "EventsPollResponse" => through::<http::EventsPollResponse>(body),
        "MessagesSendRequest" => through::<http::MessagesSendRequest>(body),
        "MessagesSendResponse" => through::<http::MessagesSendResponse>(body),
        "CreateBlobRequest" => through::<http::CreateBlobRequest>(body),
        "CreateBlobResponse" => through::<http::CreateBlobResponse>(body),
        "BlobDownloadUrlResponse" => through::<http::BlobDownloadUrlResponse>(body),
        "InputPreparationCompletionRequest" => {
            through::<http::InputPreparationCompletionRequest>(body)
        }
        "InputPreparationReadback" => through::<http::InputPreparationReadback>(body),
        _ => panic!("an unknown surface {surface}"),
    }
}

/// Compares scalars as text, so `1.0` is not `1`, and an absent field is not `null`.
fn same_but_key_order(left: &str, right: &str) -> bool {
    type Members<'a> = BTreeMap<String, &'a RawValue>;
    match left.as_bytes()[0] {
        b'{' => {
            let (left, right): (Members, Members) = (
                serde_json::from_str(left).unwrap(),
                serde_json::from_str(right).unwrap(),
            );
            left.len() == right.len()
                && left
                    .iter()
                    .zip(&right)
                    .all(|((key, left), (other, right))| {
                        key == other && same_but_key_order(left.get(), right.get())
                    })
        }
        b'[' => {
            let (left, right): (Vec<&RawValue>, Vec<&RawValue>) = (
                serde_json::from_str(left).unwrap(),
                serde_json::from_str(right).unwrap(),
            );
            left.len() == right.len()
                && left
                    .iter()
                    .zip(&right)
                    .all(|(left, right)| same_but_key_order(left.get(), right.get()))
        }
        _ => left == right,
    }
}

// The counterexamples

/// The encoded form of what was decoded.
type Decoded = Result<String, PayloadError>;

/// `kind` is a message type, or the name of an HTTP surface, which starts with a capital.
fn decode(kind: &str, payload: &str) -> Decoded {
    if kind.starts_with(char::is_uppercase) {
        return body_of(kind, payload);
    }
    let task = if WITHOUT_TASK_ID.contains(&kind) {
        ""
    } else {
        r#""task_id":"t","#
    };
    let line = format!(
        r#"{{"v":9,"id":"00000000-0000-4000-8000-000000000001","ts":"2026-01-01T00:00:00.000Z","type":"{kind}",{task}"seq":1,"payload":{payload}}}"#
    );
    let envelope = Envelope::decode(&line).unwrap();
    envelope.typed().map(|payload| payload.encode())
}

fn text<'a>(row: &'a Json, name: &str) -> Option<&'a str> {
    match field(row, name) {
        Some(Json::String(text)) => Some(text),
        _ => None,
    }
}

fn field<'a>(json: &'a Json, name: &str) -> Option<&'a Json> {
    match json {
        Json::Object(object) => object.get(name),
        _ => None,
    }
}

fn items(json: &Json) -> &[Json] {
    match json {
        Json::Array(items) => items,
        _ => panic!("not an array: {json:?}"),
    }
}

/// Sets the value at a dotted path, or removes it.
fn edit(json: &Json, path: &str, value: Option<&Json>) -> Json {
    let (first, rest) = path
        .split_once('.')
        .map_or((path, None), |(first, rest)| (first, Some(rest)));
    let change = |member: &Json| match rest {
        Some(rest) => Some(edit(member, rest, value)),
        None => value.cloned(),
    };
    match json {
        Json::Object(object) => {
            let mut found = false;
            let mut entries: Vec<(String, Json)> = Vec::new();
            for (key, member) in object.iter() {
                let member = if key == first {
                    found = true;
                    change(member)
                } else {
                    Some(member.clone())
                };
                entries.extend(member.map(|member| (key.to_owned(), member)));
            }
            if !found {
                entries.extend(value.map(|value| (first.to_owned(), value.clone())));
            }
            Json::Object(entries.into_iter().collect())
        }
        Json::Array(items) => {
            let index: usize = first.parse().unwrap();
            let mut items = items.clone();
            items[index] = change(&items[index]).unwrap();
            Json::Array(items)
        }
        _ => panic!("{path} is not inside a container"),
    }
}

/// Expands the short forms of `generate-payloads.ts`.
fn expand(json: &Json) -> Json {
    let number = |json: &Json| match json {
        Json::Number(number) => number.get() as usize,
        _ => panic!("not a number: {json:?}"),
    };
    if let Some(form) = field(json, "$repeat").map(items) {
        let Json::String(unit) = &form[0] else {
            panic!("not a string: {form:?}")
        };
        return Json::String(unit.repeat(number(&form[1])));
    }
    if let Some(form) = field(json, "$fill").map(items) {
        return Json::Array(vec![expand(&form[0]); number(&form[1])]);
    }
    if let Some(form) = field(json, "$nest").map(items) {
        let mut nested = expand(&form[2]);
        for _ in 0..number(&form[1]) {
            nested = match &form[0] {
                Json::String(key) => Json::Object([(key.clone(), nested)].into_iter().collect()),
                _ => Json::Array(vec![nested]),
            };
        }
        return nested;
    }
    match json {
        Json::Array(items) => Json::Array(items.iter().map(expand).collect()),
        Json::Object(object) => Json::Object(
            object
                .iter()
                .map(|(key, member)| (key.to_owned(), expand(member)))
                .collect::<Object>(),
        ),
        _ => json.clone(),
    }
}

#[test]
fn a_sealed_member_has_a_signature() {
    let rows = CASES.lines().map(|line| Json::parse(line).unwrap());
    let mut bases = rows.filter(|row| text(row, "id").is_none());
    let base = bases.find(|row| text(row, "base") == Some("steer.sealed"));
    let base = field(base.as_ref().unwrap(), "payload").unwrap().clone();
    let short = Json::String("A".repeat(84));
    let mut mismatches = Mismatches::default();
    for (signature, rule) in [(None, "Missing"), (Some(&short), "Format")] {
        let changed = edit(&base, "sealed.sig", signature).to_text();
        let decoded = decode("task.steer", &changed);
        mismatches.refused(rule, decoded, rule, Some("sealed.sig"));
    }
    assert!(mismatches.0.is_empty(), "{}", mismatches.0.join("\n"));
}

/// The name of the enum variant.
fn rule_name(rule: &Rule) -> String {
    let name = format!("{rule:?}");
    name.split(['(', ' ']).next().unwrap().to_owned()
}

/// Every mismatch, so that one run shows them all.
#[derive(Default)]
struct Mismatches(Vec<String>);

impl Mismatches {
    fn refused(&mut self, id: &str, decoded: Decoded, rule: &str, at: Option<&str>) {
        match decoded {
            Err(error)
                if rule_name(error.rule()) == rule && at.is_none_or(|at| at == error.path()) => {}
            Err(error) => self.0.push(format!("{id}: not {rule} at {at:?}: {error}")),
            Ok(output) => self.0.push(format!("{id}: accepted as {output:.200}")),
        }
    }

    fn output(&mut self, id: &str, decoded: Decoded, expected: &str) {
        match decoded {
            Ok(output) if output == expected => {}
            Ok(output) => self.0.push(format!("{id}: {output}\n  not {expected}")),
            Err(error) => self.0.push(format!("{id}: refused: {error}")),
        }
    }
}

#[test]
fn every_counterexample_has_the_typescript_verdict() {
    let mut mismatches = Mismatches::default();
    let mut bases = BTreeMap::new();
    let mut types = HashSet::new();
    let mut swept = 0;
    let mut cases = 0;
    for line in CASES.lines() {
        let row = Json::parse(line).unwrap();
        let Some(id) = text(&row, "id") else {
            let (name, message_type) = (text(&row, "base").unwrap(), text(&row, "type").unwrap());
            let payload = field(&row, "payload").unwrap().clone();
            mismatches.output(
                name,
                decode(message_type, &payload.to_text()),
                &payload.to_text(),
            );
            swept += sweep(
                &mut mismatches,
                name,
                message_type,
                &payload,
                items(field(&row, "sweep").unwrap()),
            );
            types.insert(message_type.to_owned());
            bases.insert(name.to_owned(), (message_type.to_owned(), payload));
            continue;
        };
        let (decoded, input) = if let Some(input) = text(&row, "text") {
            (decode(text(&row, "type").unwrap(), input), input.to_owned())
        } else {
            let (message_type, base) = &bases[text(&row, "base").unwrap()];
            let mut payload = base.clone();
            for change in items(field(&row, "edits").unwrap()) {
                let change = items(change);
                let Json::String(path) = &change[0] else {
                    panic!("{id}: a path is a string")
                };
                payload = edit(&payload, path, change.get(1).map(expand).as_ref());
            }
            let input = payload.to_text();
            (decode(message_type, &input), input)
        };
        match (text(&row, "refused"), field(&row, "output")) {
            (Some(rule), None) => mismatches.refused(id, decoded, rule, text(&row, "at")),
            (None, Some(Json::String(output))) if output == "kept" => {
                mismatches.output(id, decoded, &input);
            }
            (None, Some(Json::String(output))) => mismatches.output(id, decoded, output),
            (None, Some(output)) => mismatches.output(id, decoded, &output.to_text()),
            _ => panic!("{id} has no expected result"),
        }
        cases += 1;
    }
    assert!(mismatches.0.is_empty(), "{}", mismatches.0.join("\n"));
    assert_eq!(
        types.len(),
        MessageType::ALL.len() + SURFACES,
        "a type or a surface has no base"
    );
    assert_eq!((swept, cases), (4413, 1203));
}

fn sweep(
    mismatches: &mut Mismatches,
    base: &str,
    message_type: &str,
    payload: &Json,
    edits: &[Json],
) -> usize {
    for row in edits {
        let [Json::String(op), Json::String(path), Json::String(result)] = items(row) else {
            panic!("{base}: {row:?}")
        };
        let mistyped = match value_at(payload, path) {
            Some(Json::String(_)) => Json::parse("7"),
            _ => Json::parse(r#""x""#),
        };
        let edited = match op.as_str() {
            "add" => edit(payload, path, Some(&Json::parse("1").unwrap())),
            "remove" => edit(payload, path, None),
            "null" => edit(payload, path, Some(&Json::Null)),
            _ => edit(payload, path, Some(&mistyped.unwrap())),
        };
        let id = format!("{base}: {op} {path}");
        let decoded = decode(message_type, &edited.to_text());
        match result.as_str() {
            "refused" if decoded.is_err() => {}
            "refused" => mismatches.0.push(format!("{id}: accepted")),
            "kept" => mismatches.output(&id, decoded, &edited.to_text()),
            "dropped" => mismatches.output(&id, decoded, &payload.to_text()),
            output => mismatches.output(&id, decoded, output),
        }
    }
    edits.len()
}

fn value_at<'a>(json: &'a Json, path: &str) -> Option<&'a Json> {
    path.split('.').try_fold(json, |node, part| match node {
        Json::Array(items) => items.get(part.parse::<usize>().ok()?),
        _ => field(node, part),
    })
}

// Building payloads

fn header(seq: Option<i64>) -> Header {
    Header {
        id: "00000000-0000-4000-8000-000000000001".into(),
        ts: "2026-01-01T00:00:00Z".into(),
        task_id: Some("t".into()),
        session_ref: None,
        seq,
    }
}

fn plain_offer(instruction: Option<Instruction>) -> PlainOffer {
    PlainOffer {
        instruction,
        coordinator: None,
        terms: OfferTerms {
            agent_ref: AgentRef {
                agent_id: AgentId::new("agent-1").unwrap(),
                profile_revision: AgentProfileRevision::new("1").unwrap(),
            },
            session: SessionSelection::Resume {
                session_ref: SessionRef::new("s").unwrap(),
            },
            images: None,
            preparation: None,
            agent_memory: None,
            agent_memory_commit: None,
            native_sessions: None,
            home_access: None,
            required_toolsets: None,
            required_skills: None,
            target: ExecutionTarget::Auto,
            terminal_projection: None,
            limits: None,
            egress_policy: None,
            message_egress: None,
        },
    }
}

#[test]
fn a_sender_builds_a_payload_under_the_same_rules() {
    let error = Checked::new(plain_offer(None)).unwrap_err();
    assert_eq!(error.path(), "instruction");

    let offer = Checked::new(plain_offer(Some(Instruction::Text("x".into())))).unwrap();
    let payload = Payload::from(Offer::Plain(offer));
    let envelope = Envelope::new(header(Some(1)), &payload).unwrap();
    let received = Envelope::decode(&envelope.encode().unwrap()).unwrap();
    assert_eq!(received.message_type(), MessageType::TaskOffer);
    assert_eq!(received.typed().unwrap(), payload);

    let nested = |levels| Json::parse(&format!("{}{}", "[".repeat(levels), "]".repeat(levels)));
    let schema = |levels| {
        let entries = [
            ("type".to_owned(), Json::String("object".into())),
            ("const".to_owned(), nested(levels).unwrap()),
        ];
        ResultSchema::new(Json::Object(entries.into_iter().collect()))
    };
    assert!(schema(127).is_ok());
    assert!(schema(128).is_err());

    let document = |levels| ResultDocument::new(nested(levels).unwrap());
    assert!(document(129).is_ok());
    assert!(document(130).is_err());
    let tool = |levels| ToolValue::new(nested(levels).unwrap());
    assert!(tool(127).is_ok());
    assert!(tool(128).is_err());
    let opaque = |levels| OpaqueJson::<1024>::new(nested(levels).unwrap());
    assert!(opaque(129).is_ok());
    assert!(opaque(130).is_err());

    let unnumbered = Envelope::new(header(None), &payload);
    assert!(matches!(unnumbered, Err(DecodeError::SeqMissing(_))));
}

#[test]
fn a_built_reason_is_bounded_as_a_received_one() {
    let decline = PlainDecline {
        reason: FailureReason::new("token=abc"),
        details: DeclineDetails {
            retryable: Some(false),
            agent_ref: None,
            code: Some(DeclineCode::new("gpu_missing").unwrap()),
            runtime_unavailable: None,
            admission: None,
        },
    };
    let payload = Payload::from(Decline::Plain(Checked::new(decline).unwrap()));
    assert_eq!(
        payload.encode(),
        r#"{"reason":"token=[redacted]","retryable":false,"code":"gpu_missing"}"#
    );
}

fn read(message_type: &str, payload: &str) -> Payload {
    let line = format!(
        r#"{{"v":9,"id":"00000000-0000-4000-8000-000000000001","ts":"2026-01-01T00:00:00.000Z","type":"{message_type}","task_id":"t","payload":{payload}}}"#
    );
    Envelope::decode(&line).unwrap().typed().unwrap()
}

#[test]
fn a_task_used_the_tokens_of_all_its_requests() {
    let used = |runtime: &str, numbers: &str| {
        let said = format!(
            r#"{{"executor":{{"id":"x"}},"usage":{{"runtime":"{runtime}",{numbers}"clientVersion":"1","reportedAt":"2026-01-01T00:00:00.000Z"}}}}"#
        );
        let Payload::TaskCancelled(said) = read("task.cancelled", &said) else {
            panic!()
        };
        let Cancelled::Plain(said) = *said else {
            panic!()
        };
        said.usage.unwrap().tokens()
    };
    let last = r#""promptTokens":10,"cachedInputTokens":100,"completionTokens":1,"#;
    let step = r#"{"scope":"root","inputTokens":10,"cachedInputTokens":100,"cacheWriteInputTokens":1000,"outputTokens":1}"#;
    let steps = format!(r#"{last}"steps":[{step},{step}],"#);
    let whole = r#""steps":[{"scope":"root","inputTokens":10,"totalTokens":7},{"scope":"root"}],"#;
    let nothing = format!(r#"{last}"steps":[{{"scope":"root"}}],"#);
    for (runtime, of_last, of_steps) in [
        ("claude", 111, 2222),
        ("codex", 11, 22),
        ("pi", 11, 22),
        ("agy", 11, 22),
    ] {
        assert_eq!(used(runtime, last), Some(of_last), "{runtime}");
        assert_eq!(used(runtime, &steps), Some(of_steps), "{runtime}");
        assert_eq!(used(runtime, whole), Some(7), "{runtime}");
        assert_eq!(used(runtime, &nothing), Some(of_last), "{runtime}");
        assert_eq!(used(runtime, ""), None, "{runtime}");
    }
}

/// The rows are those of `sealed-plain-codes.test.ts` of the TypeScript SDK.
#[test]
fn a_task_with_sealed_output_says_only_closed_codes_in_plain() {
    const OBSERVED: &str = r#""preparedObservation":{"requestDigest":"sha256:0000000000000000000000000000000000000000000000000000000000000000","initialPromptTokens":1,"maxPromptTokens":1}"#;
    let observed = format!(r#"{{"reason":"sealed_key_unavailable","retryable":false,{OBSERVED}}}"#);
    let blob = r#"{"blobRef":{"blobId":"b","contentHash":"sha256:1111111111111111111111111111111111111111111111111111111111111111","size":1,"contentType":"text/plain"},"name":"a","contentType":"text/plain"}"#;
    for (message_type, payload, expected) in [
        (
            "task.fail",
            r#"{"reason":"daemon_interrupted","retryable":false}"#,
            "plain",
        ),
        (
            "task.fail",
            r#"{"reason":"sealed_key_unavailable","retryable":false}"#,
            "plain",
        ),
        ("task.fail", r#"{"reason":"tool crashed"}"#, "reason"),
        (
            "task.fail",
            r#"{"reason":"sealed_key_unavailable: no key"}"#,
            "reason",
        ),
        ("task.fail", r#"{"reason":"sealed_open_failed"}"#, "reason"),
        ("task.fail", &observed, "reason"),
        (
            "task.decline",
            r#"{"code":"sealed_open_failed","reason":"sealed_open_failed","retryable":false}"#,
            "plain",
        ),
        ("task.decline", r#"{"reason":"busy"}"#, "reason"),
        (
            "task.decline",
            r#"{"reason":"sealed_open_failed"}"#,
            "reason",
        ),
        ("task.cancelled", "{}", "plain"),
        ("task.cancelled", r#"{"reason":"operator"}"#, "reason"),
        (
            "task.cancelled",
            r#"{"reason":"daemon_interrupted"}"#,
            "reason",
        ),
        (
            "task.complete",
            r#"{"executor":{"id":"a"},"sessionRef":"s","summary":"s","finalMessage":"m"}"#,
            "summary finalMessage",
        ),
        ("task.progress", r#"{"seq":1,"events":[]}"#, "events"),
        (
            "task.await_approval",
            r#"{"approvalId":"a","summary":"ok?"}"#,
            "summary",
        ),
        (
            "task.claim",
            r#"{"deviceId":"device-1","executor":{"id":"a"}}"#,
            "plain",
        ),
        ("task.started", "{}", "plain"),
        ("task.artifact", blob, "refused"),
    ] {
        let split = match read(message_type, payload).into_output() {
            Some(Outgoing::Plain(sent)) => {
                assert_eq!(sent, read(message_type, payload));
                "plain".to_owned()
            }
            Some(Outgoing::Split(split)) => {
                let moved: Vec<&str> = split.content.iter().map(|(name, _)| name).collect();
                moved.join(" ")
            }
            None => "refused".to_owned(),
        };
        assert_eq!(split, expected, "{message_type} {payload}");
    }
}

#[test]
fn a_value_that_v9_does_not_know_is_visible_as_unrecognized() {
    let known = DeclineCode::new("not_found").unwrap();
    assert_eq!(known, DeclineCode::NotFound);
    let newer = DeclineCode::new("gpu_missing").unwrap();
    assert!(matches!(newer, DeclineCode::Unrecognized(token) if token.as_str() == "gpu_missing"));

    let payload = r#"{"reason":"r","failure":{"class":"gpu_lost","retryAfter":3}}"#;
    let Payload::TaskFail(fail) = read("task.fail", payload) else {
        panic!("a task.fail reads as another type")
    };
    let byok_wire::v9::terminal::Fail::Plain(fail) = *fail else {
        panic!("a plain fail reads as sealed")
    };
    let Some(TaskFailure::Unrecognized(failure)) = fail.failure else {
        panic!("an unknown class reads as known")
    };
    assert_eq!(failure.class().as_str(), "gpu_lost");
    assert!(failure.object().fields().get("retryAfter").is_some());
}

#[test]
fn a_steer_refusal_has_the_id_that_belongs_to_its_steer() {
    let envelopes = ENVELOPES
        .lines()
        .map(|line| Envelope::decode(line).unwrap());
    let refusals = envelopes.filter(|e| e.message_type() == MessageType::TaskSteerRefused);
    let mut checked = 0;
    for envelope in refusals {
        let Payload::TaskSteerRefused(refusal) = envelope.typed().unwrap() else {
            panic!("a steer refusal reads as something else")
        };
        assert_eq!(refusal.envelope_id(), envelope.id());
        checked += 1;
    }
    assert_eq!(checked, 5);
}

#[test]
fn a_token_of_another_vocabulary_keeps_the_rules_of_its_text() {
    let SteerRefusalReason::Unrecognized(token) =
        SteerRefusalReason::new("sealed_key_unavailable").unwrap()
    else {
        panic!("a decline code is a steer refusal reason")
    };
    let decline = PlainDecline {
        reason: FailureReason::new("x"),
        details: DeclineDetails {
            retryable: None,
            agent_ref: None,
            code: Some(DeclineCode::Unrecognized(token)),
            runtime_unavailable: None,
            admission: None,
        },
    };
    assert!(Checked::new(decline).is_err());
}

#[test]
fn a_message_from_the_installation_needs_no_sequence_number() {
    let cancelled = PlainCancelled {
        executor: Some(ClaimedExecutor {
            id: HarnessId::new("codex").unwrap(),
        }),
        reason: None,
        usage: None,
        evidence: AgentEvidence {
            agent_ref: None,
            home_projection: None,
            memory_change: None,
            resident_memory_over_limit: None,
        },
    };
    for payload in [Started {}.into(), Cancelled::Plain(cancelled).into()] {
        assert!(Envelope::new(header(None), &payload).is_ok());
    }
}

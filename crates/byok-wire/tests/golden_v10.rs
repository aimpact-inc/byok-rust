//! Wire v10 projects the complete TypeScript v9 corpus onto the new vocabulary.
//! `tests/golden/README.md` records their source.
#![allow(clippy::unwrap_used)]

use byok_wire::v10::{DecodeError, Direction, Envelope, MessageType};
use std::collections::HashSet;

const ENVELOPES: &str = include_str!("golden/v10.envelopes.ndjson");

#[test]
fn every_golden_envelope_survives_byte_for_byte() {
    let mut seen = HashSet::new();
    for (index, line) in ENVELOPES.lines().enumerate() {
        let envelope =
            Envelope::decode(line).unwrap_or_else(|error| panic!("line {}: {error}", index + 1));
        assert_eq!(envelope.encode().unwrap(), line, "line {}", index + 1);
        seen.insert(envelope.message_type());
    }
    assert_eq!(ENVELOPES.lines().count(), 772);
    assert_eq!(seen.len(), MessageType::ALL.len(), "a type has no golden");
}

type Expected = fn(&DecodeError) -> bool;

fn frame(message_type: &str, extra: &str) -> String {
    format!(
        r#"{{"v":10,"id":"00000000-0000-4000-8000-000000000001","ts":"2026-01-01T00:00:00.000Z","type":"{message_type}"{extra},"payload":{{}}}}"#
    )
}

#[test]
fn the_frame_rules_hold_for_every_type() {
    for message_type in MessageType::ALL {
        let name = message_type.as_str();
        let bare = Envelope::decode(&frame(name, r#","seq":1"#));
        let named = Envelope::decode(&frame(name, r#","task_id":"t","seq":1"#));
        assert!(
            bare.is_ok() || named.is_ok(),
            "{name} accepts no `task_id` form"
        );
        let unnumbered = [
            Envelope::decode(&frame(name, "")),
            Envelope::decode(&frame(name, r#","task_id":"t""#)),
        ];
        assert_eq!(
            unnumbered.iter().all(Result::is_err),
            message_type.direction() == Direction::ToInstallation,
            "{name}"
        );
    }
}

#[test]
fn a_malformed_frame_is_refused_with_its_cause() {
    let valid = frame("task.started", r#","task_id":"t""#);
    assert!(Envelope::decode(&valid).is_ok());
    let largest = frame("task.started", r#","task_id":"t","seq":9007199254740991"#);
    assert!(Envelope::decode(&largest).is_ok());

    let cases: [(String, Expected); 12] = [
        (valid.replace("\"v\":10", "\"v\":9"), |error| {
            matches!(error, DecodeError::Version(9))
        }),
        (valid.replace("-4000-", "-0000-"), |error| {
            matches!(error, DecodeError::Id)
        }),
        (valid.replace("2026-01-01T", "2026-02-30T"), |error| {
            matches!(error, DecodeError::Timestamp)
        }),
        (valid.replace("00.000Z", "00.000"), |error| {
            matches!(error, DecodeError::Timestamp)
        }),
        // zod 4.6.7 requires the seconds beside `Z` or an offset.
        (valid.replace("00:00:00.000Z", "00:00Z"), |error| {
            matches!(error, DecodeError::Timestamp)
        }),
        (frame("task.started", ""), |error| {
            matches!(error, DecodeError::TaskIdMissing("task.started"))
        }),
        (
            frame("agent.home.projection", r#","task_id":"t","seq":1"#),
            |error| matches!(error, DecodeError::TaskIdForbidden(_)),
        ),
        (
            frame("task.started", r#","task_id":"t","seq":null"#),
            |error| matches!(error, DecodeError::Json(_)),
        ),
        (
            frame("task.started", r#","task_id":"t","seq":-9007199254740992"#),
            |error| matches!(error, DecodeError::SeqRange(_)),
        ),
        (frame("task.unknown", r#","task_id":"t""#), |error| {
            matches!(error, DecodeError::Json(_))
        }),
        // The frame fields by position, which a derived struct would read.
        (
            r#"[9,"00000000-0000-4000-8000-000000000001","2026-01-01T00:00:00.000Z","task.started","t",null,null,{}]"#.into(),
            |error| matches!(error, DecodeError::Json(_)),
        ),
        (
            valid.replace(r#""task.started""#, r#"{"task.started":null}"#),
            |error| matches!(error, DecodeError::Json(_)),
        ),
    ];
    for (text, expected) in cases {
        let error = Envelope::decode(&text).expect_err(&text);
        assert!(expected(&error), "{text}: {error:?}");
    }
}

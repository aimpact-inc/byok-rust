//! `GET /byok/events`: the messages to one installation, in order.

use super::answer::{Answer, Stop, internal, json, refuse};
use super::{App, Offered, secret};
use byok_kernel::attempt::{Message, Outcome};
use byok_kernel::{AgentId, AttemptId};
use byok_store::Delivery;
use byok_store::devices::Device;
use byok_wire::v9::http::{ActivityIngress, Body, Entry, EventsPollResponse};
use byok_wire::v9::lifecycle::Cancel;
use byok_wire::v9::{Envelope, Header, Int, Payload, Positive, SafeInteger};
use http::request::Parts;
use http::{Response, StatusCode};

const PAGE: usize = 50;
/// How far a client may read ahead of what it acknowledges.
const MAX_AHEAD: u64 = 4096;
const MAX_SEQ: u64 = (1 << 53) - 1;

/// The limits for activity, which no route takes yet. The client needs them in every page.
pub(super) fn ingress() -> Result<ActivityIngress, Stop> {
    Ok(ActivityIngress {
        activity_max_events: Positive::new(50).map_err(internal)?,
        activity_max_bytes: Int::new(64 * 1024).map_err(internal)?,
    })
}

/// The id of the message that offers an attempt. Every poll makes the same one.
pub(super) fn offer_id(device: &Device, attempt: &AttemptId) -> String {
    message_id("offer", device, attempt)
}

fn message_id(kind: &str, device: &Device, attempt: &AttemptId) -> String {
    secret::uuid_of(&[
        "byok-message-v1",
        kind,
        device.tenant.as_str(),
        device.installation.as_str(),
        attempt.as_str(),
    ])
}

/// The position to read after. `cursor` is what the client acknowledges, and `afterSeq` is not
/// below it.
fn position(query: &str) -> Option<u64> {
    let (mut cursor, mut after) = (0, None);
    for (name, value) in query.split('&').filter_map(|pair| pair.split_once('=')) {
        let number = || value.parse::<u64>().ok().filter(|seq| *seq <= MAX_SEQ);
        match name {
            "cursor" => cursor = number()?,
            "afterSeq" => after = Some(number()?),
            _ => {}
        }
    }
    let after = after.unwrap_or(cursor);
    (cursor..=cursor + MAX_AHEAD)
        .contains(&after)
        .then_some(after)
}

impl App {
    pub(super) async fn events(&self, parts: &Parts) -> Result<Response<Answer>, Stop> {
        let mut device = self.authenticate(parts).await?;
        let mut after = position(parts.uri.query().unwrap_or_default())
            .ok_or_else(|| refuse(StatusCode::BAD_REQUEST, "invalid cursor or afterSeq"))?;
        if after > 0 && !self.has_message(&device, after).await? {
            // The client saw messages that this store never had. From here it would miss new ones
            // without a sign, because their numbers are below its cursor.
            let why = "cursor exceeds delivered watermark";
            return Ok(refuse(StatusCode::CONFLICT, why));
        }
        let until = self.environment.now() + self.settings.hold_ms;
        loop {
            let page = self
                .attempts
                .deliveries(&device.tenant, &device.installation, after, PAGE as u32)
                .await
                .map_err(internal)?;
            let mut events = Vec::new();
            for delivery in &page {
                events.extend(self.render(&device, delivery).await?);
                after = delivery.seq;
            }
            let now = self.environment.now();
            if !events.is_empty() || (page.is_empty() && now >= until) {
                let body = EventsPollResponse {
                    events,
                    cursor: safe(after)?,
                    ingress: ingress()?,
                };
                return Ok(json(StatusCode::OK, body.encode()));
            }
            if page.is_empty() {
                self.environment
                    .wait(&device.tenant, &device.installation, until - now)
                    .await;
                device = self.authenticate(parts).await?;
            }
        }
    }

    /// No message is ever removed, so the last one that a client saw is still there.
    async fn has_message(&self, device: &Device, seq: u64) -> Result<bool, Stop> {
        let found = self
            .attempts
            .deliveries(&device.tenant, &device.installation, seq - 1, 1)
            .await
            .map_err(internal)?;
        Ok(found.first().is_some_and(|delivery| delivery.seq == seq))
    }

    async fn render(&self, device: &Device, delivery: &Delivery) -> Result<Option<Entry>, Stop> {
        let (attempt, id, payload, at) = match &delivery.message {
            Message::Offer { attempt, agent } => {
                let state = self
                    .attempts
                    .load(&device.tenant, attempt)
                    .await
                    .map_err(internal)?
                    .ok_or_else(|| internal("a stored offer has no attempt"))?;
                // A device that was away does not start work that the Host gave up.
                if matches!(state.value.outcome(), Some(Outcome::Cancelled { .. })) {
                    return Ok(None);
                }
                let Offered { offer, at } = self.offered(device, attempt).await?;
                if !names(&offer.terms().agent_ref, agent) {
                    return Err(internal("the content of an offer is for another Agent"));
                }
                (attempt, offer_id(device, attempt), Payload::from(offer), at)
            }
            Message::Cancel { attempt, reason } => {
                let Offered { at, .. } = self.offered(device, attempt).await?;
                let cancel = Cancel {
                    reason: Some(reason.clone()),
                };
                let id = message_id("cancel", device, attempt);
                (attempt, id, Payload::from(cancel), at)
            }
        };
        let header = Header {
            id,
            // Of the offer, for a cancellation too: the store keeps no time of a message, and the
            // same message must have the same bytes in every poll.
            ts: date_time(at),
            task_id: Some(attempt.as_str().to_owned()),
            session_ref: None,
            seq: Some(safe(delivery.seq)?.get()),
        };
        let envelope = Envelope::new(header, &payload).map_err(internal)?;
        let text = envelope.encode().map_err(internal)?;
        Entry::new(&text).map(Some).map_err(internal)
    }

    pub(super) async fn offered(
        &self,
        device: &Device,
        attempt: &AttemptId,
    ) -> Result<Offered, Stop> {
        self.work
            .offer(&device.tenant, attempt)
            .await?
            .ok_or_else(|| internal("an attempt has no stored offer"))
    }
}

fn names(agent: &byok_wire::v9::common::AgentRef, id: &AgentId) -> bool {
    agent.agent_id.as_str() == id.as_str()
}

fn safe(seq: u64) -> Result<SafeInteger, Stop> {
    let seq = i64::try_from(seq).map_err(internal)?;
    SafeInteger::new(seq).map_err(internal)
}

/// The text of a time in UTC with milliseconds, as `Date.prototype.toISOString` writes it.
fn date_time(unix_ms: u64) -> String {
    let (days, ms) = (unix_ms / 86_400_000, unix_ms % 86_400_000);
    // The Gregorian calendar in eras of 400 years, with years that start in March.
    let day = days + 719_468;
    let (era, day) = (day / 146_097, day % 146_097);
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let day = day - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = year + era * 400 + u64::from(month <= 2);
    let (hour, minute) = (ms / 3_600_000, ms / 60_000 % 60);
    let (second, ms) = (ms / 1000 % 60, ms % 1000);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{ms:03}Z")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_has_the_text_of_javascript() {
        // `new Date(ms).toISOString()`
        for (ms, text) in [
            (0, "1970-01-01T00:00:00.000Z"),
            (951_782_400_001, "2000-02-29T00:00:00.001Z"),
            (1_798_761_599_999, "2026-12-31T23:59:59.999Z"),
            (4_107_542_400_000, "2100-03-01T00:00:00.000Z"),
        ] {
            assert_eq!(date_time(ms), text);
        }
    }

    #[test]
    fn a_client_reads_ahead_of_its_cursor_by_a_limited_distance() {
        assert_eq!(position(""), Some(0));
        assert_eq!(position("cursor=7"), Some(7));
        assert_eq!(position("cursor=7&afterSeq=4103"), Some(4103));
        for query in [
            "cursor=7&afterSeq=4104",
            "cursor=7&afterSeq=6",
            "cursor=-1",
            "cursor=9007199254740992",
        ] {
            assert_eq!(position(query), None, "{query}");
        }
    }
}

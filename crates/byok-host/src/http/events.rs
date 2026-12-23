//! `GET /byok/events`: the messages to one installation, in order.

use super::answer::{Answer, Stop, internal, json, refuse};
use super::{App, secret};
use byok_kernel::attempt::{Message, Outcome};
use byok_kernel::{AttemptId, TenantId};
use byok_store::Delivery;
use byok_store::devices::Device;
use byok_wire::v9::http::{ActivityIngress, Body, Entry, EventsPollResponse};
use byok_wire::v9::lifecycle::Cancel;
use byok_wire::v9::offer::Offer;
use byok_wire::v9::{Envelope, Header, Int, Payload, Positive, SafeInteger, date_time};
use http::request::Parts;
use http::{Response, StatusCode};
use std::future::poll_fn;
use std::task::Poll;

const PAGE: usize = 50;
/// How far a client may read ahead of what it acknowledges.
const MAX_AHEAD: u64 = 4096;
const MAX_SEQ: u64 = (1 << 53) - 1;

/// How large the client makes one `task.progress`. It needs these in every page.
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
        let device = self.authenticate(parts).await?;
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
            // The order matters: news between any of the reads and the wait ends the wait.
            let news = self.runs.store.listen(&device.tenant, &device.installation);
            let mut news = news.await.map_err(internal)?;
            self.authenticate(parts).await?;
            let page = self
                .runs
                .store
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
                let mut sleep = self.environment.sleep(until - now);
                poll_fn(|context| {
                    let woken = news.as_mut().poll(context).is_ready();
                    if woken || sleep.as_mut().poll(context).is_ready() {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
                .await;
            }
        }
    }

    /// No message is ever removed, so the last one that a client saw is still there.
    async fn has_message(&self, device: &Device, seq: u64) -> Result<bool, Stop> {
        let found = self
            .runs
            .store
            .deliveries(&device.tenant, &device.installation, seq - 1, 1)
            .await
            .map_err(internal)?;
        Ok(found.first().is_some_and(|delivery| delivery.seq == seq))
    }

    /// What was offered as this attempt.
    pub(super) async fn offer(
        &self,
        tenant: &TenantId,
        attempt: &AttemptId,
    ) -> Result<Offer, Stop> {
        let offer = self.runs.offer(tenant, attempt).await.map_err(internal)?;
        offer.ok_or_else(|| internal("an attempt has no stored offer"))
    }

    async fn render(&self, device: &Device, delivery: &Delivery) -> Result<Option<Entry>, Stop> {
        let tenant = &device.tenant;
        let (Message::Offer { attempt, .. } | Message::Cancel { attempt, .. }) = &delivery.message;
        let state = self
            .runs
            .store
            .load(tenant, attempt)
            .await
            .map_err(internal)?;
        let state = state.ok_or_else(|| internal("a stored message has no attempt"))?;
        let (id, payload) = match &delivery.message {
            Message::Offer { .. } => {
                // A device that was away does not start work that the Host gave up.
                if matches!(state.value.outcome(), Some(Outcome::Cancelled { .. })) {
                    return Ok(None);
                }
                let offer = self.offer(tenant, attempt).await?;
                (offer_id(device, attempt), Payload::from(offer))
            }
            Message::Cancel { reason, .. } => {
                let reason = Some(reason.clone());
                let id = message_id("cancel", device, attempt);
                (id, Payload::from(Cancel { reason }))
            }
        };
        let run = match state.value.run() {
            Some(run) => self
                .runs
                .store
                .load_run(tenant, run)
                .await
                .map_err(internal)?,
            None => None,
        };
        let run = run.ok_or_else(|| internal("a stored message has no run"))?;
        let header = Header {
            id,
            // The store keeps no time of a message, and the same message must have the same bytes
            // in every poll.
            ts: date_time(run.submitted()),
            task_id: Some(attempt.as_str().to_owned()),
            session_ref: None,
            seq: Some(safe(delivery.seq)?.get()),
        };
        let envelope = Envelope::new(header, &payload).map_err(internal)?;
        let text = envelope.encode().map_err(internal)?;
        Entry::new(&text).map(Some).map_err(internal)
    }
}

fn safe(seq: u64) -> Result<SafeInteger, Stop> {
    let seq = i64::try_from(seq).map_err(internal)?;
    SafeInteger::new(seq).map_err(internal)
}

#[cfg(test)]
mod tests {
    use super::*;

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

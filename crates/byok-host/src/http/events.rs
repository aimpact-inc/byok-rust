//! `GET /byok/events`: the messages to one installation, in order.

use super::answer::{Answer, Stop, internal, json, refuse};
use super::{App, secret};
use crate::runs::{ApprovalVerdict, approvals, homes, preparations};
use byok_kernel::AttemptId;
use byok_kernel::attempt::{Message, Outcome};
use byok_store::devices::Device;
use byok_store::{Delivery, Mail};
use byok_wire::v10::common::NonEmpty;
use byok_wire::v10::http::{ActivityIngress, Body, Entry, EventsPollResponse};
use byok_wire::v10::lifecycle::{Approve, Cancel, Reject};
use byok_wire::v10::{Envelope, Header, Int, Payload, Positive, SafeInteger, date_time};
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
        let last = self
            .runs
            .store
            .last_seq(&device.tenant, &device.installation);
        if after > last.await.map_err(internal)? {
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

    async fn render(&self, device: &Device, delivery: &Delivery) -> Result<Option<Entry>, Stop> {
        let tenant = &device.tenant;
        let message = match &delivery.mail {
            Mail::Attempt(message) => message,
            Mail::Row { area, key, version } if area == byok_store::runs::AGENT_MESSAGES => {
                let attempt = AttemptId::new(key).map_err(internal)?;
                let Some((reply, at)) = self
                    .runs
                    .message_delivery(tenant, &device.installation, &attempt, version)
                    .await
                    .map_err(internal)?
                else {
                    return Ok(None);
                };
                let header = Header {
                    id: version.clone(),
                    ts: date_time(at),
                    task_id: Some(key.clone()),
                    session_ref: None,
                    seq: Some(safe(delivery.seq)?.get()),
                };
                return entry(header, &Payload::from(reply)).map(Some);
            }
            Mail::Row { area, key, version } if area == homes::AREA => {
                return self.render_home(device, delivery.seq, key, version).await;
            }
            Mail::Row { area, key, version } if area == preparations::AREA => {
                return self
                    .render_preparation(device, delivery.seq, key, version)
                    .await;
            }
            Mail::Row { area, key, version } if area == approvals::AREA => {
                return self
                    .render_approval(device, delivery.seq, key, version)
                    .await;
            }
            Mail::Row { area, .. } => {
                let why = format!("no device gets a row of {area}");
                return Err(internal(why));
            }
        };
        let (Message::Offer { attempt, .. } | Message::Cancel { attempt, .. }) = message;
        let state = self
            .runs
            .store
            .load(tenant, attempt)
            .await
            .map_err(internal)?;
        let state = state.ok_or_else(|| internal("a stored message has no attempt"))?;
        let (id, payload) = match message {
            Message::Offer { .. } => {
                // A device that was away does not start work that the Host gave up.
                if matches!(state.value.outcome(), Some(Outcome::Cancelled { .. })) {
                    return Ok(None);
                }
                let offer = self.runs.offer(tenant, attempt).await.map_err(internal)?;
                // The run was forgotten after this page was read.
                let Some(offer) = offer else { return Ok(None) };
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
        entry(header, &payload).map(Some)
    }

    async fn render_home(
        &self,
        device: &Device,
        seq: u64,
        key: &str,
        version: &str,
    ) -> Result<Option<Entry>, Stop> {
        let tenant = &device.tenant;
        let home = self.runs.load_home(tenant, key).await.map_err(internal)?;
        let home = home.ok_or_else(|| internal("a stored message has no text"))?;
        let home = home.value;
        // A newer text has a message of its own, and what has an answer asks nothing.
        if home.request(tenant) != version || home.waits_since().is_none() {
            return Ok(None);
        }
        let message = home.message(tenant).map_err(internal)?;
        let header = Header {
            id: version.to_owned(),
            ts: date_time(home.sent_at()),
            task_id: None,
            session_ref: None,
            seq: Some(safe(seq)?.get()),
        };
        entry(header, &Payload::from(message)).map(Some)
    }

    async fn render_preparation(
        &self,
        device: &Device,
        seq: u64,
        key: &str,
        version: &str,
    ) -> Result<Option<Entry>, Stop> {
        let tenant = &device.tenant;
        let Some(record) = self
            .runs
            .load_preparation(tenant, key)
            .await
            .map_err(internal)?
        else {
            return Ok(None);
        };
        let record = record.value;
        if record.request_id() != version {
            return Ok(None);
        }
        let Some(request) = record.request_payload().map_err(internal)? else {
            return Ok(None);
        };
        let header = Header {
            id: version.to_owned(),
            ts: date_time(record.asked_at()),
            task_id: None,
            session_ref: None,
            seq: Some(safe(seq)?.get()),
        };
        entry(header, &Payload::from(request)).map(Some)
    }

    async fn render_approval(
        &self,
        device: &Device,
        seq: u64,
        key: &str,
        version: &str,
    ) -> Result<Option<Entry>, Stop> {
        let tenant = &device.tenant;
        let Some(verdict) = approvals::load_verdict(self.runs.store(), tenant, key, version)
            .await
            .map_err(internal)?
        else {
            return Ok(None);
        };
        let approval_id = NonEmpty::new(version).map_err(internal)?;
        let payload = match verdict.verdict {
            ApprovalVerdict::Approve => Payload::from(Approve { approval_id }),
            ApprovalVerdict::Reject { reason } => Payload::from(Reject {
                reason,
                approval_id,
            }),
        };
        let id = secret::uuid_of(&[
            "byok-message-v1",
            "approval",
            tenant.as_str(),
            device.installation.as_str(),
            key,
            version,
        ]);
        let header = Header {
            id,
            ts: date_time(verdict.decided_at),
            task_id: Some(key.to_owned()),
            session_ref: None,
            seq: Some(safe(seq)?.get()),
        };
        entry(header, &payload).map(Some)
    }
}

fn entry(header: Header, payload: &Payload) -> Result<Entry, Stop> {
    let envelope = Envelope::new(header, payload).map_err(internal)?;
    let text = envelope.encode().map_err(internal)?;
    Entry::new(&text).map_err(internal)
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

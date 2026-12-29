//! The message channel below an encrypted session: a WebSocket, or a phone inside a relay room.

use std::future::Future;
use std::pin::Pin;

use async_trait::async_trait;
use futures_util::SinkExt;
use futures_util::stream::SplitSink;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;

/// Takes the frames of a session. The answers are `false` when the peer is gone.
#[async_trait]
pub(crate) trait FrameSink: Send + 'static {
    async fn send_binary(&mut self, bytes: Vec<u8>) -> bool;
    async fn send_pong(&mut self, bytes: Vec<u8>) -> bool;
}

#[async_trait]
impl<S> FrameSink for SplitSink<WebSocketStream<S>, Message>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    async fn send_binary(&mut self, bytes: Vec<u8>) -> bool {
        self.send(Message::Binary(bytes.into())).await.is_ok()
    }

    async fn send_pong(&mut self, bytes: Vec<u8>) -> bool {
        self.send(Message::Pong(bytes.into())).await.is_ok()
    }
}

type Sending<S> = Pin<Box<dyn Future<Output = (S, bool)> + Send>>;

/// A sink that sends one message at a time, so that the loop of a session goes on reading while a
/// slow link takes the message.
pub(crate) enum SinkSlot<S> {
    Idle(S),
    Sending(Sending<S>),
    Closed,
}

impl<S: FrameSink> SinkSlot<S> {
    pub(crate) fn is_idle(&self) -> bool {
        matches!(self, Self::Idle(_))
    }

    pub(crate) fn start_binary(&mut self, bytes: Vec<u8>) {
        self.start(|mut sink| async move {
            let sent = sink.send_binary(bytes).await;
            (sink, sent)
        });
    }

    pub(crate) fn start<F>(&mut self, send: impl FnOnce(S) -> F)
    where
        F: Future<Output = (S, bool)> + Send + 'static,
    {
        *self = match std::mem::replace(self, Self::Closed) {
            Self::Idle(sink) => Self::Sending(Box::pin(send(sink))),
            busy @ (Self::Sending(_) | Self::Closed) => busy,
        };
    }

    pub(crate) fn start_pong(&mut self, bytes: Vec<u8>) {
        self.start(|mut sink| async move {
            let sent = sink.send_pong(bytes).await;
            (sink, sent)
        });
    }

    /// Waits for the message on its way, then keeps the sink. Pends when there is no message.
    pub(crate) async fn sent(&mut self) -> bool {
        let Self::Sending(sending) = self else {
            return std::future::pending().await;
        };
        let (sink, sent) = sending.await;
        *self = Self::Idle(sink);
        sent
    }

    /// Takes the sink out, after the message on its way.
    pub(crate) async fn take(&mut self) -> Option<S> {
        match std::mem::replace(self, Self::Closed) {
            Self::Idle(sink) => Some(sink),
            Self::Sending(sending) => Some(sending.await.0),
            Self::Closed => None,
        }
    }
}

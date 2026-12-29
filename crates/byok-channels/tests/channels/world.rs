//! Bots of a fake platform on a real Host.

use crate::fake::{Fake, Plain, Product, soon};
use crate::stage::{Stage, tenant};
use byok_bot_collaboration::TurnId;
use byok_bot_collaboration::messaging::{Content, Heard, Outgoing, Platform as _, Sent, To, Token};
use byok_bot_collaboration::rules::Coalesce;
use byok_channels::{Bot, Channels, Inbox, Stopped};
use byok_kernel::TenantId;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

pub const NOW: u64 = 1_800_000_000_000;

pub struct World {
    pub fake: Fake,
    pub bot: Bot,
    pub channels: Arc<Channels>,
    pub stage: Stage,
    pub product: Arc<Product>,
    heard: mpsc::UnboundedReceiver<Result<Heard, String>>,
}

impl World {
    pub async fn new(fake: Fake, bot: Bot) -> Self {
        let channels = Arc::new(Channels::new(Arc::new(Plain)));
        channels.add(tenant(), bot.clone());
        let stage = Stage::with(channels.clone(), NOW).await;
        let (product, heard) = Product::new();
        Self {
            fake,
            bot,
            channels,
            stage,
            product,
            heard,
        }
    }

    pub fn listen(&self) -> JoinHandle<Stopped> {
        let inbox = Inbox {
            messaging: self.stage.messaging(),
            turns: self.stage.host(),
            coalesce: Coalesce::new(10_000, 8, 1024, 32_768).unwrap(),
            desk: self.product.clone(),
            environment: Arc::new(self.stage.clock.clone()),
        };
        let bot = self.bot.clone();
        tokio::spawn(async move { bot.listen(&tenant(), &inbox).await })
    }

    pub async fn turn(&mut self) -> TurnId {
        match soon(self.heard.recv()).await.unwrap().unwrap() {
            Heard::Turn(turn) => turn,
            heard @ (Heard::Unheard(_) | Heard::Echo { .. }) => panic!("{heard:?}"),
        }
    }

    /// The Bot answers what it was asked, and the Host sends it.
    pub async fn answer(&mut self, text: &str) -> String {
        let work = self.stage.work().await.remove(0);
        self.stage.claim(&work).await;
        self.stage.complete(&work, text).await;
        let messaging = self.stage.messaging();
        for due in messaging.due().await.unwrap() {
            messaging.send(&due).await.unwrap();
        }
        work.text
    }

    pub async fn send(&self, text: &str) -> Sent {
        self.send_as(&tenant(), "delivery", text).await
    }

    pub async fn send_as(&self, tenant: &TenantId, delivery: &str, text: &str) -> Sent {
        let content = Content::Answer { text: text.into() };
        let token = Token("42/70".into());
        let message = Outgoing {
            tenant,
            delivery,
            platform: self.bot.platform(),
            to: To::Reply {
                message: "42/70/5",
                token: &token,
            },
            content: &content,
        };
        soon(self.channels.send(message)).await
    }
}

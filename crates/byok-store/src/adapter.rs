//! What the adapters share.

use crate::actions::ActionChange;
use crate::runs::check_texts;
use crate::{StoreError, without_nul};
use byok_kernel::run::Home;
use byok_kernel::{InstallationId, TenantId};
use tokio::sync::broadcast;

pub fn backend(error: impl std::error::Error + Send + Sync + 'static) -> StoreError {
    StoreError::Backend(Box::new(error))
}

impl From<serde_json::Error> for StoreError {
    fn from(error: serde_json::Error) -> Self {
        backend(error)
    }
}

/// See [`StoreError::Nul`].
pub fn check_action(change: &ActionChange) -> Result<(), StoreError> {
    without_nul([change.key.as_str(), change.body.as_str()])?;
    check_texts(&change.checks, &change.rows)
}

/// The column of a queue that tells its lane. No lane is empty, so an empty one names the writers.
pub fn lane(home: &Home) -> &str {
    match home {
        Home::Writer => "",
        Home::Reader { lane } => lane.as_str(),
    }
}

/// Who waits in this process for news, see [`RunStore::listen`](crate::runs::RunStore::listen).
#[derive(Clone, Debug)]
pub struct Listeners(broadcast::Sender<Option<(TenantId, InstallationId)>>);

impl Listeners {
    pub fn new() -> Self {
        // Whoever falls further behind than this wakes up and reads.
        Self(broadcast::Sender::new(256))
    }

    /// Nobody may listen, which is no error.
    pub fn tell(&self, tenant: &TenantId, installation: &InstallationId) {
        _ = self.0.send(Some((tenant.clone(), installation.clone())));
    }

    /// Everybody reads again.
    #[cfg(feature = "postgres")]
    pub fn tell_all(&self) {
        _ = self.0.send(None);
    }

    pub fn listen(&self, tenant: &TenantId, installation: &InstallationId) -> crate::runs::News {
        let mut news = self.0.subscribe();
        let key = (tenant.clone(), installation.clone());
        Box::pin(async move {
            // An error means that some were missed, and this key may be one of them.
            while matches!(news.recv().await, Ok(Some(told)) if told != key) {}
        })
    }
}

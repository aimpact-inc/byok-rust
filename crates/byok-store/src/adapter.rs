//! What the adapters share.

use crate::actions::ActionChange;
use crate::runs::{News, check_texts};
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

/// Who waits in this process for news, see [`RunStore::listen`](crate::runs::RunStore::listen) and
/// [`RunStore::listen_tenant`](crate::runs::RunStore::listen_tenant). A tenant changes far more often
/// than a device gets a message, so the devices have a channel of their own and never fall behind on
/// changes that are not for them.
#[derive(Clone, Debug)]
pub struct Listeners {
    installations: broadcast::Sender<Option<(TenantId, InstallationId)>>,
    tenants: broadcast::Sender<Option<TenantId>>,
}

impl Listeners {
    pub fn new() -> Self {
        // Whoever falls further behind than this wakes up and reads.
        Self {
            installations: broadcast::Sender::new(256),
            tenants: broadcast::Sender::new(256),
        }
    }

    /// Nobody may listen, which is no error.
    pub fn tell(&self, tenant: &TenantId, installation: &InstallationId) {
        let key = (tenant.clone(), installation.clone());
        _ = self.installations.send(Some(key));
    }

    /// See [`Self::tell`].
    pub fn tell_tenant(&self, tenant: &TenantId) {
        _ = self.tenants.send(Some(tenant.clone()));
    }

    /// Everybody reads again.
    #[cfg(feature = "postgres")]
    pub fn tell_all(&self) {
        _ = self.installations.send(None);
        _ = self.tenants.send(None);
    }

    pub fn listen(&self, tenant: &TenantId, installation: &InstallationId) -> News {
        wait(&self.installations, (tenant.clone(), installation.clone()))
    }

    pub fn listen_tenant(&self, tenant: &TenantId) -> News {
        wait(&self.tenants, tenant.clone())
    }
}

fn wait<K>(news: &broadcast::Sender<Option<K>>, key: K) -> News
where
    K: Clone + PartialEq + Send + 'static,
{
    let mut news = news.subscribe();
    Box::pin(async move {
        // An error means that some were missed, and this key may be one of them.
        while matches!(news.recv().await, Ok(Some(told)) if told != key) {}
    })
}

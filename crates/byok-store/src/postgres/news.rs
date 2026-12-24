//! What another process committed. It notifies the channel `byok`, and Postgres tells the listeners.
//! No message depends on it: whoever hears nothing reads again at the end of its wait.
//!
//! A message to a device is told by its own transaction, `[tenant, installation]`. A changed tenant,
//! `[tenant]`, is told after the commit, because all transactions of a server that notify commit one
//! after the other: each waits until the one before is on the disk. A transaction that only notifies
//! writes nothing to the disk.

use super::Hidden;
use crate::StoreError;
use crate::adapter::{Listeners, backend};
use byok_kernel::TenantId;
use std::collections::BTreeSet;
use std::future::poll_fn;
use std::sync::{Arc, OnceLock};
use std::task::{Poll, ready};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::timeout;
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};
use tokio_postgres::{AsyncMessage, Client, Config, Socket};

const RETRY: Duration = Duration::from_secs(1);
/// How long a server may take until it listens. One can accept a connection and stay silent.
const PATIENCE: Duration = Duration::from_secs(5);

/// The changed tenants that other processes have not heard of yet.
type Untold = watch::Sender<BTreeSet<TenantId>>;

/// Listens and tells on a connection of its own until the last clone is dropped.
#[derive(Clone)]
pub(super) struct Following {
    untold: Untold,
    _task: Arc<Task>,
}

impl Following {
    pub(super) fn tell_others(&self, tenant: &TenantId) {
        self.untold
            .send_if_modified(|untold| untold.insert(tenant.clone()));
    }
}

struct Task(AbortHandle);

impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Returns when the connection listens. A lost one is made again.
pub(super) async fn follow<T>(
    mut config: Config,
    tls: T,
    news: Listeners,
) -> Result<Following, StoreError>
where
    T: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + Sync,
    T::TlsConnect: Send + Sync,
    <T::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    // It seldom sends, so only these find out in time that a network is gone.
    config
        .keepalives_idle(Duration::from_secs(30))
        .keepalives_interval(Duration::from_secs(10))
        .keepalives_retries(3);
    let mut listening = timeout(PATIENCE, listen(&config, tls.clone(), &news))
        .await
        .map_err(backend)??;
    let untold = Untold::default();
    let telling = untold.clone();
    let task = tokio::spawn(async move {
        // What a lost connection may not have told goes to the next one.
        let mut pending = BTreeSet::new();
        loop {
            // The connection stays open as long as its client.
            let (client, end) = listening;
            tokio::select! {
                _ = end => {}
                _ = tell(&client, &telling, &mut pending) => {}
            }
            drop(client);
            listening = loop {
                tokio::time::sleep(RETRY).await;
                let next = listen(&config, tls.clone(), &news);
                if let Ok(Ok(next)) = timeout(PATIENCE, next).await {
                    break next;
                }
            };
            // Nobody told what was committed in between.
            news.tell_all();
        }
    });
    Ok(Following {
        untold,
        _task: Arc::new(Task(task.abort_handle())),
    })
}

/// Ends with an error. What changes while a notification is on its way goes into the next one.
async fn tell(
    client: &Client,
    untold: &Untold,
    pending: &mut BTreeSet<TenantId>,
) -> Result<(), StoreError> {
    let sql = "SELECT pg_notify('byok', json_build_array(tenant)::text)
               FROM unnest($1::text[]) AS tenant";
    let mut changes = untold.subscribe();
    loop {
        untold.send_if_modified(|untold| {
            pending.append(untold);
            false
        });
        if !pending.is_empty() {
            let tenants: Vec<_> = pending.iter().map(TenantId::as_str).collect();
            client.query(sql, &[&Hidden(&tenants)]).await?;
            pending.clear();
        }
        changes.changed().await.map_err(backend)?;
    }
}

async fn listen<T>(
    config: &Config,
    tls: T,
    news: &Listeners,
) -> Result<(Client, JoinHandle<()>), StoreError>
where
    T: MakeTlsConnect<Socket>,
    T::Stream: Send + 'static,
{
    let (client, mut connection) = config.connect(tls).await?;
    let news = news.clone();
    let own = Arc::new(OnceLock::new());
    let session = Arc::clone(&own);
    let end = tokio::spawn(poll_fn(move |context| {
        loop {
            match ready!(connection.poll_message(context)) {
                Some(Ok(AsyncMessage::Notification(told))) => {
                    let key = told.payload();
                    if let Ok((tenant, installation)) = serde_json::from_str(key) {
                        news.tell(&tenant, &installation);
                    } else if session.get() != Some(&told.process_id())
                        && let Ok((tenant,)) = serde_json::from_str(key)
                    {
                        // This process has told its own listeners.
                        news.tell_tenant(&tenant);
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return Poll::Ready(()),
            }
        }
    }));
    let session = client.query_one("SELECT pg_backend_pid()", &[]).await?;
    _ = own.set(session.try_get::<_, i32>(0)?);
    client.batch_execute("LISTEN byok").await?;
    Ok((client, end))
}

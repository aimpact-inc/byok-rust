//! What another process committed. Its transactions notify the channel `byok`, and Postgres tells
//! the listeners after the commit. No message depends on it: whoever hears nothing reads again at
//! the end of its wait.

use crate::StoreError;
use crate::adapter::{Listeners, backend};
use byok_kernel::{InstallationId, TenantId};
use std::future::poll_fn;
use std::sync::Arc;
use std::task::{Poll, ready};
use std::time::Duration;
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::timeout;
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};
use tokio_postgres::{AsyncMessage, Client, Config, Socket};

const RETRY: Duration = Duration::from_secs(1);
/// How long a server may take until it listens. One can accept a connection and stay silent.
const PATIENCE: Duration = Duration::from_secs(5);

/// Listens on a connection of its own until the last clone is dropped.
#[derive(Clone)]
pub(super) struct Following {
    _task: Arc<Task>,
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
    // It never sends, so only these find out that a network is gone.
    config
        .keepalives_idle(Duration::from_secs(30))
        .keepalives_interval(Duration::from_secs(10))
        .keepalives_retries(3);
    let mut listening = timeout(PATIENCE, listen(&config, tls.clone(), &news))
        .await
        .map_err(backend)??;
    let task = tokio::spawn(async move {
        loop {
            // The connection stays open as long as its client.
            let (_client, end) = listening;
            _ = end.await;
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
        _task: Arc::new(Task(task.abort_handle())),
    })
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
    let end = tokio::spawn(poll_fn(move |context| {
        loop {
            match ready!(connection.poll_message(context)) {
                Some(Ok(AsyncMessage::Notification(told))) => {
                    let key = serde_json::from_str::<(TenantId, InstallationId)>(told.payload());
                    if let Ok((tenant, installation)) = key {
                        news.tell(&tenant, &installation);
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return Poll::Ready(()),
            }
        }
    }));
    client.batch_execute("LISTEN byok").await?;
    Ok((client, end))
}

//! Needs a server whose user may create databases, for example a new one on this computer:
//! `BYOK_POSTGRES_URL=postgresql://postgres@127.0.0.1:5433/postgres cargo test --package byok-store
//! --test postgres -- --ignored`. Each test replaces a database whose name starts with `byok_test_`.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

mod contract;

use async_trait::async_trait;
use byok_kernel::retention::Keep;
use byok_kernel::run::{Change, Command, Submission};
use byok_kernel::{AgentId, InstallationId};
use byok_store::actions::ActionStore;
use byok_store::devices::{
    AccessToken, DeviceStore, Enrolled, Enrollment, PairingCode, Revocation, SecretHash,
};
use byok_store::runs::{
    Join, JoinError, Joined, News, Place, RowChange, RowCheck, RunError, RunStore, Step, apply,
    execute, forget, submit, write_rows,
};
use byok_store::{Applied, AttemptStore, PostgresStore, StoreError};
use std::convert::Infallible;
use std::error::Error;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tokio::task::{JoinHandle, JoinSet};
use tokio_postgres::config::Host;
use tokio_postgres::{Client, Config, NoTls};
use tokio_postgres_rustls::MakeRustlsConnect;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::crypto::ring;
use tokio_rustls::rustls::{ClientConfig, RootCertStore, ServerConfig};

async fn client(config: &Config) -> Client {
    let (client, connection) = config.connect(NoTls).await.unwrap();
    tokio::spawn(connection);
    client
}

struct Database {
    config: Config,
    url: String,
}

impl Database {
    async fn new(name: &str) -> Self {
        let server = std::env::var("BYOK_POSTGRES_URL").expect("BYOK_POSTGRES_URL names a server");
        let mut config: Config = server.parse().unwrap();
        let name = format!("byok_test_{name}");
        let control = client(&config).await;
        for sql in [
            format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"),
            format!("CREATE DATABASE {name}"),
        ] {
            control.execute(&sql, &[]).await.unwrap();
        }
        config.dbname(&name);
        let end = server.rfind('/').expect("the URL ends with /<database>");
        let url = format!("{}/{name}?sslmode=disable", &server[..end]);
        Self { config, url }
    }

    async fn connect(&self) -> Result<PostgresStore, StoreError> {
        PostgresStore::connect(&self.url, NoTls, 4).await
    }

    async fn open(&self) -> PostgresStore {
        self.connect().await.unwrap()
    }

    fn address(&self) -> String {
        let (Host::Tcp(host), port) = (&self.config.get_hosts()[0], self.config.get_ports()[0])
        else {
            panic!("the test needs a TCP address");
        };
        format!("{host}:{port}")
    }

    /// A connection beside the store.
    async fn control(&self) -> Client {
        client(&self.config).await
    }

    /// Runs two transactions of which the second has to wait for the first. The first cannot commit
    /// before that, because it needs a table that is locked.
    async fn overlap<A, B>(
        &self,
        table: &str,
        first: impl Future<Output = A> + Send + 'static,
        second: impl Future<Output = B> + Send + 'static,
    ) -> (A, B)
    where
        A: Send + 'static,
        B: Send + 'static,
    {
        let (holder, observer) = (self.control().await, self.control().await);
        let lock = format!("BEGIN; LOCK TABLE byok.{table} IN SHARE MODE");
        holder.batch_execute(&lock).await.unwrap();
        let waiting = async || {
            let sql = "SELECT count(*) FROM pg_stat_activity
                       WHERE datname = current_database() AND wait_event_type = 'Lock'";
            observer.query_one(sql, &[]).await.unwrap().get::<_, i64>(0)
        };
        let first = tokio::spawn(first);
        while waiting().await < 1 {
            assert!(!first.is_finished(), "it never needed {table}");
        }
        let second = tokio::spawn(second);
        while waiting().await < 2 {
            assert!(!second.is_finished(), "it did not wait");
        }
        holder.batch_execute("COMMIT").await.unwrap();
        (first.await.unwrap(), second.await.unwrap())
    }

    /// Lets the second delivery fail.
    async fn stop_second_delivery(&self) -> Client {
        self.open().await;
        let control = self.control().await;
        let sql = "CREATE FUNCTION stop() RETURNS trigger LANGUAGE plpgsql
                   AS $$ BEGIN RAISE 'interrupted delivery'; END $$;
                   CREATE TRIGGER stop_delivery AFTER INSERT ON byok.mailbox
                   FOR EACH ROW WHEN (NEW.seq = 2) EXECUTE FUNCTION stop();";
        control.batch_execute(sql).await.unwrap();
        control
    }
}

async fn resume_deliveries(control: &Client, error: &StoreError) {
    assert!(format!("{error:?}").contains("interrupted delivery"));
    let sql = "DROP TRIGGER stop_delivery ON byok.mailbox";
    control.batch_execute(sql).await.unwrap();
}

macro_rules! contract {
    ($($name:ident: $($check:ident)::+;)+) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        #[ignore = "needs BYOK_POSTGRES_URL"]
        async fn $name() {
            let database = Database::new(stringify!($name)).await;
            contract::$($check)::+(async || database.open().await).await;
        }
    )+};
}

contract! {
    an_offer_and_its_message_commit_together_and_a_replay_writes_nothing: offer_and_replay;
    concurrent_claims_have_one_winner: concurrent_claims;
    a_cancellation_survives_a_reopen_and_a_late_completion: cancellation_survives_reopen;
    a_tenant_cannot_reach_the_attempt_of_another: tenant_isolation;
    a_repeated_request_is_one_run: runs::one_run_per_request;
    the_end_of_an_attempt_starts_one_successor: runs::one_successor;
    readers_of_a_home_wait_only_for_their_own_lane: runs::lanes;
    a_tenant_cannot_reach_the_run_of_another: runs::isolation;
    an_attempt_changes_only_together_with_its_run: runs::no_way_around_the_run;
    rows_of_another_aggregate_join_the_commit_of_a_run: runs::joined_rows;
    a_decision_reads_one_moment: runs::one_moment;
    a_run_needs_an_installation_until_its_commit: runs::registered_until_the_commit;
    a_reader_misses_no_message_of_concurrent_writers: runs::one_stream;
    a_row_is_told_in_its_commit: runs::a_row_with_its_message;
    a_row_is_told_with_checks_and_extra_rows: runs::a_row_with_checks_and_extra_rows;
    a_row_that_was_only_read_is_checked: runs::checked_rows;
    who_listens_to_a_tenant_hears_of_each_change: actions::told_changes;
    a_row_is_found_where_its_last_write_put_it: runs::indexed_rows;
    an_action_and_the_rows_of_its_asker_commit_together: actions::one_commit_with_rows;
    a_text_with_a_nul_byte_is_refused: actions::no_nul;
    due_actions_come_in_order_and_page_by_page: actions::due_in_order;
    due_runs_come_in_order_and_page_by_page: runs::due_in_order;
    a_forgotten_run_still_knows_a_repetition_and_a_late_report: runs::forgotten_runs;
    a_code_and_a_nonce_are_used_once_among_concurrent_writers: devices::single_use;
    a_revocation_ends_all_access_and_waits_until_it_is_finished: devices::revocation_survives_reopen;
}

#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn an_interrupted_delivery_rolls_back_the_whole_decision() {
    let database = Database::new("interrupted").await;
    let control = database.stop_second_delivery().await;
    let resume = async |error| resume_deliveries(&control, &error).await;
    contract::interrupted_delivery(async || database.open().await, resume).await;
}

#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn an_attempt_does_not_end_without_its_successor() {
    let database = Database::new("interrupted_run").await;
    let control = database.stop_second_delivery().await;
    let resume = async |error| resume_deliveries(&control, &error).await;
    contract::runs::interrupted_successor(async || database.open().await, resume).await;
}

#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn an_unknown_schema_is_refused_and_stays_unchanged() {
    let database = Database::new("format").await;
    let control = database.control().await;
    let tables = async || {
        let sql = "SELECT count(*) FROM pg_class WHERE relnamespace = 'byok'::regnamespace";
        control.query_one(sql, &[]).await.unwrap().get::<_, i64>(0)
    };
    let foreign = "CREATE SCHEMA byok; CREATE TABLE byok.other (id BIGINT);";
    control.batch_execute(foreign).await.unwrap();
    let refused = database.connect().await;
    assert!(matches!(refused, Err(StoreError::Foreign)), "{refused:?}");
    assert_eq!(tables().await, 1);

    // Somebody with more rights may have made the schema.
    control
        .batch_execute("DROP TABLE byok.other")
        .await
        .unwrap();
    let (first, second) = tokio::join!(database.connect(), database.connect());
    first.and(second).unwrap();

    let sql = "UPDATE byok.format SET version = 99";
    control.batch_execute(sql).await.unwrap();
    let refused = database.connect().await;
    assert!(
        matches!(refused, Err(StoreError::Format { found: 99, .. })),
        "{refused:?}"
    );
}

/// Sees whether the content of a task gets into the log at any level.
struct Watch;

const CONTENT: &str = "what-the-user-wrote";
static WATCH: Watch = Watch;
static PARAMETERS: AtomicBool = AtomicBool::new(false);
static LEAKED: AtomicBool = AtomicBool::new(false);

impl log::Log for Watch {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        let line = record.args().to_string();
        PARAMETERS.fetch_or(line.contains("with parameters"), Relaxed);
        LEAKED.fetch_or(line.contains(CONTENT), Relaxed);
    }

    fn flush(&self) {}
}

#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn the_content_of_a_task_stays_out_of_the_log() {
    let database = Database::new("log").await;
    let store = database.open().await;
    let (tenant, id) = (contract::tenant("a"), contract::installation());
    contract::register::register(&store, &tenant, &id).await;
    log::set_logger(&WATCH).unwrap();
    log::set_max_level(log::LevelFilter::Trace);
    let submission = contract::runs::submission("r");
    submit(&store, &tenant, submission.clone(), CONTENT.into(), 0)
        .await
        .unwrap();
    let request = store.request(&tenant, &submission.id).await.unwrap();
    assert_eq!(request.unwrap(), CONTENT);
    assert!(PARAMETERS.load(Relaxed) && !LEAKED.load(Relaxed));
}

/// Stands between a store and its database.
struct Proxy {
    url: String,
    /// The next answer to a COMMIT gets lost, together with its connection.
    cut: Arc<AtomicBool>,
    /// While it is set, a new connection stays open and never gets an answer.
    silent: Arc<AtomicBool>,
    /// The connections that got none.
    held: Arc<Mutex<Vec<TcpStream>>>,
}

async fn proxy(database: &Database) -> Proxy {
    let config = &database.config;
    let server = database.address();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut url = "host=127.0.0.1 sslmode=disable".to_owned();
    write!(url, " port={port} dbname={}", config.get_dbname().unwrap()).unwrap();
    if let Some(user) = config.get_user() {
        write!(url, " user='{user}'").unwrap();
    }
    if let Some(password) = config.get_password() {
        write!(url, " password='{}'", String::from_utf8_lossy(password)).unwrap();
    }
    let proxy = Proxy {
        url,
        cut: Arc::default(),
        silent: Arc::default(),
        held: Arc::default(),
    };
    let (cuts, silent, held) = (
        Arc::clone(&proxy.cut),
        Arc::clone(&proxy.silent),
        Arc::clone(&proxy.held),
    );
    tokio::spawn(async move {
        loop {
            let (client, _) = listener.accept().await.unwrap();
            if silent.load(Relaxed) {
                held.lock().await.push(client);
                continue;
            }
            let server = TcpStream::connect(&server).await.unwrap();
            let cut = Arc::clone(&cuts);
            tokio::spawn(async move {
                let (mut from_client, mut to_client) = client.into_split();
                let (mut from_server, mut to_server) = server.into_split();
                let answers =
                    tokio::spawn(
                        async move { tokio::io::copy(&mut from_server, &mut to_client).await },
                    );
                let mut buffer = vec![0; 1 << 16];
                while let Ok(length @ 1..) = from_client.read(&mut buffer).await {
                    let commits = buffer[..length].windows(7).any(|part| part == b"COMMIT\0");
                    if commits && cut.swap(false, Relaxed) {
                        answers.abort();
                        _ = answers.await;
                        to_server.write_all(&buffer[..length]).await.unwrap();
                        // The server ends the session after it carried out what it got.
                        to_server.shutdown().await.unwrap();
                        return;
                    }
                    if to_server.write_all(&buffer[..length]).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    proxy
}

#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn a_lost_answer_to_a_commit_is_not_taken_for_a_failure() {
    let database = Database::new("lost_answer").await;
    let proxy = proxy(&database).await;
    let store = PostgresStore::connect(&proxy.url, NoTls, 1).await.unwrap();
    let (tenant, id) = (contract::tenant("a"), contract::installation());
    contract::register::register(&store, &tenant, &id).await;

    let submission = contract::runs::submission("r");
    proxy.cut.store(true, Relaxed);
    let lost = submit(&store, &tenant, submission.clone(), "".into(), 0).await;
    let uncertain = matches!(lost, Err(RunError::Store(StoreError::Uncertain(_))));
    assert!(uncertain, "{lost:?}");
    let again = submit(&store, &tenant, submission, "".into(), 0).await;
    assert_eq!(again.unwrap(), Applied::Replayed);
}

#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn a_url_must_choose_and_stays_secret() {
    for url in [
        "postgresql+asyncpg://u:SECRET@127.0.0.1/db",
        "u:SECRET@127.0.0.1/db",
        "postgresql://u:SECRET@127.0.0.1/db",
        "postgresql://u:SECRET@127.0.0.1/db?sslmode=prefer",
    ] {
        let error = PostgresStore::connect(url, NoTls, 1).await.unwrap_err();
        let shown = format!("{error} {error:?} {:?}", error.source());
        assert!(shown.contains("the URL of the database"), "{shown}");
        assert!(!shown.contains("SECRET"), "{url}");
    }
}

/// A certificate for `localhost`: a server with it, and a client that trusts only it.
#[expect(deprecated, reason = "the workspace has no other provider yet")]
fn certificate() -> (ServerConfig, MakeRustlsConnect) {
    let made = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
    let certificate = made.cert.der().clone();
    let mut roots = RootCertStore::empty();
    roots.add(certificate.clone()).unwrap();
    let provider = Arc::new(ring::default_provider());
    let client = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let key = made.signing_key.serialize_der().try_into().unwrap();
    let server = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();
    (server, MakeRustlsConnect::new(client))
}

/// Answers to the question for TLS like a server with this certificate, or like one without TLS.
/// Tells how much the client sent after a refusal.
async fn encrypted(database: &Database, tls: Option<ServerConfig>) -> (String, JoinHandle<usize>) {
    let config = &database.config;
    let server = database.address();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let user = config.get_user().unwrap_or("postgres");
    let name = config.get_dbname().unwrap();
    let url = format!(
        "host=localhost hostaddr=127.0.0.1 port={port} dbname={name} user='{user}' \
         password=secret sslmode=require"
    );
    let tls = tls.map(|tls| TlsAcceptor::from(Arc::new(tls)));
    let task = tokio::spawn(async move {
        loop {
            let (mut client, _) = listener.accept().await.unwrap();
            let mut question = [0; 8];
            client.read_exact(&mut question).await.unwrap();
            assert_eq!(question, [0, 0, 0, 8, 4, 210, 22, 47]);
            let Some(tls) = tls.clone() else {
                client.write_all(b"N").await.unwrap();
                let mut rest = Vec::new();
                return client.read_to_end(&mut rest).await.unwrap();
            };
            client.write_all(b"S").await.unwrap();
            let Ok(mut client) = tls.accept(client).await else {
                return 0;
            };
            let mut server = TcpStream::connect(&server).await.unwrap();
            tokio::spawn(async move {
                _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    (url, task)
}

#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn a_required_encryption_checks_the_server() {
    let database = Database::new("tls").await;
    let (server, client) = certificate();
    let (url, _) = encrypted(&database, Some(server)).await;
    let store = PostgresStore::connect(&url, client.clone(), 2).await;
    let (tenant, id) = (contract::tenant("a"), contract::installation());
    contract::register::register(&store.unwrap(), &tenant, &id).await;

    let (other, _) = certificate();
    for tls in [Some(other), None] {
        let (url, server) = encrypted(&database, tls).await;
        let refused = PostgresStore::connect(&url, client.clone(), 2).await;
        assert!(matches!(refused, Err(StoreError::Backend(_))));
        assert_eq!(server.await.unwrap(), 0, "it told a stranger something");
    }
}

/// Submits another run in the same commit.
struct With(Submission);

#[async_trait]
impl Join for With {
    type Refusal = Infallible;

    async fn join(&self, _: &Change) -> Result<Joined, JoinError<Infallible>> {
        Ok(Joined {
            submissions: vec![(self.0.clone(), "".into())],
            ..Joined::default()
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn commits_of_the_same_queues_do_not_wait_for_each_other_in_a_circle() {
    let database = Database::new("circle").await;
    let store = PostgresStore::connect(&database.url, NoTls, 24)
        .await
        .unwrap();
    let (tenant, id) = (contract::tenant("a"), contract::installation());
    contract::register::register(&store, &tenant, &id).await;
    let mut writers = JoinSet::new();
    for number in 0..24 {
        let (store, tenant) = (store.clone(), tenant.clone());
        writers.spawn(async move {
            let run = |agent: usize| {
                let mut submission = contract::runs::submission(&format!("{number}-{agent}"));
                submission.agent = AgentId::new(agent.to_string()).unwrap();
                submission
            };
            let step = Step::Submit(run(number % 2), "".into());
            let with = With(run(1 - number % 2));
            apply(&store, &tenant, step, 0, &with).await.unwrap()
        });
    }
    assert_eq!(writers.join_all().await, [Applied::Committed; 24]);
    drop(store);
    let control = database.control().await;
    alone(&control).await;
    let sql = "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()";
    assert_eq!(
        control.query_one(sql, &[]).await.unwrap().get::<_, i64>(0),
        0
    );
}

/// Waits until all other sessions ended. A session reports its numbers when it ends.
async fn alone(control: &Client) {
    let others = "SELECT count(*) FROM pg_stat_activity
                  WHERE datname = current_database() AND pid <> pg_backend_pid()
                    AND backend_type = 'client backend'";
    while control
        .query_one(others, &[])
        .await
        .unwrap()
        .get::<_, i64>(0)
        > 0
    {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// Counts the rows that some runs read in a store with this many old rows in each table.
async fn rows_read(name: &str, old: u32) -> i64 {
    let database = Database::new(name).await;
    let store = database.open().await;
    let control = database.control().await;
    let (tenant, id) = (contract::tenant("a"), contract::installation());
    contract::register::register(&store, &tenant, &id).await;
    let reads = async || {
        store.open_run(&tenant, &id).await.unwrap();
        store.due(9, None, 10).await.unwrap();
        store.next_wake().await.unwrap();
        store.revocations().await.unwrap();
        store
            .places(&tenant, "area", "name", "group", None, 9)
            .await
            .unwrap();
        store.waking_rows("area", 9, None, 9).await.unwrap();
        store.due_actions(9, None, 9).await.unwrap();
        store.next_action().await.unwrap();
        forget_one(&store).await;
        let run = contract::runs::submission("none").id;
        assert!(store.load_run(&tenant, &run).await.unwrap().is_none());
    };
    // After some calls the connection keeps the plans, which it made for empty tables.
    for _ in 0..8 {
        reads().await;
    }
    let sql = format!(
        "INSERT INTO byok.runs SELECT 'a', 'old-' || n, 'installation-1', 'agent-1', '', NULL, NULL,
                 1000 + n, ''
             FROM generate_series(1, {old}) n;
         INSERT INTO byok.queues SELECT 'a', 'installation-1', 'agent-1', 'old-' || n, 1, 1, NULL
             FROM generate_series(1, {old}) n;
         INSERT INTO byok.attempts SELECT 'a', 'old-' || n, 1, '' FROM generate_series(1, {old}) n;
         INSERT INTO byok.extension_rows SELECT 'a', 'area', 'old-' || n, 1, NULL, ''
             FROM generate_series(1, {old}) n;
         INSERT INTO byok.extension_places SELECT 'a', 'area', 'name', 'old-' || n, 1, 'old-' || n
             FROM generate_series(1, {old}) n;
         INSERT INTO byok.actions SELECT 'a', 'old-' || n, 1, NULL, ''
             FROM generate_series(1, {old}) n;
         INSERT INTO byok.mailbox SELECT 'a', 'old', n, 'old-' || n, '' FROM generate_series(1, {old}) n;
         INSERT INTO byok.devices SELECT 'old-' || n, 'a', 'product', '', '', NULL, NULL
             FROM generate_series(1, {old}) n;
         INSERT INTO byok.tokens SELECT sha256(n::text::bytea), 'old-' || n, 9
             FROM generate_series(1, {old}) n;
         SELECT pg_stat_force_next_flush();"
    );
    control.batch_execute(&sql).await.unwrap();
    control
        .batch_execute("SELECT pg_stat_reset()")
        .await
        .unwrap();
    reads().await;
    contract::runs::lanes(async || store.clone()).await;
    drop(store);
    alone(&control).await;
    let sql = "SELECT ((SELECT sum(seq_tup_read) FROM pg_stat_user_tables)
                     + (SELECT sum(idx_tup_read) FROM pg_stat_user_indexes))::BIGINT";
    control.query_one(sql, &[]).await.unwrap().get(0)
}

/// A run that is submitted, ends and is forgotten.
async fn forget_one(store: &PostgresStore) {
    static NUMBER: AtomicUsize = AtomicUsize::new(0);
    let tenant = contract::tenant("a");
    let id = format!("forgotten-{}", NUMBER.fetch_add(1, Relaxed));
    let submission = contract::runs::submission(&id);
    let run = submission.id.clone();
    submit(store, &tenant, submission, "content".into(), 0)
        .await
        .unwrap();
    let reason = "x".into();
    execute(store, &tenant, &run, Command::Cancel { reason }, 0)
        .await
        .unwrap();
    let ended = store.ended(9, None, 9).await.unwrap();
    assert_eq!(ended.len(), 1);
    let now = Keep::DEFAULT.after(0);
    forget(store, &tenant, &run, Keep::DEFAULT, now)
        .await
        .unwrap();
    assert_eq!(store.request(&tenant, &run).await.unwrap(), None);
}

#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn runs_read_as_many_rows_after_a_long_history() {
    let (few, many) = (rows_read("few", 10).await, rows_read("many", 3000).await);
    assert!(few > 0 && many <= few, "{few} rows, then {many}");
}

#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn a_revocation_waits_for_a_run_that_is_being_submitted() {
    let database = Database::new("revocation").await;
    let store = database.open().await;
    let (tenant, id) = (contract::tenant("a"), contract::installation());
    contract::register::register(&store, &tenant, &id).await;
    let revocation = Revocation {
        tenant: tenant.clone(),
        installation: id.clone(),
        cause: "revoked".into(),
    };
    let (submitting, revoking, owner) = (store.clone(), store.clone(), tenant.clone());
    let submission = contract::runs::submission("r");
    let submitted = async move { submit(&submitting, &owner, submission, "".into(), 0).await };
    let revoked = async move { revoking.revoke(&revocation).await };
    let (submitted, revoked) = database.overlap("mailbox", submitted, revoked).await;
    assert!(submitted.is_ok() && revoked.unwrap());
    // Whoever closes the open runs now sees all that will ever be there.
    assert!(store.open_run(&tenant, &id).await.unwrap().is_some());
}

#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn a_checked_row_stays_as_it_is_until_the_commit() {
    let database = Database::new("checked").await;
    let store = database.open().await;
    let row = |key: &str| RowChange {
        area: "area".into(),
        key: key.into(),
        ..RowChange::default()
    };
    let owner = contract::tenant("a");
    let read = row("read");
    write_rows(&store, &owner, Vec::new(), vec![read])
        .await
        .unwrap();
    let check = RowCheck {
        area: "area".into(),
        key: "read".into(),
        revision: 1,
    };
    let mut derived = row("written");
    let (index, group) = (String::new(), String::new());
    derived.places = vec![Place {
        index,
        group,
        at: 1,
    }];
    let writing = async move { write_rows(&store, &owner, vec![check], vec![derived]).await };
    let other = database.control().await;
    let changing = async move {
        let sql = "UPDATE byok.extension_rows SET revision = 2 WHERE key = 'read'";
        other.execute(sql, &[]).await
    };
    let (written, changed) = database
        .overlap("extension_places", writing, changing)
        .await;
    written.unwrap();
    assert_eq!(changed.unwrap(), 1);
}

#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn concurrent_pairings_follow_each_other() {
    let database = Database::new("pairings").await;
    let store = database.open().await;
    let pairing = async |code: &str, id: &str, machine: Option<&str>, expected: Option<&str>| {
        let code = PairingCode {
            id: code.into(),
            secret: SecretHash([1; 32]),
            tenant: contract::tenant("a"),
            product: "product".into(),
            tries: 5,
            expires_at: 9,
        };
        store.issue_code(code.clone(), 0).await.unwrap();
        let mut hash = [0; 32];
        hash[..id.len()].copy_from_slice(id.as_bytes());
        Enrollment {
            code: code.id,
            secret: code.secret,
            installation: InstallationId::new(id).unwrap(),
            name: "device".into(),
            public_key: id.into(),
            machine: machine.map(Into::into),
            expected: expected.map(Into::into),
            digest: |device| device.installation.to_string(),
            token: AccessToken {
                hash: SecretHash(hash),
                expires_at: 9,
            },
        }
    };
    let enroll = |enrollment| {
        let store = store.clone();
        async move { store.enroll(enrollment, 0).await.unwrap() }
    };
    let machine = Some("machine");
    // Nobody has the machine yet, then both want to replace the same device.
    for (expected, ids) in [(None, ["a", "b"]), (Some("a"), ["c", "d"])] {
        let first = pairing(ids[0], ids[0], machine, expected).await;
        let second = pairing(ids[1], ids[1], machine, expected).await;
        let (first, second) = database
            .overlap("tokens", enroll(first), enroll(second))
            .await;
        assert!(matches!(first, Enrolled::Registered { .. }), "{first:?}");
        let current = Some(ids[0].to_owned());
        assert_eq!(second, Enrolled::Outdated { current });
    }
    let first = pairing("code", "e", None, None).await;
    let second = pairing("code", "f", None, None).await;
    let (first, second) = database
        .overlap("tokens", enroll(first), enroll(second))
        .await;
    assert!(matches!(first, Enrolled::Registered { .. }), "{first:?}");
    assert_eq!(second, Enrolled::CodeRefused);
}

/// The second process of the next test, which starts this binary again. Alone it does nothing.
#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn another_process() {
    let Ok(url) = std::env::var(OTHER_DATABASE) else {
        return;
    };
    let store = PostgresStore::connect(&url, NoTls, 1).await.unwrap();
    let run = std::env::var(OTHER_RUN).unwrap();
    let mut submission = contract::runs::submission(&run);
    // A queue of its own, so that its offer goes out at once.
    submission.agent = AgentId::new(run).unwrap();
    submit(&store, &contract::tenant("a"), submission, "".into(), 0)
        .await
        .unwrap();
}

const OTHER_DATABASE: &str = "BYOK_TEST_OTHER_DATABASE";
const OTHER_RUN: &str = "BYOK_TEST_OTHER_RUN";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn a_listener_hears_another_process_also_after_a_lost_connection() {
    let database = Database::new("news").await;
    let proxy = proxy(&database).await;
    let store = PostgresStore::connect(&proxy.url, NoTls, 1).await.unwrap();
    let (tenant, id) = (contract::tenant("a"), contract::installation());
    contract::register::register(&store, &tenant, &id).await;
    let control = database.control().await;
    let sql = "SELECT pid FROM pg_stat_activity
               WHERE datname = current_database() AND query = 'LISTEN byok'";
    let listener: i32 = control.query_one(sql, &[]).await.unwrap().get(0);
    let submit_elsewhere = |run: &str| {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "another_process"])
            .env(OTHER_DATABASE, &database.url)
            .env(OTHER_RUN, run)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    };
    let heard = async |news: News| {
        let limit = std::time::Duration::from_secs(20);
        tokio::time::timeout(limit, news).await.unwrap();
        let mail = store.deliveries(&tenant, &id, 0, 9).await.unwrap();
        mail.len()
    };

    let news = store.listen(&tenant, &id).await.unwrap();
    submit_elsewhere("first");
    assert_eq!(heard(news).await, 1);

    let news = store.listen(&tenant, &id).await.unwrap();
    let tenant_news = store.listen_tenant(&tenant).await.unwrap();
    proxy.silent.store(true, Relaxed);
    let sql = "SELECT pg_terminate_backend($1)";
    control.execute(sql, &[&listener]).await.unwrap();
    submit_elsewhere("second");
    // The listener has to give up a server that says nothing.
    while proxy.held.lock().await.is_empty() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    // What this process commits meanwhile is told later.
    let (reader, elsewhere) = (database.open().await, contract::tenant("b"));
    let changed = reader.listen_tenant(&elsewhere).await.unwrap();
    let row = RowChange::default();
    write_rows(&store, &elsewhere, vec![], vec![row])
        .await
        .unwrap();
    proxy.silent.store(false, Relaxed);
    assert_eq!(heard(news).await, 2);
    assert_eq!(heard(tenant_news).await, 2);
    contract::actions::told(changed).await;

    // Whatever ended the last wait, the new connection listens now.
    let news = store.listen(&tenant, &id).await.unwrap();
    submit_elsewhere("third");
    assert_eq!(heard(news).await, 3);
}

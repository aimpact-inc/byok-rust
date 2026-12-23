//! Needs a server whose user may create databases, for example a new one on this computer:
//! `BYOK_POSTGRES_URL=postgresql://postgres@127.0.0.1:5433/postgres cargo test --package byok-store
//! --test postgres -- --ignored`. Each test replaces a database whose name starts with `byok_test_`.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

mod contract;

use byok_kernel::{InstallationId, TenantId};
use byok_store::runs::RunStore;
use byok_store::{PostgresStore, StoreError};
use tokio_postgres::{Client, Config, NoTls};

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
        let url = format!("{}/{name}", &server[..end]);
        Self { config, url }
    }

    async fn connect(&self) -> Result<PostgresStore, StoreError> {
        PostgresStore::connect(&self.url, NoTls, 4).await
    }

    async fn open(&self) -> PostgresStore {
        self.connect().await.unwrap()
    }

    /// A connection beside the store.
    async fn control(&self) -> Client {
        client(&self.config).await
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
    no_run_comes_after_a_revocation: runs::no_run_after_a_revocation;
    due_runs_come_in_order_and_page_by_page: runs::due_in_order;
    a_code_and_a_nonce_are_used_once_among_concurrent_writers: devices::single_use;
    a_revocation_ends_all_access_and_waits_until_it_is_finished: devices::revocation_survives_reopen;
    a_machine_has_one_current_device: devices::one_current_device;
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
    (first.unwrap(), second.unwrap());

    let sql = "UPDATE byok.format SET version = 99";
    control.batch_execute(sql).await.unwrap();
    let refused = database.connect().await;
    assert!(
        matches!(refused, Err(StoreError::Format { found: 99, .. })),
        "{refused:?}"
    );
}

/// Counts the rows that some runs read in a store with this many old rows in each table.
async fn rows_read(name: &str, old: u32) -> i64 {
    let database = Database::new(name).await;
    let store = database.open().await;
    let control = database.control().await;
    let sql = format!(
        "INSERT INTO byok.runs SELECT 'a', 'old-' || n, 'installation-1', 'agent-1', '', NULL, NULL, ''
             FROM generate_series(1, {old}) n;
         INSERT INTO byok.queues SELECT 'a', 'installation-1', 'agent-1', 'old-' || n, 1, 1, NULL
             FROM generate_series(1, {old}) n;
         INSERT INTO byok.attempts SELECT 'a', 'old-' || n, 1, '' FROM generate_series(1, {old}) n;
         INSERT INTO byok.mailbox SELECT 'a', 'old', n, '' FROM generate_series(1, {old}) n;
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
    contract::runs::lanes(async || store.clone()).await;
    let (tenant, id) = (TenantId::new("a").unwrap(), "installation-1");
    let id = InstallationId::new(id).unwrap();
    store.open_run(&tenant, &id).await.unwrap();
    store.due(u64::from(u32::MAX), None, 10).await.unwrap();
    store.next_wake().await.unwrap();
    drop(store);
    // A session reports its numbers when it ends.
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
    let sql = "SELECT ((SELECT sum(seq_tup_read) FROM pg_stat_user_tables)
                     + (SELECT sum(idx_tup_read) FROM pg_stat_user_indexes))::BIGINT";
    control.query_one(sql, &[]).await.unwrap().get(0)
}

#[tokio::test]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn runs_read_as_many_rows_after_a_long_history() {
    let (few, many) = (rows_read("few", 10).await, rows_read("many", 3000).await);
    assert!(few > 0 && many <= few, "{few} rows, then {many}");
}

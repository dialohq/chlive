//! The Postgres permissions provider's replication slot, against the stack's Postgres (no
//! ClickHouse or Kafka): it must keep up with the WAL that the database writes elsewhere, which
//! its publication doesn't cover and so never reaches it as changes, and it must come back when
//! its slot is gone.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use chlive_e2e::{enabled, init_tracing};
use chlive_server::security::grants::Grant;
use chlive_server::security::postgres::{PostgresConfig, PostgresProvider};
use chlive_server::security::{Granted, PermissionProvider};
use tokio::sync::watch;
use tokio_postgres::Client;

fn admin_url() -> String {
    std::env::var("CHLIVE_POSTGRES_URL")
        .unwrap_or_else(|_| "postgres://postgres@127.0.0.1:54328/chlive".into())
}

async fn connect() -> Result<Client> {
    let (pg, connection) = tokio_postgres::connect(&admin_url(), tokio_postgres::NoTls)
        .await
        .context("the stack's Postgres (CHLIVE_POSTGRES_URL)")?;
    tokio::spawn(connection);
    Ok(pg)
}

/// A grants table in its own schema and publication, a table of unrelated writes beside it,
/// and a provider following the grants as `user:alice`. Its slot is `slot`.
async fn follow(
    pg: &Client,
    schema: &str,
    slot: &str,
) -> Result<(Arc<PostgresProvider>, watch::Receiver<Granted>)> {
    pg.batch_execute(&format!(
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
           WHERE slot_name = '{slot}' AND NOT active;
         DROP PUBLICATION IF EXISTS {schema};
         DROP SCHEMA IF EXISTS {schema} CASCADE;
         CREATE SCHEMA {schema};
         CREATE TABLE {schema}.session_access (subject text, session_id text, PRIMARY KEY (subject, session_id));
         CREATE TABLE {schema}.unrelated (id int PRIMARY KEY, n bigint, pad text);
         INSERT INTO {schema}.unrelated SELECT i, 0, repeat('x', 200) FROM generate_series(1, 1000) i;
         CREATE PUBLICATION {schema} FOR TABLE {schema}.session_access;
         INSERT INTO {schema}.session_access VALUES ('user:alice', 's1');"
    ))
    .await
    .context("setting up the grants schema")?;
    let config = PostgresConfig {
        url: admin_url(),
        publication: schema.into(),
        slot: slot.into(),
        schema: schema.into(),
    };
    let grant =
        Grant::parse("SELECT session_id FROM session_access WHERE subject = {subject:String}")
            .map_err(anyhow::Error::msg)?;
    let provider = PostgresProvider::start("pg", &config, vec![grant])?;
    let mut granted = provider.watch(0, "user:alice");
    sessions(&mut granted, &["s1"]).await?;
    Ok((provider, granted))
}

/// Waits until alice's sessions are `want`.
async fn sessions(granted: &mut watch::Receiver<Granted>, want: &[&str]) -> Result<()> {
    let want: Vec<String> = want.iter().map(|s| s.to_string()).collect();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Some(v) = granted.borrow_and_update().clone() {
                let mut v = (*v).clone();
                v.sort();
                if v == want {
                    return Ok(());
                }
            }
            granted.changed().await?;
        }
    })
    .await
    .with_context(|| format!("alice's sessions never became {want:?}"))?
}

/// The slot's confirmed flush position, and the server's WAL position, as numbers.
async fn positions(pg: &Client, slot: &str) -> Result<Option<(i64, i64)>> {
    Ok(pg
        .query_opt(
            "SELECT pg_wal_lsn_diff(confirmed_flush_lsn, '0/0')::bigint,
                    pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint
             FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await?
        .map(|r| (r.get(0), r.get(1))))
}

/// About `mb` MB of WAL in `schema.unrelated`, which the publication doesn't cover, and in
/// messages that aren't for it either.
async fn unrelated_writes(pg: &Client, schema: &str, mb: i64) -> Result<()> {
    let start = positions_now(pg).await?;
    while positions_now(pg).await? - start < mb << 20 {
        pg.batch_execute(&format!(
            "UPDATE {schema}.unrelated SET n = n + 1;
             SELECT pg_logical_emit_message(false, 'unrelated', repeat('m', 1000));"
        ))
        .await?;
    }
    Ok(())
}

async fn positions_now(pg: &Client) -> Result<i64> {
    Ok(pg
        .query_one(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint",
            &[],
        )
        .await?
        .get(0))
}

/// Waits until the slot has confirmed everything up to `at`.
async fn confirmed(pg: &Client, slot: &str, at: i64, within: Duration) -> Result<()> {
    let start = Instant::now();
    loop {
        // (none while the provider makes it again)
        let (flushed, current) = positions(pg, slot).await?.unwrap_or((0, 0));
        if flushed >= at {
            return Ok(());
        }
        if start.elapsed() > within {
            bail!(
                "the slot confirmed {} MB less than was written before {at} ({} MB behind the server)",
                (at - flushed) >> 20,
                (current - flushed) >> 20
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Writes elsewhere in the database reach the provider as keepalives only (pgoutput skips
/// transactions without published changes), and its slot must still move past them, or Postgres
/// keeps all their WAL.
#[tokio::test]
async fn the_slot_follows_writes_outside_the_publication() -> Result<()> {
    if !enabled() {
        return Ok(());
    }
    init_tracing();
    let pg = connect().await?;
    let (schema, slot) = ("e2e_slot_unrelated", "chlive_slot_unrelated");
    let (_provider, mut granted) = follow(&pg, schema, slot).await?;

    unrelated_writes(&pg, schema, 64).await?;
    let written = positions_now(&pg).await?;
    // keepalives come whenever the sender is idle, status updates every 10s
    confirmed(&pg, slot, written, Duration::from_secs(45)).await?;

    // and changes to the grants still arrive after it
    pg.execute(
        &format!("INSERT INTO {schema}.session_access VALUES ('user:alice', 's2')"),
        &[],
    )
    .await?;
    sessions(&mut granted, &["s1", "s2"]).await?;
    unrelated_writes(&pg, schema, 16).await?;
    pg.execute(
        &format!("DELETE FROM {schema}.session_access WHERE session_id = 's1'"),
        &[],
    )
    .await?;
    sessions(&mut granted, &["s2"]).await?;
    Ok(())
}

/// A slot dropped under the provider (as `max_slot_wal_keep_size` invalidates one, or an operator
/// drops it): the provider makes it again, reads the grants again, and follows on.
#[tokio::test]
async fn a_lost_slot_is_made_again() -> Result<()> {
    if !enabled() {
        return Ok(());
    }
    init_tracing();
    let pg = connect().await?;
    let (schema, slot) = ("e2e_slot_lost", "chlive_slot_lost");
    let (_provider, mut granted) = follow(&pg, schema, slot).await?;

    // what an invalidated slot does to its sender, then the slot gone
    pg.batch_execute(&format!(
        "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots
           WHERE slot_name = '{slot}';"
    ))
    .await?;
    let start = Instant::now();
    loop {
        let dropped = pg
            .execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
                 WHERE slot_name = $1 AND NOT active",
                &[&slot],
            )
            .await?;
        if dropped > 0 {
            break;
        }
        if start.elapsed() > Duration::from_secs(10) {
            bail!("the slot stayed active");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // changed while there's no slot: only a new read sees it
    pg.execute(
        &format!("INSERT INTO {schema}.session_access VALUES ('user:alice', 's2')"),
        &[],
    )
    .await?;
    sessions(&mut granted, &["s1", "s2"]).await?;
    let (flushed, _) = positions(&pg, slot)
        .await?
        .context("the slot wasn't made again")?;
    unrelated_writes(&pg, schema, 8).await?;
    let written = positions_now(&pg).await?;
    confirmed(&pg, slot, written.max(flushed), Duration::from_secs(45)).await?;
    Ok(())
}

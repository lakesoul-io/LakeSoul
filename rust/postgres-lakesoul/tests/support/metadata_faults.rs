// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Faults injected into the metadata PostgreSQL, shared by the race and
//! publication contracts.
//!
//! - [`MetadataProxy`] sits on one coordinator's metadata connections: it can
//!   withhold a real `COMMIT`'s reply, or hold one statement's `Parse`.
//!   [`ProxiedPeer`] starts a peer coordinator behind one.
//! - [`WriterGate`] installs a trigger on a shared metadata table that holds
//!   the first matching row change on an advisory lock.
//!
//! Both kinds of window are serialized by [`METADATA_FAULTS`].

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result, ensure};
use lakesoul_metadata::{PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY, pg_config_from_env};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};
use tokio_postgres::{Client, Config, config::Host};

use crate::support::Harness;

pub use crate::support::METADATA_FAULTS;

/// `value` as an SQL string literal.
fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Holds one writer at a metadata row change of one table.
///
/// A BEFORE trigger makes the first matching row change wait for an advisory
/// lock that the gate's own connection holds. At a `partition_info` insert,
/// the held writer has its snapshot and its files but has published no
/// version, so the files it wrote can be listed and a peer can commit first;
/// later inserts, such as the peer's, pass. At a `table_name_id` delete, a
/// DROP is held after it locked the table's `table_info` row `FOR UPDATE`.
/// The gate keeps [`METADATA_FAULTS`] from creation until
/// [`WriterGate::remove`], which every path must reach: the trigger is on a
/// shared metadata table.
pub struct WriterGate<'h> {
    h: &'h Harness,
    connection: Client,
    pid: i32,
    fault: String,
    table: &'static str,
    locked: bool,
    _faults: tokio::sync::MutexGuard<'static, ()>,
}

impl<'h> WriterGate<'h> {
    /// Hold the first `partition_info` insert of `table_id`.
    pub async fn hold(h: &'h Harness, table_id: &str) -> Result<Self> {
        Self::install(
            h,
            "partition_info",
            "INSERT",
            &format!("NEW.table_id = {}", literal(table_id)),
            "",
        )
        .await
    }

    /// Hold a CREATE of `namespace.table` at its `table_info` insert, after it
    /// inserted (but did not commit) the table's name and path rows.
    pub async fn hold_create(
        h: &'h Harness,
        namespace: &str,
        table: &str,
    ) -> Result<Self> {
        Self::install(
            h,
            "table_info",
            "INSERT",
            &format!(
                "NEW.table_namespace = {} AND NEW.table_name = {}",
                literal(namespace),
                literal(table)
            ),
            "",
        )
        .await
    }

    /// Hold a DROP of `table_id` at its first cascade delete, after it
    /// locked the table's `table_info` row `FOR UPDATE`.
    pub async fn hold_drop(h: &'h Harness, table_id: &str) -> Result<Self> {
        Self::install(
            h,
            "table_name_id",
            "DELETE",
            &format!("OLD.table_id = {}", literal(table_id)),
            "",
        )
        .await
    }

    /// Hold the first insert of `table_id`'s `partition`, and fail it with
    /// `message` once released.
    pub async fn fail_partition(
        h: &'h Harness,
        table_id: &str,
        partition: &str,
        message: &str,
    ) -> Result<Self> {
        Self::install(
            h,
            "partition_info",
            "INSERT",
            &format!(
                "NEW.table_id = {} AND NEW.partition_desc = {}",
                literal(table_id),
                literal(partition)
            ),
            &format!("RAISE EXCEPTION USING MESSAGE = {};", literal(message)),
        )
        .await
    }

    async fn install(
        h: &'h Harness,
        table: &'static str,
        event: &str,
        condition: &str,
        then: &str,
    ) -> Result<Self> {
        assert!(
            crate::support::in_exclusive_suite(),
            "WriterGate must run inside support::run_exclusive_suite or \
             support::run_exclusive_distributed_insert_suite"
        );
        // Trigger DDL on the shared table must not queue behind another
        // suite's held insert.
        let faults = METADATA_FAULTS.lock().await;
        let connection = h.connect_reference().await?;
        let pid: i32 = connection
            .query_one("SELECT pg_backend_pid()", &[])
            .await?
            .get(0);
        let key = i64::from(pid);
        connection
            .query_one("SELECT pg_advisory_lock($1)", &[&key])
            .await?;
        // Unique even when a stale gate of a cancelled run still exists.
        let fault = format!(
            "writer_gate_{pid}_{}",
            &uuid::Uuid::new_v4().simple().to_string()[..12]
        );
        // The first matching insert takes no version key before it waits, so
        // a peer's insert draws a later sequence value and passes.
        h.reference
            .batch_execute(&format!(
                "
            CREATE SEQUENCE public.{fault};
            CREATE FUNCTION public.{fault}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
                IF {condition} THEN
                    IF nextval('public.{fault}') = 1 THEN
                        PERFORM pg_advisory_xact_lock({key}::bigint);
                        {then}
                    END IF;
                END IF;
                IF TG_OP = 'DELETE' THEN
                    RETURN OLD;
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER {fault} BEFORE {event} ON public.{table}
                FOR EACH ROW EXECUTE FUNCTION public.{fault}();"
            ))
            .await?;
        h.register_metadata_fault(&fault, table);
        Ok(Self {
            h,
            connection,
            pid,
            fault,
            table,
            locked: true,
            _faults: faults,
        })
    }

    /// The trigger, function and sequence name of this gate.
    pub fn name(&self) -> &str {
        &self.fault
    }

    /// Wait until a writer waits on this gate.
    pub async fn held(&self) -> Result<()> {
        self.h.wait_for_metadata_blocker(self.pid).await
    }

    /// The metadata backend waiting on this gate.
    pub async fn held_backend(&self) -> Result<i32> {
        let rows = self
            .h
            .reference
            .query(
                "SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
                &[&self.pid],
            )
            .await?;
        ensure!(
            rows.len() == 1,
            "expected one backend held by gate {}, got {}",
            self.pid,
            rows.len()
        );
        Ok(rows[0].get(0))
    }

    /// Let the held writer continue.
    pub async fn release(&mut self) -> Result<()> {
        if self.locked {
            self.connection
                .query_one("SELECT pg_advisory_unlock($1)", &[&i64::from(self.pid)])
                .await?;
            self.locked = false;
        }
        Ok(())
    }

    /// Release the writer if it is still held, and drop the trigger.
    ///
    /// The trigger is dropped even if the release fails: the gate's own
    /// connection is closed first, which ends its session and its advisory
    /// lock, so the held writer cannot keep the trigger DDL waiting. A drop
    /// that fails leaves the gate registered for teardown.
    pub async fn remove(mut self) -> Result<()> {
        let released = self.release().await;
        let Self {
            h,
            connection,
            fault,
            table,
            _faults,
            ..
        } = self;
        drop(connection);
        let dropped = h
            .reference
            .batch_execute(&format!(
                "DROP TRIGGER {fault} ON public.{table}; \
                 DROP FUNCTION public.{fault}(); DROP SEQUENCE public.{fault};"
            ))
            .await;
        if dropped.is_ok() {
            h.forget_metadata_fault(&fault);
        }
        drop(_faults);
        dropped?;
        released
    }
}

/// A TCP proxy in front of the metadata PostgreSQL for one coordinator.
///
/// It forwards everything unchanged, except for two faults armed one at a
/// time. [`MetadataProxy::drop_next_commit_reply`] forwards a real `COMMIT`
/// but withholds its reply. [`MetadataProxy::hold_statement`] stops the first
/// `Parse` whose SQL contains a given text until it is released.
pub struct MetadataProxy {
    pub addr: SocketAddr,
    faults: Arc<Faults>,
    task: JoinHandle<()>,
}

struct Faults {
    drop_reply: AtomicBool,
    committed: AtomicBool,
    /// Text of the statement to hold, until a `Parse` matches it.
    hold: parking_lot::Mutex<Option<Vec<u8>>>,
    held: tokio::sync::watch::Sender<bool>,
    release: tokio::sync::watch::Sender<bool>,
}

impl Faults {
    /// Whether `body` is the armed statement's `Parse`; disarms on a match.
    fn take_hold(&self, body: &[u8]) -> bool {
        let mut hold = self.hold.lock();
        let matched = hold
            .as_deref()
            .is_some_and(|text| body.windows(text.len()).any(|window| window == text));
        if matched {
            *hold = None;
        }
        matched
    }
}

impl MetadataProxy {
    pub async fn start(config: &Config) -> Result<Self> {
        let [Host::Tcp(host)] = config.get_hosts() else {
            anyhow::bail!("metadata fault test needs one TCP host");
        };
        ensure!(config.get_ports().len() <= 1, "expected one metadata port");
        let port = config.get_ports().first().copied().unwrap_or(5432);
        let host = host.clone();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let addr = listener.local_addr()?;
        let faults = Arc::new(Faults {
            drop_reply: AtomicBool::new(false),
            committed: AtomicBool::new(false),
            hold: parking_lot::Mutex::new(None),
            held: tokio::sync::watch::channel(false).0,
            release: tokio::sync::watch::channel(false).0,
        });
        let task = tokio::spawn({
            let faults = Arc::clone(&faults);
            async move {
                let mut connections = JoinSet::new();
                loop {
                    tokio::select! {
                        next = listener.accept() => {
                            let Ok((client, _)) = next else { break };
                            connections.spawn(forward(client, host.clone(), port,
                                Arc::clone(&faults)));
                        }
                        _ = connections.join_next(), if !connections.is_empty() => {}
                    }
                }
            }
        });
        Ok(Self { addr, faults, task })
    }

    /// Forward the next `COMMIT` but withhold its reply.
    pub fn drop_next_commit_reply(&self) {
        self.faults.drop_reply.store(true, Ordering::SeqCst);
    }

    pub fn saw_commit(&self) -> bool {
        self.faults.committed.load(Ordering::SeqCst)
    }

    /// Hold the first `Parse` whose SQL contains `text` until the returned
    /// hold is released or dropped. Only the connection that sent it waits.
    ///
    /// A held statement can keep metadata locks, such as a publication's
    /// share lock on `table_info`, so the hold takes [`METADATA_FAULTS`]
    /// for its whole window, like a [`WriterGate`].
    pub async fn hold_statement(&self, text: &str) -> StatementHold<'_> {
        assert!(
            crate::support::in_exclusive_suite(),
            "MetadataProxy::hold_statement must run inside \
             support::run_exclusive_suite or \
             support::run_exclusive_distributed_insert_suite"
        );
        let faults = METADATA_FAULTS.lock().await;
        self.faults.held.send_replace(false);
        self.faults.release.send_replace(false);
        *self.faults.hold.lock() = Some(text.as_bytes().to_vec());
        StatementHold {
            proxy: self,
            _faults: faults,
        }
    }
}

impl Drop for MetadataProxy {
    fn drop(&mut self) {
        self.faults.release.send_replace(true);
        self.task.abort();
    }
}

/// A peer coordinator whose metadata connections pass through a
/// [`MetadataProxy`], with two connections to it.
pub struct ProxiedPeer {
    pub proxy: MetadataProxy,
    /// The connection whose statements a test holds.
    pub writer: Client,
    /// Another connection of the same coordinator.
    pub other: Client,
}

impl ProxiedPeer {
    pub async fn start(h: &Harness) -> Result<Self> {
        let config: Config =
            pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?.parse()?;
        let proxy = MetadataProxy::start(&config).await?;
        let (writer, other) = h.connect_peer_pair(Some((proxy.addr, &config))).await?;
        Ok(Self {
            proxy,
            writer,
            other,
        })
    }
}

/// A statement held by a [`MetadataProxy`]; dropping it releases the
/// statement, or disarms the hold if nothing matched.
pub struct StatementHold<'p> {
    proxy: &'p MetadataProxy,
    _faults: tokio::sync::MutexGuard<'static, ()>,
}

impl StatementHold<'_> {
    /// Wait until a connection's `Parse` is held.
    pub async fn held(&self) -> Result<()> {
        let mut held = self.proxy.faults.held.subscribe();
        tokio::time::timeout(
            std::time::Duration::from_secs(8),
            held.wait_for(|held| *held),
        )
        .await
        .context("no statement reached the hold")??;
        Ok(())
    }

    /// Forward the held statement.
    pub fn release(&self) {
        self.proxy.faults.release.send_replace(true);
    }
}

impl Drop for StatementHold<'_> {
    fn drop(&mut self) {
        self.proxy.faults.hold.lock().take();
        self.release();
    }
}

async fn frame_size(reader: &mut (impl AsyncReadExt + Unpin)) -> io::Result<usize> {
    let len = reader.read_u32().await? as usize;
    if !(4..=16 * 1024 * 1024).contains(&len) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid PG frame length",
        ));
    }
    Ok(len - 4)
}

async fn forward(
    mut client: TcpStream,
    server_host: String,
    port: u16,
    faults: Arc<Faults>,
) -> io::Result<()> {
    // tokio-postgres uses NoTls for metadata clients. Forward the startup
    // packet first; all subsequent messages have a one-byte tag.
    let size = frame_size(&mut client).await?;
    let mut body = vec![0; size];
    client.read_exact(&mut body).await?;
    let mut server = TcpStream::connect((server_host.as_str(), port)).await?;
    client.set_nodelay(true)?;
    server.set_nodelay(true)?;
    server.write_u32((size + 4) as u32).await?;
    server.write_all(&body).await?;
    let (mut cr, mut cw) = client.into_split();
    let (mut sr, mut sw) = server.into_split();
    let drop_reply = AtomicBool::new(false);
    tokio::select! {
        result = async {
            loop {
                let tag = cr.read_u8().await?;
                let size = frame_size(&mut cr).await?;
                let mut body = vec![0; size];
                cr.read_exact(&mut body).await?;
                if tag == b'Q' && body.eq_ignore_ascii_case(b"COMMIT\0")
                    && faults.drop_reply.swap(false, Ordering::SeqCst) {
                    drop_reply.store(true, Ordering::SeqCst);
                }
                if tag == b'P' && faults.take_hold(&body) {
                    faults.held.send_replace(true);
                    let mut release = faults.release.subscribe();
                    let _ = release.wait_for(|released| *released).await;
                }
                sw.write_u8(tag).await?;
                sw.write_u32((size + 4) as u32).await?;
                sw.write_all(&body).await?;
            }
        } => result,
        result = async {
            let mut successful_commit = false;
            loop {
                let tag = sr.read_u8().await?;
                let size = frame_size(&mut sr).await?;
                let mut body = vec![0; size];
                sr.read_exact(&mut body).await?;
                if drop_reply.load(Ordering::SeqCst) {
                    // Statement drops can queue Close + Sync before COMMIT.
                    // Their ReadyForQuery(T) is not the commit response.
                    if tag == b'C' && body == b"COMMIT\0" {
                        successful_commit = true;
                        continue;
                    }
                    if tag == b'Z' && body == b"I" {
                        faults.committed.store(successful_commit, Ordering::SeqCst);
                        return Ok(());
                    }
                    if successful_commit {
                        continue;
                    }
                }
                cw.write_u8(tag).await?;
                cw.write_u32((size + 4) as u32).await?;
                cw.write_all(&body).await?;
            }
        } => result,
    }
}

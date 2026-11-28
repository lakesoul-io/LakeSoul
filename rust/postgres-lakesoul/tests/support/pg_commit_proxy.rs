// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Metadata fault helpers shared by the publication contracts: a plain TCP
//! proxy that forwards a real COMMIT but withholds its reply, and the lock
//! that serializes trigger faults on `public.partition_info`.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Result, ensure};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};
use tokio_postgres::{Config, config::Host};

/// Held by every case that creates or drops a trigger on the shared
/// `public.partition_info`, from its `CREATE` through its `DROP`.
///
/// Trigger DDL takes `SHARE ROW EXCLUSIVE` on the table, and PostgreSQL queues
/// every later insert behind a waiting request. A case whose writer holds its
/// partition insert while the test waits on an advisory gate (the gate opens
/// only after a peer insert) would then never see that insert: the peer is
/// queued behind another suite's trigger DDL, which waits for the gated writer.
/// PostgreSQL cannot detect that cycle through the test process, so it ends
/// only in statement timeouts. Holding this lock keeps such windows apart
/// within the contracts binary.
pub static PARTITION_INFO_FAULTS: tokio::sync::Mutex<()> =
    tokio::sync::Mutex::const_new(());

pub struct CommitReplyDropper {
    pub addr: SocketAddr,
    armed: Arc<AtomicBool>,
    committed: Arc<AtomicBool>,
    task: JoinHandle<()>,
}

impl CommitReplyDropper {
    pub async fn start(config: &Config) -> Result<Self> {
        let [Host::Tcp(host)] = config.get_hosts() else {
            anyhow::bail!("metadata fault test needs one TCP host");
        };
        ensure!(config.get_ports().len() <= 1, "expected one metadata port");
        let port = config.get_ports().first().copied().unwrap_or(5432);
        let host = host.clone();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let addr = listener.local_addr()?;
        let armed = Arc::new(AtomicBool::new(false));
        let committed = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn({
            let armed = Arc::clone(&armed);
            let committed = Arc::clone(&committed);
            async move {
                let mut connections = JoinSet::new();
                loop {
                    tokio::select! {
                        next = listener.accept() => {
                            let Ok((client, _)) = next else { break };
                            connections.spawn(forward(client, host.clone(), port,
                                Arc::clone(&armed), Arc::clone(&committed)));
                        }
                        _ = connections.join_next(), if !connections.is_empty() => {}
                    }
                }
            }
        });
        Ok(Self {
            addr,
            armed,
            committed,
            task,
        })
    }

    pub fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    pub fn saw_commit(&self) -> bool {
        self.committed.load(Ordering::SeqCst)
    }
}

impl Drop for CommitReplyDropper {
    fn drop(&mut self) {
        self.task.abort();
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
    armed: Arc<AtomicBool>,
    committed: Arc<AtomicBool>,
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
                    && armed.swap(false, Ordering::SeqCst) {
                    drop_reply.store(true, Ordering::SeqCst);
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
                        committed.store(successful_commit, Ordering::SeqCst);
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

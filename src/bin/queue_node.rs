use anyhow::Result;
use bytes::Bytes;
use clap::Parser;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto as hyper_server_auto;
use object_store::ObjectStore;
use rusqlite::params;
use serde::Deserialize;
use sqlite_edge_dataplane_poc::stage1_dataplane::{checkpoint_truncate, open_tenant_db};
use sqlite_edge_dataplane_poc::stage2_wal_rep::{
    pack_and_upload_snapshot, pack_and_upload_wal_segment, parse_wal_frames, parse_wal_header,
    restore_database, TenantKeyManager, WalFrame,
};
use sqlite_edge_dataplane_poc::stage9_rag_queue::QueueStatusResp;
use sqlite_edge_dataplane_poc::storage::{build_object_store, StorageConfig};
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

#[derive(Parser, Debug)]
struct Args {
    #[arg(long)]
    node_id: u16,
    #[arg(long)]
    mode: String, // "fresh" | "recover"
    #[arg(long)]
    listen: String,
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long)]
    store_prefix: String,
    #[arg(long)]
    s3_endpoint: Option<String>,
    #[arg(long, default_value = "poc-wal")]
    s3_bucket: String,
    #[arg(long, default_value = "us-east-1")]
    s3_region: String,
    #[arg(long, default_value = "minioadmin")]
    s3_access_key: String,
    #[arg(long, default_value = "minioadmin")]
    s3_secret_key: String,
    #[arg(long)]
    local_store: Option<PathBuf>,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[derive(Deserialize)]
struct EnqueueBatchReq {
    total: usize,
    transient_count: usize,
    poison_count: usize,
}

#[derive(Clone)]
struct ClaimedJob {
    id: i64,
    kind: String,
    attempts: i64,
    max_attempts: i64,
}

enum QCmd {
    EnqueueBatch {
        req: EnqueueBatchReq,
        resp: oneshot::Sender<Result<()>>,
    },
    ClaimAndProcessCycle {
        limit: usize,
        resp: oneshot::Sender<Result<Vec<ClaimedJob>>>,
    },
    FinishCycle {
        succeeded: Vec<i64>,
        retried: Vec<(i64, i64, String)>, // (id, backoff_ms, err)
        dead: Vec<(i64, String)>,
        resp: oneshot::Sender<Result<()>>,
    },
    Status {
        resp: oneshot::Sender<Result<QueueStatusResp>>,
    },
}

fn replicate_wal_tail(
    wal_path: &PathBuf,
    wal_cursor: &mut usize,
    prev_cksum: &mut Option<(u32, u32)>,
    last_salts: &mut Option<(u32, u32, u32)>,
    next_seq: &mut u64,
) -> Result<Option<(u64, u32, u32, Vec<WalFrame>)>> {
    let wal_bytes = std::fs::read(wal_path)?;
    if wal_bytes.len() < 32 {
        return Ok(None);
    }
    let hdr = parse_wal_header(&wal_bytes)?;
    let salts = (hdr.salt1, hdr.salt2, hdr.checkpoint_seq);
    if *last_salts != Some(salts) {
        *wal_cursor = 0;
        *prev_cksum = None;
        *last_salts = Some(salts);
    }
    let parsed = parse_wal_frames(&wal_bytes, *wal_cursor, *prev_cksum)?;
    if parsed.committed_txs.is_empty() {
        return Ok(None);
    }
    let final_db_size = parsed
        .committed_txs
        .last()
        .map(|t| t.commit_db_size)
        .unwrap_or(0);
    let owned_frames: Vec<WalFrame> = parsed
        .committed_txs
        .iter()
        .flat_map(|t| t.frames.iter().cloned())
        .collect();
    let seq = *next_seq;
    *wal_cursor = parsed.next_committed_frame;
    *prev_cksum = Some(parsed.last_committed_cksum);
    *next_seq += 1;
    Ok(Some((seq, parsed.header.page_size, final_db_size, owned_frames)))
}

async fn flush_wal_to_s3(
    store: &Arc<dyn ObjectStore>,
    keys: &Arc<TenantKeyManager>,
    prefix: &str,
    tenant_id: u32,
    gen_id: u32,
    wal_replicated: &Arc<AtomicU64>,
    payload_opt: Option<(u64, u32, u32, Vec<WalFrame>)>,
) -> Result<()> {
    if let Some((seq, page_size, final_db_size, frames)) = payload_opt {
        let refs: Vec<&WalFrame> = frames.iter().collect();
        pack_and_upload_wal_segment(
            store,
            keys,
            prefix,
            tenant_id,
            gen_id,
            seq,
            page_size,
            final_db_size,
            &refs,
        )
        .await?;
        wal_replicated.fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    std::fs::create_dir_all(&args.data_dir)?;

    let storage_cfg = if let Some(ep) = args.s3_endpoint {
        StorageConfig::S3 {
            endpoint: ep,
            bucket: args.s3_bucket,
            region: args.s3_region,
            access_key: args.s3_access_key,
            secret_key: args.s3_secret_key,
        }
    } else if let Some(local) = args.local_store {
        StorageConfig::LocalFs(local)
    } else {
        StorageConfig::from_env_or_local(PathBuf::from("/tmp/poc_s3_fallback"))
    };

    let (store, _) = build_object_store(&storage_cfg).await?;
    let keys = Arc::new(TenantKeyManager::from_seed("stage9-queue-shared-kek"));
    let tenant_id = 777u32;
    let db_path = args.data_dir.join("queue.db");
    let wal_path = PathBuf::from(format!("{}-wal", db_path.display()));
    let wal_replicated = Arc::new(AtomicU64::new(0));
    let leases_reclaimed = Arc::new(AtomicI64::new(0));

    let (conn, gen_id, init_next_seq) = if args.mode == "recover" {
        let r_stats =
            restore_database(&store, &keys, &args.store_prefix, tenant_id, &db_path).await?;
        let new_gen = r_stats.highest_generation_id + 1;
        let fence_seq = r_stats.highest_seq + 1;
        // Upload fence barrier segment via PutMode::Create
        pack_and_upload_wal_segment(
            &store,
            &keys,
            &args.store_prefix,
            tenant_id,
            new_gen,
            fence_seq,
            4096,
            0,
            &[],
        )
        .await?;
        let mut c = open_tenant_db(&db_path)?;
        // Reclaim all in-flight leases that were active when Node A died
        let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let reclaimed = tx.execute(
            "UPDATE job_queue SET status = 'pending', lease_exp_ms = 0 WHERE status = 'leased'",
            [],
        )? as i64;
        tx.commit()?;
        leases_reclaimed.store(reclaimed, Ordering::Relaxed);
        (c, new_gen, fence_seq + 1)
    } else {
        let c = open_tenant_db(&db_path)?;
        c.execute_batch(
            "CREATE TABLE IF NOT EXISTS job_queue (
                id INTEGER PRIMARY KEY,
                payload TEXT NOT NULL,
                kind TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 3,
                available_at_ms INTEGER NOT NULL,
                lease_exp_ms INTEGER NOT NULL DEFAULT 0,
                completed_count INTEGER NOT NULL DEFAULT 0,
                last_error TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_jq_ready ON job_queue(status, available_at_ms);",
        )?;
        let _ = checkpoint_truncate(&c)?;
        drop(c);
        let snap_bytes = std::fs::read(&db_path)?;
        pack_and_upload_snapshot(
            &store,
            &keys,
            &args.store_prefix,
            tenant_id,
            1,
            &snap_bytes,
        )
        .await?;
        let c = open_tenant_db(&db_path)?;
        (c, 1u32, 1u64)
    };

    let (actor_tx, mut actor_rx) = mpsc::channel::<QCmd>(512);
    let actor_store = Arc::clone(&store);
    let actor_keys = Arc::clone(&keys);
    let actor_prefix = args.store_prefix.clone();
    let actor_wal_rep = Arc::clone(&wal_replicated);
    let actor_reclaimed = Arc::clone(&leases_reclaimed);
    let actor_wal_path = wal_path.clone();

    tokio::spawn(async move {
        let mut conn_opt = Some(conn);
        let mut wal_cursor = 0usize;
        let mut prev_cksum: Option<(u32, u32)> = None;
        let mut last_salts: Option<(u32, u32, u32)> = None;
        let mut next_seq = init_next_seq;

        // If recovery mode reclaimed leases on startup, ship that WAL segment to S3 immediately
        if args.mode == "recover" && actor_wal_path.exists() {
            if let Ok(Some(seg)) = replicate_wal_tail(
                &actor_wal_path,
                &mut wal_cursor,
                &mut prev_cksum,
                &mut last_salts,
                &mut next_seq,
            ) {
                let _ = flush_wal_to_s3(
                    &actor_store,
                    &actor_keys,
                    &actor_prefix,
                    tenant_id,
                    gen_id,
                    &actor_wal_rep,
                    Some(seg),
                )
                .await;
            }
        }

        while let Some(cmd) = actor_rx.recv().await {
            match cmd {
                QCmd::EnqueueBatch { req, resp } => {
                    let mut c = conn_opt.take().unwrap();
                    let wp = actor_wal_path.clone();
                    let (c_back, res) = tokio::task::spawn_blocking(move || {
                        let r = (|| -> Result<Option<(u64, u32, u32, Vec<WalFrame>)>> {
                            let now = now_ms();
                            let tx = c.transaction_with_behavior(
                                rusqlite::TransactionBehavior::Immediate,
                            )?;
                            {
                                let mut stmt = tx.prepare_cached(
                                    "INSERT INTO job_queue (id, payload, kind, status, attempts, max_attempts, available_at_ms)
                                     VALUES (?1, ?2, ?3, 'pending', 0, 3, ?4)",
                                )?;
                                for id in 1..=req.total {
                                    let kind = if id <= req.poison_count {
                                        "poison"
                                    } else if id <= req.poison_count + req.transient_count {
                                        "transient2"
                                    } else {
                                        "normal"
                                    };
                                    stmt.execute(params![
                                        id as i64,
                                        format!("job-payload-{id:05}"),
                                        kind,
                                        now
                                    ])?;
                                }
                            }
                            tx.commit()?;
                            Ok(None)
                        })();
                        (c, r.map(|_| wp))
                    })
                    .await
                    .unwrap();
                    conn_opt = Some(c_back);

                    let out = match res {
                        Ok(wp) => match replicate_wal_tail(
                            &wp,
                            &mut wal_cursor,
                            &mut prev_cksum,
                            &mut last_salts,
                            &mut next_seq,
                        ) {
                            Ok(seg) => {
                                flush_wal_to_s3(
                                    &actor_store,
                                    &actor_keys,
                                    &actor_prefix,
                                    tenant_id,
                                    gen_id,
                                    &actor_wal_rep,
                                    seg,
                                )
                                .await
                            }
                            Err(e) => Err(e),
                        },
                        Err(e) => Err(e),
                    };
                    let _ = resp.send(out);
                }
                QCmd::ClaimAndProcessCycle { limit, resp } => {
                    let mut c = conn_opt.take().unwrap();
                    let (c_back, res) = tokio::task::spawn_blocking(move || {
                        let r = (|| -> Result<Vec<ClaimedJob>> {
                            let now = now_ms();
                            let tx = c.transaction_with_behavior(
                                rusqlite::TransactionBehavior::Immediate,
                            )?;
                            // Also reclaim any expired leases before claiming
                            tx.execute(
                                "UPDATE job_queue SET status = 'pending', lease_exp_ms = 0
                                 WHERE status = 'leased' AND lease_exp_ms < ?1",
                                params![now],
                            )?;
                            let mut jobs = Vec::new();
                            {
                                let mut sel = tx.prepare_cached(
                                    "SELECT id, kind, attempts, max_attempts
                                     FROM job_queue
                                     WHERE status = 'pending' AND available_at_ms <= ?1
                                     ORDER BY id ASC
                                     LIMIT ?2",
                                )?;
                                let rows = sel.query_map(params![now, limit as i64], |row| {
                                    Ok(ClaimedJob {
                                        id: row.get(0)?,
                                        kind: row.get(1)?,
                                        attempts: row.get(2)?,
                                        max_attempts: row.get(3)?,
                                    })
                                })?;
                                for row in rows {
                                    jobs.push(row?);
                                }
                            }
                            if !jobs.is_empty() {
                                let lease_exp = now + 5_000;
                                let mut upd = tx.prepare_cached(
                                    "UPDATE job_queue SET status = 'leased', attempts = attempts + 1, lease_exp_ms = ?1
                                     WHERE id = ?2 AND status = 'pending'",
                                )?;
                                for j in &mut jobs {
                                    upd.execute(params![lease_exp, j.id])?;
                                    j.attempts += 1;
                                }
                            }
                            tx.commit()?;
                            Ok(jobs)
                        })();
                        (c, r)
                    })
                    .await
                    .unwrap();
                    conn_opt = Some(c_back);

                    let out = match res {
                        Ok(jobs) => {
                            if !jobs.is_empty() {
                                match replicate_wal_tail(
                                    &actor_wal_path,
                                    &mut wal_cursor,
                                    &mut prev_cksum,
                                    &mut last_salts,
                                    &mut next_seq,
                                ) {
                                    Ok(seg) => flush_wal_to_s3(
                                        &actor_store,
                                        &actor_keys,
                                        &actor_prefix,
                                        tenant_id,
                                        gen_id,
                                        &actor_wal_rep,
                                        seg,
                                    )
                                    .await
                                    .map(|_| jobs),
                                    Err(e) => Err(e),
                                }
                            } else {
                                Ok(jobs)
                            }
                        }
                        Err(e) => Err(e),
                    };
                    let _ = resp.send(out);
                }
                QCmd::FinishCycle {
                    succeeded,
                    retried,
                    dead,
                    resp,
                } => {
                    let mut c = conn_opt.take().unwrap();
                    let (c_back, res) = tokio::task::spawn_blocking(move || {
                        let r = (|| -> Result<bool> {
                            if succeeded.is_empty() && retried.is_empty() && dead.is_empty() {
                                return Ok(false);
                            }
                            let now = now_ms();
                            let tx = c.transaction_with_behavior(
                                rusqlite::TransactionBehavior::Immediate,
                            )?;
                            if !succeeded.is_empty() {
                                let mut stmt = tx.prepare_cached(
                                    "UPDATE job_queue
                                     SET status = 'completed', lease_exp_ms = 0, completed_count = completed_count + 1
                                     WHERE id = ?1 AND status = 'leased'",
                                )?;
                                for id in &succeeded {
                                    stmt.execute(params![id])?;
                                }
                            }
                            if !retried.is_empty() {
                                let mut stmt = tx.prepare_cached(
                                    "UPDATE job_queue
                                     SET status = 'pending', lease_exp_ms = 0, available_at_ms = ?1, last_error = ?2
                                     WHERE id = ?3 AND status = 'leased'",
                                )?;
                                for (id, backoff_ms, err) in &retried {
                                    stmt.execute(params![now + backoff_ms, err, id])?;
                                }
                            }
                            if !dead.is_empty() {
                                let mut stmt = tx.prepare_cached(
                                    "UPDATE job_queue
                                     SET status = 'dead_letter', lease_exp_ms = 0, last_error = ?1
                                     WHERE id = ?2 AND status = 'leased'",
                                )?;
                                for (id, err) in &dead {
                                    stmt.execute(params![err, id])?;
                                }
                            }
                            tx.commit()?;
                            Ok(true)
                        })();
                        (c, r)
                    })
                    .await
                    .unwrap();
                    conn_opt = Some(c_back);

                    let out = match res {
                        Ok(true) => match replicate_wal_tail(
                            &actor_wal_path,
                            &mut wal_cursor,
                            &mut prev_cksum,
                            &mut last_salts,
                            &mut next_seq,
                        ) {
                            Ok(seg) => flush_wal_to_s3(
                                &actor_store,
                                &actor_keys,
                                &actor_prefix,
                                tenant_id,
                                gen_id,
                                &actor_wal_rep,
                                seg,
                            )
                            .await,
                            Err(e) => Err(e),
                        },
                        Ok(false) => Ok(()),
                        Err(e) => Err(e),
                    };
                    let _ = resp.send(out);
                }
                QCmd::Status { resp } => {
                    let c = conn_opt.take().unwrap();
                    let wrep = actor_wal_rep.load(Ordering::Relaxed);
                    let recl = actor_reclaimed.load(Ordering::Relaxed);
                    let nid = args.node_id;
                    let (c_back, res) = tokio::task::spawn_blocking(move || {
                        let r = (|| -> Result<QueueStatusResp> {
                            let ic: String =
                                c.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
                            let total_jobs: i64 =
                                c.query_row("SELECT COUNT(*) FROM job_queue", [], |r| r.get(0))?;
                            let pending: i64 = c.query_row(
                                "SELECT COUNT(*) FROM job_queue WHERE status = 'pending'",
                                [],
                                |r| r.get(0),
                            )?;
                            let leased: i64 = c.query_row(
                                "SELECT COUNT(*) FROM job_queue WHERE status = 'leased'",
                                [],
                                |r| r.get(0),
                            )?;
                            let completed: i64 = c.query_row(
                                "SELECT COUNT(*) FROM job_queue WHERE status = 'completed'",
                                [],
                                |r| r.get(0),
                            )?;
                            let dead_letter: i64 = c.query_row(
                                "SELECT COUNT(*) FROM job_queue WHERE status = 'dead_letter'",
                                [],
                                |r| r.get(0),
                            )?;
                            let sum_completed_count: i64 = c.query_row(
                                "SELECT COALESCE(SUM(completed_count), 0) FROM job_queue",
                                [],
                                |r| r.get(0),
                            )?;
                            let max_completed_count: i64 = c.query_row(
                                "SELECT COALESCE(MAX(completed_count), 0) FROM job_queue",
                                [],
                                |r| r.get(0),
                            )?;
                            let backoff_retries_executed: i64 = c.query_row(
                                "SELECT COALESCE(SUM(CASE WHEN attempts > 1 THEN attempts - 1 ELSE 0 END), 0) FROM job_queue",
                                [],
                                |r| r.get(0),
                            )?;
                            Ok(QueueStatusResp {
                                node_id: nid,
                                total_jobs,
                                pending,
                                leased,
                                completed,
                                dead_letter,
                                sum_completed_count,
                                max_completed_count,
                                backoff_retries_executed,
                                leases_reclaimed: recl,
                                integrity_check: ic,
                                wal_segments_replicated: wrep,
                            })
                        })();
                        (c, r)
                    })
                    .await
                    .unwrap();
                    conn_opt = Some(c_back);
                    let _ = resp.send(res);
                }
            }
        }
    });

    let workers_started = Arc::new(AtomicBool::new(false));
    let listener = TcpListener::bind(&args.listen).await?;

    loop {
        let (stream, _) = listener.accept().await?;
        let qtx = actor_tx.clone();
        let ws = Arc::clone(&workers_started);
        tokio::spawn(async move {
            let svc = service_fn(move |req: Request<Incoming>| {
                let qtx = qtx.clone();
                let ws = Arc::clone(&ws);
                async move {
                    let method = req.method().clone();
                    let path = req.uri().path().to_string();
                    let body = req
                        .into_body()
                        .collect()
                        .await
                        .map(|b| b.to_bytes())
                        .unwrap_or_default();

                    let resp = match (method.as_str(), path.as_str()) {
                        ("GET", "/health") => Response::new(Full::new(Bytes::from_static(b"ok"))),
                        ("POST", "/enqueue_batch") => {
                            let ereq: EnqueueBatchReq = serde_json::from_slice(&body).unwrap();
                            let (rtx, rrx) = oneshot::channel();
                            let _ = qtx
                                .send(QCmd::EnqueueBatch {
                                    req: ereq,
                                    resp: rtx,
                                })
                                .await;
                            match rrx.await {
                                Ok(Ok(())) => Response::new(Full::new(Bytes::from_static(b"ok"))),
                                Ok(Err(e)) => Response::builder()
                                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                                    .body(Full::new(Bytes::from(e.to_string())))
                                    .unwrap(),
                                Err(_) => Response::builder()
                                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                                    .body(Full::new(Bytes::from_static(b"actor dropped")))
                                    .unwrap(),
                            }
                        }
                        ("POST", "/start_workers") => {
                            if !ws.swap(true, Ordering::SeqCst) {
                                let wtx = qtx.clone();
                                tokio::spawn(async move {
                                    loop {
                                        let (rtx, rrx) = oneshot::channel();
                                        if wtx
                                            .send(QCmd::ClaimAndProcessCycle {
                                                limit: 128,
                                                resp: rtx,
                                            })
                                            .await
                                            .is_err()
                                        {
                                            break;
                                        }
                                        let jobs = match rrx.await {
                                            Ok(Ok(j)) => j,
                                            _ => break,
                                        };
                                        if jobs.is_empty() {
                                            tokio::time::sleep(Duration::from_millis(8)).await;
                                            continue;
                                        }
                                        // Simulate tiny in-flight execution window (creates real leased window!)
                                        tokio::time::sleep(Duration::from_millis(3)).await;

                                        let mut succeeded = Vec::new();
                                        let mut retried = Vec::new();
                                        let mut dead = Vec::new();
                                        for j in jobs {
                                            let should_fail = match j.kind.as_str() {
                                                "poison" => true,
                                                "transient2" => j.attempts < 3,
                                                _ => false,
                                            };
                                            if !should_fail {
                                                succeeded.push(j.id);
                                            } else if j.attempts >= j.max_attempts {
                                                dead.push((j.id, "max_attempts_exhausted".into()));
                                            } else {
                                                let backoff_ms =
                                                    10i64 * (1i64 << (j.attempts - 1).min(4));
                                                retried.push((
                                                    j.id,
                                                    backoff_ms,
                                                    format!("transient_err_attempt_{}", j.attempts),
                                                ));
                                            }
                                        }

                                        let (ftx, frx) = oneshot::channel();
                                        if wtx
                                            .send(QCmd::FinishCycle {
                                                succeeded,
                                                retried,
                                                dead,
                                                resp: ftx,
                                            })
                                            .await
                                            .is_err()
                                        {
                                            break;
                                        }
                                        let _ = frx.await;
                                    }
                                });
                            }
                            Response::new(Full::new(Bytes::from_static(b"started")))
                        }
                        ("GET", "/status") => {
                            let (rtx, rrx) = oneshot::channel();
                            let _ = qtx.send(QCmd::Status { resp: rtx }).await;
                            match rrx.await {
                                Ok(Ok(st)) => {
                                    let json = serde_json::to_vec(&st).unwrap();
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(json)))
                                        .unwrap()
                                }
                                Ok(Err(e)) => Response::builder()
                                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                                    .body(Full::new(Bytes::from(e.to_string())))
                                    .unwrap(),
                                Err(_) => Response::builder()
                                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                                    .body(Full::new(Bytes::from_static(b"actor dropped")))
                                    .unwrap(),
                            }
                        }
                        _ => Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Full::new(Bytes::from_static(b"not found")))
                            .unwrap(),
                    };
                    Ok::<_, Infallible>(resp)
                }
            });
            let _ = hyper_server_auto::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(stream), svc)
                .await;
        });
    }
}

use anyhow::{anyhow, Result};
use bytes::Bytes;
use clap::Parser;
use futures::future::join_all;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto as hyper_server_auto;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, PutMode, PutPayload};
use rusqlite::{Connection, OpenFlags};
use sqlite_edge_dataplane_poc::stage1_dataplane::{
    checkpoint_truncate, commit_kv_batch, open_tenant_db,
};
use sqlite_edge_dataplane_poc::stage2_wal_rep::{
    pack_and_upload_snapshot, pack_and_upload_wal_segment, parse_wal_frames, parse_wal_header,
    restore_database, TenantKeyManager, WalFrame,
};
use sqlite_edge_dataplane_poc::stage4_failover::{
    AdoptReq, AdoptResp, AuditResp, AuditTenant, HeartbeatReq, WriteReq, WriteResp,
};
use sqlite_edge_dataplane_poc::storage::{build_object_store, StorageConfig};
use std::collections::HashMap;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

#[derive(Parser, Debug)]
struct Args {
    #[arg(long)]
    node_id: u16,
    #[arg(long)]
    listen: String,
    #[arg(long)]
    cp_url: String,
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

enum ActorCmd {
    Write {
        key: String,
        value: String,
        resp: oneshot::Sender<std::result::Result<u64, ActorErr>>,
    },
    Audit {
        resp: oneshot::Sender<Result<AuditTenant>>,
    },
}

enum ActorErr {
    NotOwner,
    Internal(String),
}

#[derive(Clone)]
enum TenantSlot {
    Restoring,
    Active {
        generation_id: u32,
        tx: mpsc::Sender<ActorCmd>,
    },
}

#[derive(Clone)]
struct AppCtx {
    node_id: u16,
    data_dir: PathBuf,
    store_prefix: String,
    store: Arc<dyn ObjectStore>,
    keys: Arc<TenantKeyManager>,
    slots: Arc<RwLock<HashMap<u32, TenantSlot>>>,
}

fn spawn_tenant_actor(
    tenant_id: u32,
    generation_id: u32,
    conn: Connection,
    db_path: PathBuf,
    store: Arc<dyn ObjectStore>,
    keys: Arc<TenantKeyManager>,
    store_prefix: String,
    initial_next_seq: u64,
    slots: Arc<RwLock<HashMap<u32, TenantSlot>>>,
) -> mpsc::Sender<ActorCmd> {
    let (tx, mut rx) = mpsc::channel::<ActorCmd>(2048);
    let wal_path = PathBuf::from(format!("{}-wal", db_path.display()));

    tokio::spawn(async move {
        let mut conn_opt = Some(conn);
        let mut wal_cursor = 0usize;
        let mut prev_cksum: Option<(u32, u32)> = None;
        let mut last_salts: Option<(u32, u32, u32)> = None;
        let mut next_seq = initial_next_seq;
        let mut fenced = false;

        while let Some(first) = rx.recv().await {
            let mut write_cmds = Vec::new();
            let mut audit_cmds = Vec::new();
            match first {
                ActorCmd::Write { key, value, resp } => write_cmds.push((key, value, resp)),
                ActorCmd::Audit { resp } => audit_cmds.push(resp),
            }

            if audit_cmds.is_empty() {
                let deadline = tokio::time::Instant::now() + Duration::from_millis(2);
                while write_cmds.len() < 64 {
                    tokio::select! {
                        biased;
                        maybe = rx.recv() => {
                            match maybe {
                                Some(ActorCmd::Write { key, value, resp }) => {
                                    write_cmds.push((key, value, resp));
                                }
                                Some(ActorCmd::Audit { resp }) => {
                                    audit_cmds.push(resp);
                                    break;
                                }
                                None => break,
                            }
                        }
                        _ = tokio::time::sleep_until(deadline) => break,
                    }
                }
            }

            if !write_cmds.is_empty() {
                if fenced {
                    for (_, _, r) in write_cmds {
                        let _ = r.send(Err(ActorErr::NotOwner));
                    }
                } else {
                    let mut pairs = Vec::with_capacity(write_cmds.len());
                    let mut resps = Vec::with_capacity(write_cmds.len());
                    for (k, v, r) in write_cmds {
                        pairs.push((k, v.into_bytes()));
                        resps.push(r);
                    }

                    let mut c = conn_opt.take().expect("conn present");
                    let wp = wal_path.clone();
                    let (c_back, res_wal) = tokio::task::spawn_blocking(move || {
                        let res = (|| -> Result<Vec<u8>> {
                            commit_kv_batch(&mut c, &pairs)?;
                            let wal_bytes = std::fs::read(&wp)?;
                            Ok(wal_bytes)
                        })();
                        (c, res)
                    })
                    .await
                    .expect("spawn_blocking commit");
                    conn_opt = Some(c_back);

                    match res_wal {
                        Err(e) => {
                            let msg = e.to_string();
                            for r in resps {
                                let _ = r.send(Err(ActorErr::Internal(msg.clone())));
                            }
                        }
                        Ok(wal_bytes) => {
                            let hdr = match parse_wal_header(&wal_bytes) {
                                Ok(h) => h,
                                Err(e) => {
                                    let msg = e.to_string();
                                    for r in resps {
                                        let _ = r.send(Err(ActorErr::Internal(msg.clone())));
                                    }
                                    continue;
                                }
                            };
                            let salts = (hdr.salt1, hdr.salt2, hdr.checkpoint_seq);
                            if last_salts != Some(salts) {
                                wal_cursor = 0;
                                prev_cksum = None;
                                last_salts = Some(salts);
                            }

                            let parsed = match parse_wal_frames(&wal_bytes, wal_cursor, prev_cksum) {
                                Ok(p) => p,
                                Err(e) => {
                                    let msg = e.to_string();
                                    for r in resps {
                                        let _ = r.send(Err(ActorErr::Internal(msg.clone())));
                                    }
                                    continue;
                                }
                            };

                            if !parsed.committed_txs.is_empty() {
                                let final_db_size = parsed
                                    .committed_txs
                                    .last()
                                    .map(|t| t.commit_db_size)
                                    .unwrap_or(0);
                                let frame_refs: Vec<&WalFrame> = parsed
                                    .committed_txs
                                    .iter()
                                    .flat_map(|t| t.frames.iter())
                                    .collect();
                                let seq_used = next_seq;
                                match pack_and_upload_wal_segment(
                                    &store,
                                    &keys,
                                    &store_prefix,
                                    tenant_id,
                                    generation_id,
                                    seq_used,
                                    parsed.header.page_size,
                                    final_db_size,
                                    &frame_refs,
                                )
                                .await
                                {
                                    Ok(_) => {
                                        wal_cursor = parsed.next_committed_frame;
                                        prev_cksum = Some(parsed.last_committed_cksum);
                                        next_seq += 1;
                                        for r in resps {
                                            let _ = r.send(Ok(seq_used));
                                        }
                                    }
                                    Err(e) => {
                                        let msg = e.to_string();
                                        if msg.contains("AlreadyExists") || msg.contains("412") {
                                            fenced = true;
                                            slots.write().unwrap().remove(&tenant_id);
                                            for r in resps {
                                                let _ = r.send(Err(ActorErr::NotOwner));
                                            }
                                        } else {
                                            for r in resps {
                                                let _ = r.send(Err(ActorErr::Internal(msg.clone())));
                                            }
                                        }
                                    }
                                }
                            } else {
                                for r in resps {
                                    let _ = r.send(Ok(next_seq.saturating_sub(1)));
                                }
                            }
                        }
                    }
                }
            }

            for a_resp in audit_cmds {
                let c = conn_opt.take().expect("conn present");
                let (c_back, res_audit) = tokio::task::spawn_blocking(move || {
                    let res = (|| -> Result<AuditTenant> {
                        let ic: String =
                            c.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
                        let mut stmt = c.prepare("SELECT k, v FROM kv")?;
                        let rows_iter = stmt.query_map([], |row| {
                            let k: String = row.get(0)?;
                            let v_bytes: Vec<u8> = row.get(1)?;
                            Ok((k, String::from_utf8_lossy(&v_bytes).to_string()))
                        })?;
                        let mut rows = Vec::new();
                        for item in rows_iter {
                            rows.push(item?);
                        }
                        Ok(AuditTenant {
                            tenant_id,
                            generation_id,
                            integrity_check: ic,
                            rows,
                        })
                    })();
                    (c, res)
                })
                .await
                .expect("spawn_blocking audit");
                conn_opt = Some(c_back);
                let _ = a_resp.send(res_audit);
            }
        }
    });
    tx
}

async fn init_initial_tenants(ctx: &AppCtx) -> Result<()> {
    let range = if ctx.node_id == 1 { 0..10u32 } else { 10..20u32 };
    for tid in range {
        let db_path = ctx.data_dir.join(format!("tenant_{tid:06}.db"));
        let conn = open_tenant_db(&db_path)?;
        conn.execute(
            "INSERT OR REPLACE INTO kv (k, v) VALUES (?1, ?2)",
            rusqlite::params![format!("init-{tid}"), b"seed".as_slice()],
        )?;
        let _ = checkpoint_truncate(&conn)?;
        drop(conn);

        let snap_bytes = std::fs::read(&db_path)?;
        pack_and_upload_snapshot(
            &ctx.store,
            &ctx.keys,
            &ctx.store_prefix,
            tid,
            1,
            &snap_bytes,
        )
        .await?;

        let conn = open_tenant_db(&db_path)?;
        let tx = spawn_tenant_actor(
            tid,
            1,
            conn,
            db_path,
            Arc::clone(&ctx.store),
            Arc::clone(&ctx.keys),
            ctx.store_prefix.clone(),
            1,
            Arc::clone(&ctx.slots),
        );
        ctx.slots.write().unwrap().insert(
            tid,
            TenantSlot::Active {
                generation_id: 1,
                tx,
            },
        );
    }
    Ok(())
}

async fn adopt_tenants(ctx: AppCtx, req: AdoptReq) -> Result<AdoptResp> {
    let t0 = Instant::now();
    {
        let mut g = ctx.slots.write().unwrap();
        for item in &req.tenants {
            g.insert(item.tenant_id, TenantSlot::Restoring);
        }
    }

    let tasks = req.tenants.into_iter().map(|item| {
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let tid = item.tenant_id;
            let gen_id = item.generation_id;
            let db_path = ctx.data_dir.join(format!("tenant_{tid:06}.db"));
            let r_stats =
                restore_database(&ctx.store, &ctx.keys, &ctx.store_prefix, tid, &db_path).await?;

            // Verify integrity of restored DB before going active
            let p_check = db_path.clone();
            let ic = tokio::task::spawn_blocking(move || -> Result<String> {
                let c = Connection::open_with_flags(&p_check, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
                let ic: String = c.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
                Ok(ic)
            })
            .await??;
            if ic != "ok" {
                return Err(anyhow!("restored tenant {tid} integrity_check = {ic}"));
            }

            // Write fence takeover segment + marker via PutMode::Create so Zombie Node A is blocked at storage layer
            let fence_seq = r_stats.highest_seq + 1;
            let _ = pack_and_upload_wal_segment(
                &ctx.store,
                &ctx.keys,
                &ctx.store_prefix,
                tid,
                gen_id,
                fence_seq,
                4096,
                0,
                &[],
            )
            .await?;

            if gen_id > 1 {
                let fence_marker = ObjPath::from(format!(
                    "{}/tenants/{:06}/fence-gen-{:010}.marker",
                    ctx.store_prefix,
                    tid,
                    gen_id - 1
                ));
                let _ = ctx
                    .store
                    .put_opts(
                        &fence_marker,
                        PutPayload::from_static(b"fenced-by-takeover"),
                        PutMode::Create.into(),
                    )
                    .await;
            }

            let conn = open_tenant_db(&db_path)?;
            let tx = spawn_tenant_actor(
                tid,
                gen_id,
                conn,
                db_path,
                Arc::clone(&ctx.store),
                Arc::clone(&ctx.keys),
                ctx.store_prefix.clone(),
                fence_seq + 1,
                Arc::clone(&ctx.slots),
            );
            ctx.slots.write().unwrap().insert(
                tid,
                TenantSlot::Active {
                    generation_id: gen_id,
                    tx,
                },
            );
            Ok::<_, anyhow::Error>((tid, fence_seq))
        })
    });

    let results = join_all(tasks).await;
    let mut max_seq_by_tenant = HashMap::new();
    for res in results {
        let (tid, fseq) = res??;
        max_seq_by_tenant.insert(tid, fseq);
    }

    Ok(AdoptResp {
        adopted: max_seq_by_tenant.len(),
        elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
        max_seq_by_tenant,
    })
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
        StorageConfig::from_env_or_local(Path::new("/tmp/poc_s3_fallback").to_path_buf())
    };

    let (store, _) = build_object_store(&storage_cfg).await?;
    let keys = Arc::new(TenantKeyManager::from_seed("stage4-shared-cluster-kek"));
    let ctx = AppCtx {
        node_id: args.node_id,
        data_dir: args.data_dir,
        store_prefix: args.store_prefix,
        store,
        keys,
        slots: Arc::new(RwLock::new(HashMap::new())),
    };

    init_initial_tenants(&ctx).await?;

    // Background batched heartbeat loop every 150ms
    let hb_cp = args.cp_url.clone();
    let hb_node = args.node_id;
    let hb_slots = Arc::clone(&ctx.slots);
    tokio::spawn(async move {
        let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
        let uri: http::Uri = format!("{hb_cp}/heartbeat").parse().unwrap();
        loop {
            let max_gen = {
                let g = hb_slots.read().unwrap();
                g.values()
                    .filter_map(|s| match s {
                        TenantSlot::Active { generation_id, .. } => Some(*generation_id),
                        TenantSlot::Restoring => None,
                    })
                    .max()
                    .unwrap_or(1)
            };
            let body = serde_json::to_vec(&HeartbeatReq {
                node_id: hb_node,
                generation_id: max_gen,
            })
            .unwrap();
            let req = Request::builder()
                .method("POST")
                .uri(uri.clone())
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(body)))
                .unwrap();
            let _ = client.request(req).await;
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    });

    let listener = TcpListener::bind(&args.listen).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        let app = ctx.clone();
        tokio::spawn(async move {
            let svc = service_fn(move |req: Request<Incoming>| {
                let app = app.clone();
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
                        ("GET", "/health") => {
                            Response::new(Full::new(Bytes::from_static(b"ok")))
                        }
                        ("POST", "/write") => {
                            let wreq: WriteReq = match serde_json::from_slice(&body) {
                                Ok(w) => w,
                                Err(_) => {
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::BAD_REQUEST)
                                            .body(Full::new(Bytes::from_static(b"bad json")))
                                            .unwrap(),
                                    );
                                }
                            };
                            let slot = app.slots.read().unwrap().get(&wreq.tenant_id).cloned();
                            match slot {
                                None => Response::builder()
                                    .status(StatusCode::MISDIRECTED_REQUEST)
                                    .header("x-edge-error", "NOT_OWNER")
                                    .body(Full::new(Bytes::from_static(b"NOT_OWNER")))
                                    .unwrap(),
                                Some(TenantSlot::Restoring) => Response::builder()
                                    .status(StatusCode::SERVICE_UNAVAILABLE)
                                    .header("x-edge-error", "RESTORING")
                                    .body(Full::new(Bytes::from_static(b"RESTORING")))
                                    .unwrap(),
                                Some(TenantSlot::Active { generation_id, tx }) => {
                                    let (rtx, rrx) = oneshot::channel();
                                    if tx
                                        .send(ActorCmd::Write {
                                            key: wreq.key,
                                            value: wreq.value,
                                            resp: rtx,
                                        })
                                        .await
                                        .is_err()
                                    {
                                        Response::builder()
                                            .status(StatusCode::MISDIRECTED_REQUEST)
                                            .header("x-edge-error", "NOT_OWNER")
                                            .body(Full::new(Bytes::from_static(b"NOT_OWNER")))
                                            .unwrap()
                                    } else {
                                        match rrx.await {
                                            Ok(Ok(wal_seq)) => {
                                                let json = serde_json::to_vec(&WriteResp {
                                                    ok: true,
                                                    node_id: app.node_id,
                                                    generation_id,
                                                    wal_seq,
                                                })
                                                .unwrap();
                                                Response::builder()
                                                    .status(StatusCode::OK)
                                                    .header("content-type", "application/json")
                                                    .body(Full::new(Bytes::from(json)))
                                                    .unwrap()
                                            }
                                            Ok(Err(ActorErr::NotOwner)) => Response::builder()
                                                .status(StatusCode::MISDIRECTED_REQUEST)
                                                .header("x-edge-error", "NOT_OWNER")
                                                .body(Full::new(Bytes::from_static(b"NOT_OWNER")))
                                                .unwrap(),
                                            Ok(Err(ActorErr::Internal(msg))) => Response::builder()
                                                .status(StatusCode::INTERNAL_SERVER_ERROR)
                                                .body(Full::new(Bytes::from(msg)))
                                                .unwrap(),
                                            Err(_) => Response::builder()
                                                .status(StatusCode::SERVICE_UNAVAILABLE)
                                                .body(Full::new(Bytes::from_static(b"actor dropped")))
                                                .unwrap(),
                                        }
                                    }
                                }
                            }
                        }
                        ("POST", "/admin/adopt") => {
                            let areq: AdoptReq = match serde_json::from_slice(&body) {
                                Ok(a) => a,
                                Err(_) => {
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::BAD_REQUEST)
                                            .body(Full::new(Bytes::from_static(b"bad adopt json")))
                                            .unwrap(),
                                    );
                                }
                            };
                            match adopt_tenants(app.clone(), areq).await {
                                Ok(aresp) => {
                                    let json = serde_json::to_vec(&aresp).unwrap();
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(json)))
                                        .unwrap()
                                }
                                Err(e) => Response::builder()
                                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                                    .body(Full::new(Bytes::from(e.to_string())))
                                    .unwrap(),
                            }
                        }
                        ("GET", "/audit") => {
                            let active: Vec<(u32, mpsc::Sender<ActorCmd>)> = {
                                let g = app.slots.read().unwrap();
                                let mut items: Vec<_> = g
                                    .iter()
                                    .filter_map(|(&tid, s)| match s {
                                        TenantSlot::Active { tx, .. } => Some((tid, tx.clone())),
                                        TenantSlot::Restoring => None,
                                    })
                                    .collect();
                                items.sort_by_key(|(tid, _)| *tid);
                                items
                            };
                            let mut tenants_out = Vec::with_capacity(active.len());
                            for (_tid, tx) in active {
                                let (rtx, rrx) = oneshot::channel();
                                if tx.send(ActorCmd::Audit { resp: rtx }).await.is_ok() {
                                    if let Ok(Ok(at)) = rrx.await {
                                        tenants_out.push(at);
                                    }
                                }
                            }
                            let out = AuditResp {
                                node_id: app.node_id,
                                tenants: tenants_out,
                            };
                            let json = serde_json::to_vec(&out).unwrap();
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(json)))
                                .unwrap()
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

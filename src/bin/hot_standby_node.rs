use anyhow::{anyhow, Result};
use bytes::Bytes;
use clap::Parser;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto as hyper_server_auto;
use object_store::ObjectStore;
use rusqlite::{params, Connection};
use sqlite_edge_dataplane_poc::stage1_dataplane::{checkpoint_truncate, open_tenant_db};
use sqlite_edge_dataplane_poc::stage2_wal_rep::{
    pack_and_upload_snapshot, pack_and_upload_wal_segment, parse_wal_frames, parse_wal_header,
    TenantKeyManager, WalFrame,
};
use sqlite_edge_dataplane_poc::stage7_hot_standby::{
    HotAuditResp, HotAuditTenant, HotWriteReq, HotWriteResp, PromoteResp, S3AsyncStats,
    MSG_SNAPSHOT, MSG_WAL_FRAMES,
};
use sqlite_edge_dataplane_poc::storage::{build_object_store, StorageConfig};
use std::collections::HashMap;
use std::convert::Infallible;
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex};

#[derive(Parser, Debug)]
struct Args {
    #[arg(long)]
    role: String, // "primary" | "standby"
    #[arg(long)]
    node_id: u16,
    #[arg(long)]
    listen: String,
    #[arg(long)]
    wal_listen: Option<String>,
    #[arg(long)]
    standby_wal_addr: Option<String>,
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, default_value_t = 4)]
    tenants: u32,
    #[arg(long, default_value_t = 30)]
    s3_wan_delay_ms: u64,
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

struct AsyncS3Job {
    tenant_id: u32,
    gen_id: u32,
    seq: u64,
    page_size: u32,
    final_db_size: u32,
    frames: Vec<WalFrame>,
}

struct ActorCmd {
    key: String,
    value: String,
    mode: String,
    resp: oneshot::Sender<Result<u64>>,
}

#[derive(Clone)]
struct StandbyState {
    files: Arc<std::sync::Mutex<HashMap<u32, File>>>,
    last_seqs: Arc<std::sync::Mutex<HashMap<u32, u64>>>,
}

impl StandbyState {
    fn new() -> Self {
        Self {
            files: Arc::new(std::sync::Mutex::new(HashMap::new())),
            last_seqs: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    fn apply_snapshot(&self, data_dir: &PathBuf, tenant_id: u32, bytes: &[u8]) -> Result<()> {
        let db_path = data_dir.join(format!("tenant_{tenant_id:06}.db"));
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&db_path)?;
        f.write_all(bytes)?;
        f.flush()?;
        self.files.lock().unwrap().insert(tenant_id, f);
        self.last_seqs.lock().unwrap().insert(tenant_id, 0);
        Ok(())
    }

    fn apply_wal_frames(
        &self,
        data_dir: &PathBuf,
        tenant_id: u32,
        seq: u64,
        page_size: u32,
        final_db_size: u32,
        frames: &[(u32, Vec<u8>)],
    ) -> Result<()> {
        let mut files = self.files.lock().unwrap();
        let f = if let Some(existing) = files.get_mut(&tenant_id) {
            existing
        } else {
            let db_path = data_dir.join(format!("tenant_{tenant_id:06}.db"));
            let opened = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(&db_path)?;
            files.insert(tenant_id, opened);
            files.get_mut(&tenant_id).unwrap()
        };

        for (pgno, page_bytes) in frames {
            let offset = (*pgno as u64 - 1) * page_size as u64;
            f.seek(SeekFrom::Start(offset))?;
            f.write_all(page_bytes)?;
        }
        if final_db_size > 0 {
            f.set_len(final_db_size as u64 * page_size as u64)?;
        }
        f.flush()?;
        self.last_seqs.lock().unwrap().insert(tenant_id, seq);
        Ok(())
    }
}

struct WalStreamClient {
    stream: TcpStream,
}

impl WalStreamClient {
    async fn connect(addr: &str) -> Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        Ok(Self { stream })
    }

    async fn send_snapshot(&mut self, tenant_id: u32, db_bytes: &[u8]) -> Result<()> {
        let mut buf = Vec::with_capacity(9 + db_bytes.len());
        buf.push(MSG_SNAPSHOT);
        buf.extend_from_slice(&tenant_id.to_le_bytes());
        buf.extend_from_slice(&(db_bytes.len() as u32).to_le_bytes());
        buf.extend_from_slice(db_bytes);
        self.stream.write_all(&buf).await?;
        let mut ack = [0u8; 8];
        self.stream.read_exact(&mut ack).await?;
        Ok(())
    }

    async fn send_frames(
        &mut self,
        tenant_id: u32,
        seq: u64,
        page_size: u32,
        final_db_size: u32,
        frames: &[&WalFrame],
    ) -> Result<()> {
        let total = 25 + frames.len() * (4 + page_size as usize);
        let mut buf = Vec::with_capacity(total);
        buf.push(MSG_WAL_FRAMES);
        buf.extend_from_slice(&tenant_id.to_le_bytes());
        buf.extend_from_slice(&seq.to_le_bytes());
        buf.extend_from_slice(&page_size.to_le_bytes());
        buf.extend_from_slice(&final_db_size.to_le_bytes());
        buf.extend_from_slice(&(frames.len() as u32).to_le_bytes());
        for f in frames {
            buf.extend_from_slice(&f.pgno.to_le_bytes());
            buf.extend_from_slice(&f.page_data);
        }
        self.stream.write_all(&buf).await?;
        let mut ack = [0u8; 8];
        self.stream.read_exact(&mut ack).await?;
        if u64::from_le_bytes(ack) != seq {
            return Err(anyhow!("hot standby ack mismatch"));
        }
        Ok(())
    }
}

fn spawn_actor(
    tenant_id: u32,
    generation_id: u32,
    conn: Connection,
    db_path: PathBuf,
    initial_next_seq: u64,
    wal_client: Option<Arc<AsyncMutex<WalStreamClient>>>,
    s3_tx: mpsc::Sender<AsyncS3Job>,
    store: Arc<dyn ObjectStore>,
    keys: Arc<TenantKeyManager>,
    store_prefix: String,
    s3_wan_delay_ms: u64,
    s3_uploaded: Arc<AtomicU64>,
) -> mpsc::Sender<ActorCmd> {
    let (tx, mut rx) = mpsc::channel::<ActorCmd>(2048);
    let wal_path = PathBuf::from(format!("{}-wal", db_path.display()));

    tokio::spawn(async move {
        let mut conn_opt = Some(conn);
        let mut wal_cursor = 0usize;
        let mut prev_cksum: Option<(u32, u32)> = None;
        let mut last_salts: Option<(u32, u32, u32)> = None;
        let mut next_seq = initial_next_seq;

        while let Some(first) = rx.recv().await {
            let mode = first.mode.clone();
            let mut batch = vec![first];
            if mode == "hot_replica" {
                // Drain any immediately queued writes without adding artificial sleep latency
                while batch.len() < 32 {
                    match rx.try_recv() {
                        Ok(c) if c.mode == mode => batch.push(c),
                        Ok(other) => {
                            // Execute single isolated item cleanly after; put back not needed since same handler can just run sequentially
                            batch.push(other);
                            break;
                        }
                        Err(_) => break,
                    }
                }
            }

            let mut pairs = Vec::with_capacity(batch.len());
            let mut resps = Vec::with_capacity(batch.len());
            for cmd in batch {
                pairs.push((cmd.key, cmd.value.into_bytes()));
                resps.push(cmd.resp);
            }

            let mut c = conn_opt.take().expect("conn");
            let wp = wal_path.clone();
            let (c_back, wal_res) = tokio::task::spawn_blocking(move || {
                let res = (|| -> Result<Vec<u8>> {
                    let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                    {
                        let mut stmt =
                            tx.prepare_cached("INSERT OR REPLACE INTO kv (k, v) VALUES (?1, ?2)")?;
                        for (k, v) in &pairs {
                            stmt.execute(params![k, v.as_slice()])?;
                        }
                    }
                    tx.commit()?;
                    Ok(std::fs::read(&wp)?)
                })();
                (c, res)
            })
            .await
            .expect("blocking commit");
            conn_opt = Some(c_back);

            let wal_bytes = match wal_res {
                Ok(b) => b,
                Err(e) => {
                    let msg = e.to_string();
                    for r in resps {
                        let _ = r.send(Err(anyhow!("{msg}")));
                    }
                    continue;
                }
            };

            let hdr = match parse_wal_header(&wal_bytes) {
                Ok(h) => h,
                Err(e) => {
                    let msg = e.to_string();
                    for r in resps {
                        let _ = r.send(Err(anyhow!("{msg}")));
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
                        let _ = r.send(Err(anyhow!("{msg}")));
                    }
                    continue;
                }
            };

            if parsed.committed_txs.is_empty() {
                for r in resps {
                    let _ = r.send(Ok(next_seq.saturating_sub(1)));
                }
                continue;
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
            let frame_refs: Vec<&WalFrame> = owned_frames.iter().collect();
            let seq_used = next_seq;

            if mode == "s3_sync_wan" {
                if s3_wan_delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(s3_wan_delay_ms)).await;
                }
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
                        s3_uploaded.fetch_add(1, Ordering::Relaxed);
                        // Also keep standby warm if connected so subsequent failover retains WAN rows
                        if let Some(wc) = &wal_client {
                            let mut guard = wc.lock().await;
                            let _ = guard
                                .send_frames(
                                    tenant_id,
                                    seq_used,
                                    parsed.header.page_size,
                                    final_db_size,
                                    &frame_refs,
                                )
                                .await;
                        }
                        wal_cursor = parsed.next_committed_frame;
                        prev_cksum = Some(parsed.last_committed_cksum);
                        next_seq += 1;
                        for r in resps {
                            let _ = r.send(Ok(seq_used));
                        }
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        for r in resps {
                            let _ = r.send(Err(anyhow!("{msg}")));
                        }
                    }
                }
            } else {
                // hot_replica mode: synchronous TCP WAL replication to Standby, async S3 upload!
                if let Some(wc) = &wal_client {
                    let mut guard = wc.lock().await;
                    if let Err(e) = guard
                        .send_frames(
                            tenant_id,
                            seq_used,
                            parsed.header.page_size,
                            final_db_size,
                            &frame_refs,
                        )
                        .await
                    {
                        let msg = e.to_string();
                        for r in resps {
                            let _ = r.send(Err(anyhow!("standby stream error: {msg}")));
                        }
                        continue;
                    }
                }
                wal_cursor = parsed.next_committed_frame;
                prev_cksum = Some(parsed.last_committed_cksum);
                next_seq += 1;

                // Enqueue async S3 upload WITHOUT blocking client response
                let _ = s3_tx.try_send(AsyncS3Job {
                    tenant_id,
                    gen_id: generation_id,
                    seq: seq_used,
                    page_size: parsed.header.page_size,
                    final_db_size,
                    frames: owned_frames,
                });

                for r in resps {
                    let _ = r.send(Ok(seq_used));
                }
            }
        }
    });
    tx
}

#[derive(Clone)]
struct AppCtx {
    node_id: u16,
    is_primary: Arc<AtomicBool>,
    promote_lock: Arc<AsyncMutex<()>>,
    data_dir: PathBuf,
    num_tenants: u32,
    store: Arc<dyn ObjectStore>,
    keys: Arc<TenantKeyManager>,
    store_prefix: String,
    s3_tx: mpsc::Sender<AsyncS3Job>,
    s3_uploaded: Arc<AtomicU64>,
    s3_errors: Arc<AtomicU64>,
    actors: Arc<RwLock<HashMap<u32, mpsc::Sender<ActorCmd>>>>,
    standby_state: StandbyState,
}

async fn promote_standby_to_primary(ctx: &AppCtx) -> Result<(bool, u64)> {
    if ctx.is_primary.load(Ordering::Acquire) {
        return Ok((false, 0));
    }
    let _guard = ctx.promote_lock.lock().await;
    if ctx.is_primary.load(Ordering::Acquire) {
        return Ok((false, 0));
    }
    let t0 = Instant::now();
    // Flush & drop raw standby file handles so SQLite opens cleanly on already-applied .db files
    {
        let mut files = ctx.standby_state.files.lock().unwrap();
        for (_, mut f) in files.drain() {
            let _ = f.flush();
        }
    }
    let seqs = ctx.standby_state.last_seqs.lock().unwrap().clone();
    let mut new_actors = HashMap::new();
    for tid in 0..ctx.num_tenants {
        let db_path = ctx.data_dir.join(format!("tenant_{tid:06}.db"));
        let conn = open_tenant_db(&db_path)?;
        let next_seq = seqs.get(&tid).copied().unwrap_or(0) + 1;
        let tx = spawn_actor(
            tid,
            2,
            conn,
            db_path,
            next_seq,
            None,
            ctx.s3_tx.clone(),
            Arc::clone(&ctx.store),
            Arc::clone(&ctx.keys),
            ctx.store_prefix.clone(),
            0,
            Arc::clone(&ctx.s3_uploaded),
        );
        new_actors.insert(tid, tx);
    }
    *ctx.actors.write().unwrap() = new_actors;
    ctx.is_primary.store(true, Ordering::Release);
    let us = t0.elapsed().as_micros() as u64;
    Ok((true, us))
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
    let keys = Arc::new(TenantKeyManager::from_seed("stage7-shared-cluster-kek"));
    let (s3_tx, mut s3_rx) = mpsc::channel::<AsyncS3Job>(4096);
    let s3_uploaded = Arc::new(AtomicU64::new(0));
    let s3_errors = Arc::new(AtomicU64::new(0));

    // Background async S3 wal_replicator worker (runs concurrently off critical path)
    {
        let st = Arc::clone(&store);
        let km = Arc::clone(&keys);
        let pref = args.store_prefix.clone();
        let up = Arc::clone(&s3_uploaded);
        let er = Arc::clone(&s3_errors);
        tokio::spawn(async move {
            while let Some(job) = s3_rx.recv().await {
                let refs: Vec<&WalFrame> = job.frames.iter().collect();
                match pack_and_upload_wal_segment(
                    &st,
                    &km,
                    &pref,
                    job.tenant_id,
                    job.gen_id,
                    job.seq,
                    job.page_size,
                    job.final_db_size,
                    &refs,
                )
                .await
                {
                    Ok(_) => {
                        up.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(_) => {
                        er.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        });
    }

    let is_primary = Arc::new(AtomicBool::new(args.role == "primary"));
    let ctx = AppCtx {
        node_id: args.node_id,
        is_primary,
        promote_lock: Arc::new(AsyncMutex::new(())),
        data_dir: args.data_dir.clone(),
        num_tenants: args.tenants,
        store: Arc::clone(&store),
        keys: Arc::clone(&keys),
        store_prefix: args.store_prefix.clone(),
        s3_tx: s3_tx.clone(),
        s3_uploaded,
        s3_errors,
        actors: Arc::new(RwLock::new(HashMap::new())),
        standby_state: StandbyState::new(),
    };

    if args.role == "primary" {
        let wal_addr = args
            .standby_wal_addr
            .as_deref()
            .ok_or_else(|| anyhow!("primary requires --standby-wal-addr"))?;
        let wal_client = Arc::new(AsyncMutex::new(WalStreamClient::connect(wal_addr).await?));
        for tid in 0..args.tenants {
            let db_path = args.data_dir.join(format!("tenant_{tid:06}.db"));
            let conn = open_tenant_db(&db_path)?;
            conn.execute(
                "INSERT OR REPLACE INTO kv (k, v) VALUES (?1, ?2)",
                params![format!("init-{tid}"), b"seed".as_slice()],
            )?;
            let _ = checkpoint_truncate(&conn)?;
            drop(conn);

            let snap_bytes = std::fs::read(&db_path)?;
            {
                let mut g = wal_client.lock().await;
                g.send_snapshot(tid, &snap_bytes).await?;
            }
            pack_and_upload_snapshot(&store, &keys, &args.store_prefix, tid, 1, &snap_bytes)
                .await?;

            let conn = open_tenant_db(&db_path)?;
            let tx = spawn_actor(
                tid,
                1,
                conn,
                db_path,
                1,
                Some(Arc::clone(&wal_client)),
                s3_tx.clone(),
                Arc::clone(&store),
                Arc::clone(&keys),
                args.store_prefix.clone(),
                args.s3_wan_delay_ms,
                Arc::clone(&ctx.s3_uploaded),
            );
            ctx.actors.write().unwrap().insert(tid, tx);
        }
    } else {
        // Standby role: bind WAL TCP stream listener & auto-promote immediately on EOF
        let wal_listen = args
            .wal_listen
            .as_deref()
            .ok_or_else(|| anyhow!("standby requires --wal-listen"))?;
        let wal_listener = TcpListener::bind(wal_listen).await?;
        let st_ctx = ctx.clone();
        tokio::spawn(async move {
            loop {
                if let Ok((mut stream, _)) = wal_listener.accept().await {
                    let _ = stream.set_nodelay(true);
                    let app = st_ctx.clone();
                    tokio::spawn(async move {
                        let mut hdr_buf = [0u8; 1];
                        loop {
                            if stream.read_exact(&mut hdr_buf).await.is_err() {
                                // Primary disconnected / kill -9 -> auto-promote immediately!
                                let _ = promote_standby_to_primary(&app).await;
                                break;
                            }
                            match hdr_buf[0] {
                                MSG_SNAPSHOT => {
                                    let mut meta = [0u8; 8];
                                    if stream.read_exact(&mut meta).await.is_err() {
                                        let _ = promote_standby_to_primary(&app).await;
                                        break;
                                    }
                                    let tid = u32::from_le_bytes(meta[0..4].try_into().unwrap());
                                    let len = u32::from_le_bytes(meta[4..8].try_into().unwrap()) as usize;
                                    let mut payload = vec![0u8; len];
                                    if stream.read_exact(&mut payload).await.is_err() {
                                        let _ = promote_standby_to_primary(&app).await;
                                        break;
                                    }
                                    let _ = app.standby_state.apply_snapshot(&app.data_dir, tid, &payload);
                                    let _ = stream.write_all(&0u64.to_le_bytes()).await;
                                }
                                MSG_WAL_FRAMES => {
                                    let mut meta = [0u8; 24];
                                    if stream.read_exact(&mut meta).await.is_err() {
                                        let _ = promote_standby_to_primary(&app).await;
                                        break;
                                    }
                                    let tid = u32::from_le_bytes(meta[0..4].try_into().unwrap());
                                    let seq = u64::from_le_bytes(meta[4..12].try_into().unwrap());
                                    let page_size = u32::from_le_bytes(meta[12..16].try_into().unwrap());
                                    let final_db_size = u32::from_le_bytes(meta[16..20].try_into().unwrap());
                                    let fcnt = u32::from_le_bytes(meta[20..24].try_into().unwrap()) as usize;

                                    let body_len = fcnt * (4 + page_size as usize);
                                    let mut body = vec![0u8; body_len];
                                    if stream.read_exact(&mut body).await.is_err() {
                                        let _ = promote_standby_to_primary(&app).await;
                                        break;
                                    }
                                    let mut frames = Vec::with_capacity(fcnt);
                                    let stride = 4 + page_size as usize;
                                    for i in 0..fcnt {
                                        let s = &body[i * stride..(i + 1) * stride];
                                        let pgno = u32::from_le_bytes(s[0..4].try_into().unwrap());
                                        frames.push((pgno, s[4..].to_vec()));
                                    }
                                    let _ = app.standby_state.apply_wal_frames(
                                        &app.data_dir,
                                        tid,
                                        seq,
                                        page_size,
                                        final_db_size,
                                        &frames,
                                    );
                                    let _ = stream.write_all(&seq.to_le_bytes()).await;
                                }
                                _ => break,
                            }
                        }
                    });
                }
            }
        });
    }

    let listener = TcpListener::bind(&args.listen).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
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
                        ("GET", "/health") => Response::new(Full::new(Bytes::from_static(b"ok"))),
                        ("POST", "/promote") => match promote_standby_to_primary(&app).await {
                            Ok((promoted, us)) => {
                                let json = serde_json::to_vec(&PromoteResp {
                                    promoted,
                                    role: "primary".into(),
                                    promote_elapsed_us: us,
                                })
                                .unwrap();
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
                        },
                        ("POST", "/write") => {
                            if !app.is_primary.load(Ordering::Acquire) {
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::MISDIRECTED_REQUEST)
                                        .header("x-edge-error", "NOT_PRIMARY")
                                        .body(Full::new(Bytes::from_static(b"NOT_PRIMARY")))
                                        .unwrap(),
                                );
                            }
                            let wreq: HotWriteReq = match serde_json::from_slice(&body) {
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
                            let actor_opt = app.actors.read().unwrap().get(&wreq.tenant_id).cloned();
                            if let Some(tx) = actor_opt {
                                let (rtx, rrx) = oneshot::channel();
                                if tx
                                    .send(ActorCmd {
                                        key: wreq.key,
                                        value: wreq.value,
                                        mode: wreq.mode,
                                        resp: rtx,
                                    })
                                    .await
                                    .is_ok()
                                {
                                    if let Ok(Ok(wal_seq)) = rrx.await {
                                        let json = serde_json::to_vec(&HotWriteResp {
                                            ok: true,
                                            node_id: app.node_id,
                                            wal_seq,
                                        })
                                        .unwrap();
                                        return Ok::<_, Infallible>(
                                            Response::builder()
                                                .status(StatusCode::OK)
                                                .header("content-type", "application/json")
                                                .body(Full::new(Bytes::from(json)))
                                                .unwrap(),
                                        );
                                    }
                                }
                            }
                            Response::builder()
                                .status(StatusCode::INTERNAL_SERVER_ERROR)
                                .body(Full::new(Bytes::from_static(b"write error")))
                                .unwrap()
                        }
                        ("GET", "/s3_stats") => {
                            let json = serde_json::to_vec(&S3AsyncStats {
                                async_s3_uploaded: app.s3_uploaded.load(Ordering::Relaxed),
                                async_s3_errors: app.s3_errors.load(Ordering::Relaxed),
                            })
                            .unwrap();
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(json)))
                                .unwrap()
                        }
                        ("GET", "/audit") => {
                            let mut tenants = Vec::new();
                            for tid in 0..app.num_tenants {
                                let db_path = app.data_dir.join(format!("tenant_{tid:06}.db"));
                                let c = Connection::open(&db_path).unwrap();
                                let ic: String =
                                    c.query_row("PRAGMA integrity_check;", [], |r| r.get(0)).unwrap();
                                let mut stmt = c.prepare("SELECT k, v FROM kv").unwrap();
                                let rows = stmt
                                    .query_map([], |row| {
                                        let k: String = row.get(0)?;
                                        let v: Vec<u8> = row.get(1)?;
                                        Ok((k, String::from_utf8_lossy(&v).to_string()))
                                    })
                                    .unwrap()
                                    .filter_map(|r| r.ok())
                                    .collect();
                                tenants.push(HotAuditTenant {
                                    tenant_id: tid,
                                    integrity_check: ic,
                                    rows,
                                });
                            }
                            let json = serde_json::to_vec(&HotAuditResp {
                                node_id: app.node_id,
                                role: if app.is_primary.load(Ordering::Acquire) {
                                    "primary".into()
                                } else {
                                    "standby".into()
                                },
                                tenants,
                            })
                            .unwrap();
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

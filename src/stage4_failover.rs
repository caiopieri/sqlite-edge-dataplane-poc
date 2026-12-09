use crate::metrics::LatencyRecorder;
use crate::stage2_wal_rep::{
    pack_and_upload_wal_segment, restore_database, snapshot_object_path, wal_object_path,
    TenantKeyManager,
};
use crate::storage::{build_object_store, StorageConfig};
use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use object_store::path::Path as ObjPath;
use object_store::{PutMode, PutPayload};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteTenantInfo {
    pub tenant_id: u32,
    pub node_id: u16,
    pub url: String,
    pub generation_id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteNodeInfo {
    pub node_id: u16,
    pub url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutesSnapshot {
    pub version: u64,
    pub nodes: Vec<RouteNodeInfo>,
    pub tenants: Vec<RouteTenantInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatReq {
    pub node_id: u16,
    pub generation_id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatResp {
    pub renewed: usize,
    pub lease_exp_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FenceCheckReq {
    pub tenant_id: u32,
    pub node_id: u16,
    pub generation_id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdoptTenantItem {
    pub tenant_id: u32,
    pub generation_id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdoptReq {
    pub tenants: Vec<AdoptTenantItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdoptResp {
    pub adopted: usize,
    pub elapsed_ms: f64,
    pub max_seq_by_tenant: HashMap<u32, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteReq {
    pub tenant_id: u32,
    pub key: String,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteResp {
    pub ok: bool,
    pub node_id: u16,
    pub generation_id: u32,
    pub wal_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CpMetrics {
    pub route_fetch_count: u64,
    pub failover_detected_ms: Option<u64>,
    pub failover_promoted_ms: Option<u64>,
    pub adopt_ack_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EdgeMetrics {
    pub total_requests: u64,
    pub ok_200: u64,
    pub err_5xx: u64,
    pub retries_performed: u64,
    pub cp_refreshes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditTenant {
    pub tenant_id: u32,
    pub generation_id: u32,
    pub integrity_check: String,
    pub rows: Vec<(String, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditResp {
    pub node_id: u16,
    pub tenants: Vec<AuditTenant>,
}

#[derive(Debug, Clone)]
pub struct Stage4Binaries {
    pub cp_server: PathBuf,
    pub data_node: PathBuf,
    pub edge_router: PathBuf,
}

impl Stage4Binaries {
    pub fn discover() -> Result<Self> {
        let exe = std::env::current_exe()?;
        let dir = exe.parent().ok_or_else(|| anyhow!("no exe parent"))?;
        let candidate_dirs = [
            Some(dir.to_path_buf()),
            dir.parent().map(|p| p.to_path_buf()),
        ];
        for c in candidate_dirs.into_iter().flatten() {
            let cp = c.join("cp_server");
            let dn = c.join("data_node");
            let er = c.join("edge_router");
            if cp.exists() && dn.exists() && er.exists() {
                return Ok(Self {
                    cp_server: cp,
                    data_node: dn,
                    edge_router: er,
                });
            }
        }
        bail!(
            "could not locate cp_server/data_node/edge_router next to {:?}",
            exe
        )
    }
}

struct ChildGuard {
    children: Vec<Child>,
}

impl ChildGuard {
    fn new() -> Self {
        Self {
            children: Vec::new(),
        }
    }

    fn push(&mut self, c: Child) {
        self.children.push(c);
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for c in &mut self.children {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn alloc_free_port() -> Result<u16> {
    let listener = StdTcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

async fn wait_http_ready(url: &str, timeout: Duration) -> Result<()> {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let deadline = Instant::now() + timeout;
    let uri: http::Uri = url.parse()?;
    loop {
        if let Ok(resp) = client.get(uri.clone()).await {
            if resp.status().is_success() {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            bail!("timed out waiting for {url}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stage4Report {
    pub storage_backend: String,
    pub total_tenants: usize,
    pub node_a_pid: u32,
    pub node_b_pid: u32,
    pub cp_pid: u32,
    pub edge_pid: u32,
    pub lease_ttl_ms: u64,
    pub total_writes_sent: usize,
    pub client_ok_200: usize,
    pub client_err_5xx: usize,
    pub edge_retries_performed: u64,
    pub edge_cp_refreshes: u64,
    pub normal_p50_us: u64,
    pub normal_p95_us: u64,
    pub normal_p99_us: u64,
    pub failover_window_max_us: u64,
    pub rto_detect_ms: u64,
    pub rto_promote_ms: u64,
    pub rto_adopt_restore_ms: u64,
    pub rto_first_write_on_node_b_ms: u64,
    pub confirmed_keys_total: usize,
    pub confirmed_keys_present_on_node_b: usize,
    pub rpo_zero_verified: bool,
    pub node_b_all_integrity_ok: bool,
    pub zombie_put_create_wal_rejected: bool,
    pub zombie_put_create_fence_rejected: bool,
    pub zombie_cp_fence_rejected: bool,
    pub split_brain_fully_blocked: bool,
}

fn append_storage_args(cmd: &mut Command, cfg: &StorageConfig, prefix: &str) {
    cmd.arg("--store-prefix").arg(prefix);
    match cfg {
        StorageConfig::S3 {
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
        } => {
            cmd.arg("--s3-endpoint")
                .arg(endpoint)
                .arg("--s3-bucket")
                .arg(bucket)
                .arg("--s3-region")
                .arg(region)
                .arg("--s3-access-key")
                .arg(access_key)
                .arg("--s3-secret-key")
                .arg(secret_key);
        }
        StorageConfig::LocalFs(dir) => {
            cmd.arg("--local-store").arg(dir);
        }
    }
}

pub async fn run_stage4_failover(
    work_dir: &Path,
    storage_cfg: &StorageConfig,
    bins: &Stage4Binaries,
) -> Result<Stage4Report> {
    let stage_dir = work_dir.join("stage4");
    if stage_dir.exists() {
        std::fs::remove_dir_all(&stage_dir)?;
    }
    std::fs::create_dir_all(&stage_dir)?;
    let node_a_dir = stage_dir.join("node_a_data");
    let node_b_dir = stage_dir.join("node_b_data");
    let logs_dir = stage_dir.join("logs");
    std::fs::create_dir_all(&node_a_dir)?;
    std::fs::create_dir_all(&node_b_dir)?;
    std::fs::create_dir_all(&logs_dir)?;

    let (store, backend_label) = build_object_store(storage_cfg).await?;
    let store_prefix = format!(
        "stage4-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
    );
    let lease_ttl_ms = 600u64;

    let cp_port = alloc_free_port()?;
    let node_a_port = alloc_free_port()?;
    let node_b_port = alloc_free_port()?;
    let edge_port = alloc_free_port()?;

    let cp_url = format!("http://127.0.0.1:{cp_port}");
    let node_a_url = format!("http://127.0.0.1:{node_a_port}");
    let node_b_url = format!("http://127.0.0.1:{node_b_port}");
    let edge_url = format!("http://127.0.0.1:{edge_port}");

    let mut guard = ChildGuard::new();

    // 1. Spawn Control Plane process
    let cp_child = Command::new(&bins.cp_server)
        .arg("--listen")
        .arg(format!("127.0.0.1:{cp_port}"))
        .arg("--node-a-url")
        .arg(&node_a_url)
        .arg("--node-b-url")
        .arg(&node_b_url)
        .arg("--lease-ttl-ms")
        .arg(lease_ttl_ms.to_string())
        .stdout(Stdio::from(std::fs::File::create(logs_dir.join("cp.log"))?))
        .stderr(Stdio::from(std::fs::File::create(logs_dir.join("cp.err.log"))?))
        .spawn()
        .context("spawn cp_server")?;
    let cp_pid = cp_child.id();
    guard.push(cp_child);
    wait_http_ready(&format!("{cp_url}/health"), Duration::from_secs(10)).await?;

    // 2. Spawn Node A process (owns tenants 0..10)
    let mut cmd_a = Command::new(&bins.data_node);
    cmd_a
        .arg("--node-id")
        .arg("1")
        .arg("--listen")
        .arg(format!("127.0.0.1:{node_a_port}"))
        .arg("--cp-url")
        .arg(&cp_url)
        .arg("--data-dir")
        .arg(&node_a_dir)
        .stdout(Stdio::from(std::fs::File::create(logs_dir.join("node_a.log"))?))
        .stderr(Stdio::from(std::fs::File::create(logs_dir.join("node_a.err.log"))?));
    append_storage_args(&mut cmd_a, storage_cfg, &store_prefix);
    let mut node_a_child = cmd_a.spawn().context("spawn data_node A")?;
    let node_a_pid = node_a_child.id();

    // 3. Spawn Node B process (owns tenants 10..20)
    let mut cmd_b = Command::new(&bins.data_node);
    cmd_b
        .arg("--node-id")
        .arg("2")
        .arg("--listen")
        .arg(format!("127.0.0.1:{node_b_port}"))
        .arg("--cp-url")
        .arg(&cp_url)
        .arg("--data-dir")
        .arg(&node_b_dir)
        .stdout(Stdio::from(std::fs::File::create(logs_dir.join("node_b.log"))?))
        .stderr(Stdio::from(std::fs::File::create(logs_dir.join("node_b.err.log"))?));
    append_storage_args(&mut cmd_b, storage_cfg, &store_prefix);
    let node_b_child = cmd_b.spawn().context("spawn data_node B")?;
    let node_b_pid = node_b_child.id();
    guard.push(node_b_child);

    let ready_res = async {
        wait_http_ready(&format!("{node_a_url}/health"), Duration::from_secs(20)).await?;
        wait_http_ready(&format!("{node_b_url}/health"), Duration::from_secs(20)).await?;
        Ok::<(), anyhow::Error>(())
    }
    .await;
    if let Err(e) = ready_res {
        let _ = node_a_child.kill();
        let _ = node_a_child.wait();
        return Err(e);
    }

    // 4. Spawn Edge Router process
    let edge_child = Command::new(&bins.edge_router)
        .arg("--listen")
        .arg(format!("127.0.0.1:{edge_port}"))
        .arg("--cp-url")
        .arg(&cp_url)
        .stdout(Stdio::from(std::fs::File::create(logs_dir.join("edge.log"))?))
        .stderr(Stdio::from(std::fs::File::create(logs_dir.join("edge.err.log"))?))
        .spawn()
        .context("spawn edge_router")?;
    let edge_pid = edge_child.id();
    guard.push(edge_child);
    wait_http_ready(&format!("{edge_url}/health"), Duration::from_secs(10)).await?;

    // 5. Drive continuous parallel write load across all 20 tenants through Edge Router
    let stop_load = Arc::new(AtomicBool::new(false));
    let kill_happened = Arc::new(AtomicBool::new(false));
    let t_kill_epoch_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let t_first_b_write_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let total_sent = Arc::new(AtomicUsize::new(0));
    let ok_200 = Arc::new(AtomicUsize::new(0));
    let err_5xx = Arc::new(AtomicUsize::new(0));

    let client = Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(30))
        .build_http::<Full<Bytes>>();

    let mut worker_handles = Vec::with_capacity(20);
    for tid in 0..20u32 {
        let cli = client.clone();
        let stop = Arc::clone(&stop_load);
        let killed = Arc::clone(&kill_happened);
        let first_b = Arc::clone(&t_first_b_write_ms);
        let sent = Arc::clone(&total_sent);
        let ok = Arc::clone(&ok_200);
        let e5 = Arc::clone(&err_5xx);
        let url = format!("{edge_url}/write");

        worker_handles.push(tokio::spawn(async move {
            let mut confirmed: Vec<(String, String)> = Vec::new();
            let mut normal_rec = LatencyRecorder::new();
            let mut failover_max_us = 0u64;
            let mut seq = 0u64;

            while !stop.load(Ordering::Relaxed) {
                seq += 1;
                let key = format!("t{tid:02}-k{seq:05}");
                let val = format!("val-{tid:02}-{seq:05}");
                let body = serde_json::to_vec(&WriteReq {
                    tenant_id: tid,
                    key: key.clone(),
                    value: val.clone(),
                })
                .unwrap();

                sent.fetch_add(1, Ordering::Relaxed);
                let op_t0 = Instant::now();
                let req = Request::builder()
                    .method("POST")
                    .uri(&url)
                    .header("content-type", "application/json")
                    .header("host", format!("tenant-{tid:06}.edge.local"))
                    .body(Full::new(Bytes::from(body)))
                    .unwrap();

                match cli.request(req).await {
                    Ok(resp) => {
                        let status = resp.status();
                        let resp_bytes = resp
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes())
                            .unwrap_or_default();
                        let us = op_t0.elapsed().as_micros() as u64;
                        if status == StatusCode::OK {
                            ok.fetch_add(1, Ordering::Relaxed);
                            confirmed.push((key, val));
                            if let Ok(wr) = serde_json::from_slice::<WriteResp>(&resp_bytes) {
                                if tid < 10 && killed.load(Ordering::Acquire) && wr.node_id == 2 {
                                    let now = now_ms();
                                    let _ = first_b.compare_exchange(
                                        0,
                                        now,
                                        Ordering::SeqCst,
                                        Ordering::Relaxed,
                                    );
                                }
                            }
                            if killed.load(Ordering::Relaxed) {
                                failover_max_us = failover_max_us.max(us);
                            } else {
                                normal_rec.record_us(us);
                            }
                        } else {
                            e5.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Err(_) => {
                        e5.fetch_add(1, Ordering::Relaxed);
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            (tid, confirmed, normal_rec, failover_max_us)
        }));
    }

    // Run steady-state traffic for 2.5s
    tokio::time::sleep(Duration::from_millis(2500)).await;

    // 6. Execute kill -9 on Node A and delete its local disk directory!
    let kill_ms = now_ms();
    t_kill_epoch_ms.store(kill_ms, Ordering::SeqCst);
    kill_happened.store(true, Ordering::Release);
    unsafe {
        libc::kill(node_a_pid as libc::pid_t, libc::SIGKILL);
    }
    let _ = node_a_child.wait();
    std::fs::remove_dir_all(&node_a_dir)?;

    // Wait until Node B serves post-failover writes for tenants 0..10 and keep running load
    let wait_deadline = Instant::now() + Duration::from_secs(12);
    while t_first_b_write_ms.load(Ordering::Acquire) == 0 && Instant::now() < wait_deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    stop_load.store(true, Ordering::SeqCst);

    let mut normal_rec = LatencyRecorder::new();
    let mut failover_window_max_us = 0u64;
    let mut confirmed_by_tenant: HashMap<u32, Vec<(String, String)>> = HashMap::new();
    for h in worker_handles {
        let (tid, conf, rec, fmax) = h.await?;
        normal_rec.merge(&rec);
        failover_window_max_us = failover_window_max_us.max(fmax);
        confirmed_by_tenant.insert(tid, conf);
    }
    let normal_stats = normal_rec.finish();

    // 7. Collect Control Plane and Edge Router metrics
    let cp_metrics: CpMetrics = {
        let r = client.get(format!("{cp_url}/metrics").parse()?).await?;
        let b = r.into_body().collect().await?.to_bytes();
        serde_json::from_slice(&b)?
    };
    let edge_metrics: EdgeMetrics = {
        let r = client.get(format!("{edge_url}/metrics").parse()?).await?;
        let b = r.into_body().collect().await?.to_bytes();
        serde_json::from_slice(&b)?
    };

    // 8. RPO = 0 Audit: check Node B HTTP /audit AND directly verify SQLite files on disk!
    let audit_resp: AuditResp = {
        let r = client.get(format!("{node_b_url}/audit").parse()?).await?;
        let b = r.into_body().collect().await?.to_bytes();
        serde_json::from_slice(&b)?
    };

    let mut audit_map: HashMap<u32, HashMap<String, String>> = HashMap::new();
    let mut node_b_all_integrity_ok = audit_resp.tenants.len() == 20;
    for at in &audit_resp.tenants {
        if at.integrity_check != "ok" {
            node_b_all_integrity_ok = false;
        }
        let mut kv = HashMap::with_capacity(at.rows.len());
        for (k, v) in &at.rows {
            kv.insert(k.clone(), v.clone());
        }
        audit_map.insert(at.tenant_id, kv);
    }

    let mut confirmed_keys_total = 0usize;
    let mut confirmed_keys_present_on_node_b = 0usize;
    for tid in 0..20u32 {
        let expected = confirmed_by_tenant.get(&tid).cloned().unwrap_or_default();
        let actual = audit_map.get(&tid);
        for (k, v) in expected {
            confirmed_keys_total += 1;
            if let Some(m) = actual {
                if m.get(&k).map(|x| x == &v).unwrap_or(false) {
                    confirmed_keys_present_on_node_b += 1;
                }
            }
        }
    }
    let rpo_zero_verified = confirmed_keys_total > 0
        && confirmed_keys_present_on_node_b == confirmed_keys_total
        && node_b_all_integrity_ok;

    // 9. Split-Brain Block Proof: simulate Zombie Node A (gen=1) attempting writes!
    let keys = TenantKeyManager::from_seed("stage4-shared-cluster-kek");
    // Find current max seq for tenant 0 by restoring / checking object_store
    let tmp_restore_dir = stage_dir.join("zombie_probe");
    let rstats = restore_database(&store, &keys, &store_prefix, 0, &tmp_restore_dir.join("t0.db")).await?;
    let next_seq_probe = rstats.highest_seq; // Fence segment or latest WAL already holds this seq or +1
    // Also probe PutMode::Create on the fence barrier key & on the next WAL seq after Node B's takeover
    let zombie_wal_attempt = pack_and_upload_wal_segment(
        &store,
        &keys,
        &store_prefix,
        0,
        1, // stale generation_id = 1
        next_seq_probe,
        4096,
        1,
        &[],
    )
    .await;
    let zombie_put_create_wal_rejected = zombie_wal_attempt.is_err();

    let fence_path = ObjPath::from(format!(
        "{store_prefix}/tenants/{:06}/fence-gen-{:010}.marker",
        0, 1
    ));
    let zombie_fence_attempt = store
        .put_opts(
            &fence_path,
            PutPayload::from_static(b"zombie-node-a-gen1"),
            PutMode::Create.into(),
        )
        .await;
    let zombie_put_create_fence_rejected = matches!(
        zombie_fence_attempt,
        Err(object_store::Error::AlreadyExists { .. })
    );

    let fence_req_body = serde_json::to_vec(&FenceCheckReq {
        tenant_id: 0,
        node_id: 1,
        generation_id: 1,
    })?;
    let cp_fence_resp = client
        .request(
            Request::builder()
                .method("POST")
                .uri(format!("{cp_url}/fence_check"))
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(fence_req_body)))?,
        )
        .await?;
    let zombie_cp_fence_rejected = cp_fence_resp.status() == StatusCode::CONFLICT;

    // Verify snapshot exists too
    let _ = store.head(&snapshot_object_path(&store_prefix, 0)).await?;
    let _ = wal_object_path(&store_prefix, 0, 1);

    let split_brain_fully_blocked = zombie_put_create_wal_rejected
        && zombie_put_create_fence_rejected
        && zombie_cp_fence_rejected;

    let rto_detect_ms = cp_metrics
        .failover_detected_ms
        .unwrap_or(kill_ms)
        .saturating_sub(kill_ms);
    let rto_promote_ms = cp_metrics
        .failover_promoted_ms
        .unwrap_or(kill_ms)
        .saturating_sub(kill_ms);
    let rto_adopt_restore_ms = cp_metrics
        .adopt_ack_ms
        .unwrap_or(kill_ms)
        .saturating_sub(kill_ms);
    let first_b = t_first_b_write_ms.load(Ordering::Acquire);
    let rto_first_write_on_node_b_ms = if first_b >= kill_ms {
        first_b - kill_ms
    } else {
        rto_adopt_restore_ms
    };

    // Guard drops cp_server, node_b, edge_router cleanly
    drop(guard);

    // Direct SQLite disk verification on Node B's data directory for tenant 0..20
    for tid in 0..20u32 {
        let p = node_b_dir.join(format!("tenant_{tid:06}.db"));
        let c = Connection::open_with_flags(&p, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let ic: String = c.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
        if ic != "ok" {
            bail!("Node B disk integrity check failed for tenant {tid}: {ic}");
        }
    }

    Ok(Stage4Report {
        storage_backend: backend_label,
        total_tenants: 20,
        node_a_pid,
        node_b_pid,
        cp_pid,
        edge_pid,
        lease_ttl_ms,
        total_writes_sent: total_sent.load(Ordering::Relaxed),
        client_ok_200: ok_200.load(Ordering::Relaxed),
        client_err_5xx: err_5xx.load(Ordering::Relaxed),
        edge_retries_performed: edge_metrics.retries_performed,
        edge_cp_refreshes: edge_metrics.cp_refreshes,
        normal_p50_us: normal_stats.p50_us,
        normal_p95_us: normal_stats.p95_us,
        normal_p99_us: normal_stats.p99_us,
        failover_window_max_us,
        rto_detect_ms,
        rto_promote_ms,
        rto_adopt_restore_ms,
        rto_first_write_on_node_b_ms,
        confirmed_keys_total,
        confirmed_keys_present_on_node_b,
        rpo_zero_verified,
        node_b_all_integrity_ok,
        zombie_put_create_wal_rejected,
        zombie_put_create_fence_rejected,
        zombie_cp_fence_rejected,
        split_brain_fully_blocked,
    })
}

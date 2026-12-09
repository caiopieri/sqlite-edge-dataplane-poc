use crate::metrics::{LatencyRecorder, LatencyStats};
use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub const MSG_SNAPSHOT: u8 = 0x01;
pub const MSG_WAL_FRAMES: u8 = 0x02;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotWriteReq {
    pub tenant_id: u32,
    pub key: String,
    pub value: String,
    pub mode: String, // "s3_sync_wan" | "hot_replica"
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotWriteResp {
    pub ok: bool,
    pub node_id: u16,
    pub wal_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromoteResp {
    pub promoted: bool,
    pub role: String,
    pub promote_elapsed_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3AsyncStats {
    pub async_s3_uploaded: u64,
    pub async_s3_errors: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotAuditTenant {
    pub tenant_id: u32,
    pub integrity_check: String,
    pub rows: Vec<(String, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotAuditResp {
    pub node_id: u16,
    pub role: String,
    pub tenants: Vec<HotAuditTenant>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stage7Report {
    pub storage_backend: String,
    pub s3_wan_delay_ms: u64,
    pub s3_sync_wan_writes: usize,
    pub s3_sync_wan_latency: LatencyStats,
    pub hot_replica_writes: usize,
    pub hot_replica_latency: LatencyStats,
    pub write_p50_speedup_ratio: f64,
    pub write_p99_speedup_ratio: f64,
    pub failover_total_writes: usize,
    pub failover_ok_200: usize,
    pub failover_err_5xx: usize,
    pub edge_retries_performed: u64,
    pub node_b_promote_internal_us: u64,
    pub rto_first_write_on_node_b_ms: f64,
    pub rto_under_50ms: bool,
    pub confirmed_keys_total: usize,
    pub confirmed_keys_present_on_node_b: usize,
    pub rpo_zero_verified: bool,
    pub node_b_all_integrity_ok: bool,
    pub s3_async_segments_uploaded: u64,
    pub s3_async_errors: u64,
}

#[derive(Debug, Clone)]
pub struct Stage7Binaries {
    pub hot_standby_node: PathBuf,
    pub hot_edge_router: PathBuf,
}

impl Stage7Binaries {
    pub fn discover() -> Result<Self> {
        let exe = std::env::current_exe()?;
        let dir = exe.parent().ok_or_else(|| anyhow!("no exe parent"))?;
        let candidate_dirs = [
            Some(dir.to_path_buf()),
            dir.parent().map(|p| p.to_path_buf()),
        ];
        for c in candidate_dirs.into_iter().flatten() {
            let hn = c.join("hot_standby_node");
            let hr = c.join("hot_edge_router");
            if hn.exists() && hr.exists() {
                return Ok(Self {
                    hot_standby_node: hn,
                    hot_edge_router: hr,
                });
            }
        }
        bail!(
            "could not locate hot_standby_node/hot_edge_router next to {:?}",
            exe
        )
    }
}

struct ChildGuard(Vec<Child>);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        for c in &mut self.0 {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn alloc_free_port() -> Result<u16> {
    let l = StdTcpListener::bind("127.0.0.1:0")?;
    Ok(l.local_addr()?.port())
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
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn append_storage_args(cmd: &mut Command, cfg: &crate::storage::StorageConfig, prefix: &str) {
    cmd.arg("--store-prefix").arg(prefix);
    match cfg {
        crate::storage::StorageConfig::S3 {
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
        crate::storage::StorageConfig::LocalFs(dir) => {
            cmd.arg("--local-store").arg(dir);
        }
    }
}

pub async fn run_stage7_hot_standby(
    work_dir: &Path,
    storage_cfg: &crate::storage::StorageConfig,
    bins: &Stage7Binaries,
) -> Result<Stage7Report> {
    let stage_dir = work_dir.join("stage7");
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

    let (_, backend_label) = crate::storage::build_object_store(storage_cfg).await?;
    let store_prefix = format!(
        "stage7-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
    );

    let num_tenants = 4u32;
    let s3_wan_delay_ms = 30u64;

    let node_b_http_port = alloc_free_port()?;
    let node_b_wal_port = alloc_free_port()?;
    let node_a_http_port = alloc_free_port()?;
    let edge_port = alloc_free_port()?;

    let node_a_url = format!("http://127.0.0.1:{node_a_http_port}");
    let node_b_url = format!("http://127.0.0.1:{node_b_http_port}");
    let node_b_wal_addr = format!("127.0.0.1:{node_b_wal_port}");
    let edge_url = format!("http://127.0.0.1:{edge_port}");

    let mut guard = ChildGuard(Vec::new());

    // 1. Spawn Node B (Hot Standby) first so WAL TCP listener is ready
    let mut cmd_b = Command::new(&bins.hot_standby_node);
    cmd_b
        .arg("--role")
        .arg("standby")
        .arg("--node-id")
        .arg("2")
        .arg("--listen")
        .arg(format!("127.0.0.1:{node_b_http_port}"))
        .arg("--wal-listen")
        .arg(&node_b_wal_addr)
        .arg("--data-dir")
        .arg(&node_b_dir)
        .arg("--tenants")
        .arg(num_tenants.to_string())
        .arg("--s3-wan-delay-ms")
        .arg("0")
        .stdout(Stdio::from(std::fs::File::create(logs_dir.join("node_b.log"))?))
        .stderr(Stdio::from(std::fs::File::create(logs_dir.join("node_b.err.log"))?));
    append_storage_args(&mut cmd_b, storage_cfg, &store_prefix);
    let node_b_child = cmd_b.spawn().context("spawn hot_standby_node B")?;
    guard.0.push(node_b_child);
    wait_http_ready(&format!("{node_b_url}/health"), Duration::from_secs(15)).await?;

    // 2. Spawn Node A (Primary) streaming WAL over TCP_NODELAY to Node B + async MinIO S3
    let mut cmd_a = Command::new(&bins.hot_standby_node);
    cmd_a
        .arg("--role")
        .arg("primary")
        .arg("--node-id")
        .arg("1")
        .arg("--listen")
        .arg(format!("127.0.0.1:{node_a_http_port}"))
        .arg("--standby-wal-addr")
        .arg(&node_b_wal_addr)
        .arg("--data-dir")
        .arg(&node_a_dir)
        .arg("--tenants")
        .arg(num_tenants.to_string())
        .arg("--s3-wan-delay-ms")
        .arg(s3_wan_delay_ms.to_string())
        .stdout(Stdio::from(std::fs::File::create(logs_dir.join("node_a.log"))?))
        .stderr(Stdio::from(std::fs::File::create(logs_dir.join("node_a.err.log"))?));
    append_storage_args(&mut cmd_a, storage_cfg, &store_prefix);
    let mut node_a_child = cmd_a.spawn().context("spawn hot_standby_node A")?;
    let node_a_pid = node_a_child.id();

    let ready_a = wait_http_ready(&format!("{node_a_url}/health"), Duration::from_secs(15)).await;
    if let Err(e) = ready_a {
        let _ = node_a_child.kill();
        let _ = node_a_child.wait();
        return Err(e);
    }

    // 3. Spawn Hot Edge Router
    let edge_child = Command::new(&bins.hot_edge_router)
        .arg("--listen")
        .arg(format!("127.0.0.1:{edge_port}"))
        .arg("--primary-url")
        .arg(&node_a_url)
        .arg("--standby-url")
        .arg(&node_b_url)
        .stdout(Stdio::from(std::fs::File::create(logs_dir.join("edge.log"))?))
        .stderr(Stdio::from(std::fs::File::create(logs_dir.join("edge.err.log"))?))
        .spawn()
        .context("spawn hot_edge_router")?;
    guard.0.push(edge_child);
    wait_http_ready(&format!("{edge_url}/health"), Duration::from_secs(10)).await?;

    let client = Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(30))
        .build_http::<Full<Bytes>>();

    // Track ALL confirmed writes per tenant across both phases so RPO=0 audits everything
    let mut confirmed_all: HashMap<u32, Vec<(String, String)>> = HashMap::new();

    // Part A1: Measure S3 Sync WAN (30ms simulated WAN delay + real MinIO PutMode::Create)
    let s3_sync_wan_writes = 40usize;
    let mut wan_rec = LatencyRecorder::new();
    for i in 0..s3_sync_wan_writes {
        let tid = (i as u32) % num_tenants;
        let k = format!("wan-{i:04}");
        let v = format!("val-wan-{i:04}");
        let body = serde_json::to_vec(&HotWriteReq {
            tenant_id: tid,
            key: k.clone(),
            value: v.clone(),
            mode: "s3_sync_wan".into(),
        })?;
        let t0 = Instant::now();
        let req = Request::builder()
            .method("POST")
            .uri(format!("{edge_url}/write"))
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(body)))?;
        let resp = client.request(req).await?;
        assert_eq!(resp.status(), StatusCode::OK);
        let _ = resp.into_body().collect().await?;
        wan_rec.record_us(t0.elapsed().as_micros() as u64);
        confirmed_all.entry(tid).or_default().push((k, v));
    }
    let s3_sync_wan_latency = wan_rec.finish();

    // Part A2: Measure Hot Standby Sync + S3 Async (TCP WAL sync to Node B, async S3 upload)
    let hot_replica_writes = 200usize;
    let mut hot_rec = LatencyRecorder::new();
    for i in 0..hot_replica_writes {
        let tid = (i as u32) % num_tenants;
        let k = format!("hot-{i:04}");
        let v = format!("val-hot-{i:04}");
        let body = serde_json::to_vec(&HotWriteReq {
            tenant_id: tid,
            key: k.clone(),
            value: v.clone(),
            mode: "hot_replica".into(),
        })?;
        let t0 = Instant::now();
        let req = Request::builder()
            .method("POST")
            .uri(format!("{edge_url}/write"))
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(body)))?;
        let resp = client.request(req).await?;
        assert_eq!(resp.status(), StatusCode::OK);
        let _ = resp.into_body().collect().await?;
        hot_rec.record_us(t0.elapsed().as_micros() as u64);
        confirmed_all.entry(tid).or_default().push((k, v));
    }
    let hot_replica_latency = hot_rec.finish();

    // Part B: Continuous parallel write traffic + kill -9 Node A -> measure sub-50ms RTO!
    let stop_load = Arc::new(AtomicBool::new(false));
    let killed = Arc::new(AtomicBool::new(false));
    let t_kill_anchor = Arc::new(std::sync::Mutex::new(None::<Instant>));
    let first_b_elapsed_ns = Arc::new(AtomicU64::new(0));
    let failover_total = Arc::new(AtomicUsize::new(0));
    let failover_ok = Arc::new(AtomicUsize::new(0));
    let failover_5xx = Arc::new(AtomicUsize::new(0));

    let mut handles = Vec::with_capacity(num_tenants as usize);
    for tid in 0..num_tenants {
        let cli = client.clone();
        let stop = Arc::clone(&stop_load);
        let kflag = Arc::clone(&killed);
        let anchor = Arc::clone(&t_kill_anchor);
        let first_b = Arc::clone(&first_b_elapsed_ns);
        let tot = Arc::clone(&failover_total);
        let ok = Arc::clone(&failover_ok);
        let e5 = Arc::clone(&failover_5xx);
        let url = format!("{edge_url}/write");

        handles.push(tokio::spawn(async move {
            let mut confirmed = Vec::new();
            let mut seq = 0u64;
            while !stop.load(Ordering::Relaxed) {
                seq += 1;
                let k = format!("fo-t{tid}-{seq:05}");
                let v = format!("fo-val-{tid}-{seq:05}");
                let body = serde_json::to_vec(&HotWriteReq {
                    tenant_id: tid,
                    key: k.clone(),
                    value: v.clone(),
                    mode: "hot_replica".into(),
                })
                .unwrap();
                tot.fetch_add(1, Ordering::Relaxed);
                let req = Request::builder()
                    .method("POST")
                    .uri(&url)
                    .header("content-type", "application/json")
                    .body(Full::new(Bytes::from(body)))
                    .unwrap();

                match cli.request(req).await {
                    Ok(resp) if resp.status() == StatusCode::OK => {
                        let bytes = resp
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes())
                            .unwrap_or_default();
                        ok.fetch_add(1, Ordering::Relaxed);
                        confirmed.push((k, v));
                        if kflag.load(Ordering::Acquire) {
                            if let Ok(wr) = serde_json::from_slice::<HotWriteResp>(&bytes) {
                                if wr.node_id == 2 && first_b.load(Ordering::Relaxed) == 0 {
                                    if let Some(t0) = *anchor.lock().unwrap() {
                                        let ns = t0.elapsed().as_nanos().max(1) as u64;
                                        let _ = first_b.compare_exchange(
                                            0,
                                            ns,
                                            Ordering::SeqCst,
                                            Ordering::Relaxed,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    _ => {
                        e5.fetch_add(1, Ordering::Relaxed);
                    }
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            (tid, confirmed)
        }));
    }

    // Run traffic for 1.2s so async S3 uploader has active work too
    tokio::time::sleep(Duration::from_millis(1200)).await;

    // Kill Node A with SIGKILL (kill -9) and wipe its directory!
    {
        let mut g = t_kill_anchor.lock().unwrap();
        *g = Some(Instant::now());
    }
    killed.store(true, Ordering::Release);
    unsafe {
        libc::kill(node_a_pid as libc::pid_t, libc::SIGKILL);
    }
    let _ = node_a_child.wait();
    std::fs::remove_dir_all(&node_a_dir)?;

    let wait_b = Instant::now() + Duration::from_secs(5);
    while first_b_elapsed_ns.load(Ordering::Acquire) == 0 && Instant::now() < wait_b {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(1000)).await;
    stop_load.store(true, Ordering::SeqCst);

    for h in handles {
        let (tid, conf) = h.await?;
        confirmed_all.entry(tid).or_default().extend(conf);
    }

    // Give background S3 uploader on Node B a brief moment to drain queued async segments
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Fetch metrics & audit from Node B and Edge Router
    let edge_metrics: serde_json::Value = {
        let r = client.get(format!("{edge_url}/metrics").parse()?).await?;
        serde_json::from_slice(&r.into_body().collect().await?.to_bytes())?
    };
    let s3_stats: S3AsyncStats = {
        let r = client.get(format!("{node_b_url}/s3_stats").parse()?).await?;
        serde_json::from_slice(&r.into_body().collect().await?.to_bytes())?
    };
    let promote_us = edge_metrics
        .get("promote_elapsed_us")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let edge_retries = edge_metrics
        .get("retries_performed")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);

    let audit: HotAuditResp = {
        let r = client.get(format!("{node_b_url}/audit").parse()?).await?;
        serde_json::from_slice(&r.into_body().collect().await?.to_bytes())?
    };

    let mut actual_map: HashMap<u32, HashMap<String, String>> = HashMap::new();
    let mut node_b_all_integrity_ok = audit.tenants.len() == num_tenants as usize;
    for t in &audit.tenants {
        if t.integrity_check != "ok" {
            node_b_all_integrity_ok = false;
        }
        let mut m = HashMap::with_capacity(t.rows.len());
        for (k, v) in &t.rows {
            m.insert(k.clone(), v.clone());
        }
        actual_map.insert(t.tenant_id, m);
    }

    let mut confirmed_keys_total = 0usize;
    let mut confirmed_keys_present_on_node_b = 0usize;
    for (tid, pairs) in confirmed_all {
        let m = actual_map.get(&tid);
        for (k, v) in pairs {
            confirmed_keys_total += 1;
            if let Some(map) = m {
                if map.get(&k).map(|x| x == &v).unwrap_or(false) {
                    confirmed_keys_present_on_node_b += 1;
                }
            }
        }
    }
    let rpo_zero_verified = confirmed_keys_total > 0
        && confirmed_keys_present_on_node_b == confirmed_keys_total
        && node_b_all_integrity_ok;

    let rto_first_write_on_node_b_ms =
        first_b_elapsed_ns.load(Ordering::Acquire) as f64 / 1_000_000.0;
    let rto_under_50ms = rto_first_write_on_node_b_ms > 0.0 && rto_first_write_on_node_b_ms < 50.0;

    // Also count S3 objects created under stage7 prefix (from both Node A pre-kill and Node B post-promote)
    let (store, _) = crate::storage::build_object_store(storage_cfg).await?;
    let list_pref = object_store::path::Path::from(format!("{store_prefix}/"));
    let objs: Vec<_> = futures::TryStreamExt::try_collect(store.list(Some(&list_pref))).await?;
    let wal_objs_in_s3 = objs
        .iter()
        .filter(|m| m.location.to_string().contains("wal-"))
        .count() as u64;

    drop(guard);

    Ok(Stage7Report {
        storage_backend: backend_label,
        s3_wan_delay_ms,
        s3_sync_wan_writes,
        s3_sync_wan_latency: s3_sync_wan_latency.clone(),
        hot_replica_writes,
        hot_replica_latency: hot_replica_latency.clone(),
        write_p50_speedup_ratio: s3_sync_wan_latency.p50_us as f64
            / hot_replica_latency.p50_us.max(1) as f64,
        write_p99_speedup_ratio: s3_sync_wan_latency.p99_us as f64
            / hot_replica_latency.p99_us.max(1) as f64,
        failover_total_writes: failover_total.load(Ordering::Relaxed),
        failover_ok_200: failover_ok.load(Ordering::Relaxed),
        failover_err_5xx: failover_5xx.load(Ordering::Relaxed),
        edge_retries_performed: edge_retries,
        node_b_promote_internal_us: promote_us,
        rto_first_write_on_node_b_ms,
        rto_under_50ms,
        confirmed_keys_total,
        confirmed_keys_present_on_node_b,
        rpo_zero_verified,
        node_b_all_integrity_ok,
        s3_async_segments_uploaded: wal_objs_in_s3.max(s3_stats.async_s3_uploaded),
        s3_async_errors: s3_stats.async_s3_errors,
    })
}

use crate::metrics::{LatencyRecorder, LatencyStats};
use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto as hyper_server_auto;
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::Notify;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PingoraEdgeMetrics {
    pub num_domains: usize,
    pub max_rps: isize,
    pub allowed_total: u64,
    pub rate_limited_429: u64,
    pub swap_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stage10Report {
    pub num_domains: usize,
    pub pingora_max_rps_per_tenant: isize,
    pub pingora_rss_100k_domains_mb: f64,
    pub direct_backend_latency: LatencyStats,
    pub pingora_clean_latency: LatencyStats,
    pub pingora_added_p50_us: i64,
    pub pingora_added_p99_us: i64,
    pub flood_normal_requests: usize,
    pub flood_normal_200: usize,
    pub flood_normal_429: usize,
    pub flood_normal_5xx: usize,
    pub flood_normal_latency: LatencyStats,
    pub flood_abusive_requests: usize,
    pub flood_abusive_200: usize,
    pub flood_abusive_429: usize,
    pub flood_abusive_5xx: usize,
    pub normal_hits_backend_a: usize,
    pub normal_hits_backend_b: usize,
    pub live_swap_zero_5xx_verified: bool,
}

pub fn discover_pingora_edge_bin() -> Result<PathBuf> {
    let exe = std::env::current_exe()?;
    let dir = exe.parent().ok_or_else(|| anyhow!("no exe parent"))?;
    for c in [Some(dir.to_path_buf()), dir.parent().map(|p| p.to_path_buf())]
        .into_iter()
        .flatten()
    {
        let p = c.join("pingora_edge");
        if p.exists() {
            return Ok(p);
        }
    }
    bail!("could not locate pingora_edge binary next to {:?}", exe)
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

fn read_pid_rss_mb(pid: u32) -> f64 {
    let path = format!("/proc/{pid}/status");
    if let Ok(text) = std::fs::read_to_string(path) {
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                if let Some(kb_str) = rest.split_whitespace().next() {
                    if let Ok(kb) = kb_str.parse::<u64>() {
                        return kb as f64 / 1024.0;
                    }
                }
            }
        }
    }
    0.0
}

async fn spawn_simple_backend(tag: &'static str) -> Result<(SocketAddr, Arc<Notify>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let stop = Arc::new(Notify::new());
    let stop_rx = Arc::clone(&stop);

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop_rx.notified() => break,
                res = listener.accept() => {
                    if let Ok((stream, _)) = res {
                        let _ = stream.set_nodelay(true);
                        tokio::spawn(async move {
                            let svc = service_fn(move |_req: Request<Incoming>| async move {
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .body(Full::new(Bytes::from(tag)))
                                        .unwrap(),
                                )
                            });
                            let _ = hyper_server_auto::Builder::new(TokioExecutor::new())
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        });
                    }
                }
            }
        }
    });
    Ok((addr, stop))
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
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

pub async fn run_stage10(work_dir: &Path, pingora_bin: &Path) -> Result<Stage10Report> {
    let stage_dir = work_dir.join("stage10");
    if stage_dir.exists() {
        std::fs::remove_dir_all(&stage_dir)?;
    }
    std::fs::create_dir_all(&stage_dir)?;
    let logs_dir = stage_dir.join("logs");
    std::fs::create_dir_all(&logs_dir)?;

    let (back_a_addr, back_a_stop) = spawn_simple_backend("backend-a").await?;
    let (back_b_addr, back_b_stop) = spawn_simple_backend("backend-b").await?;

    let proxy_port = alloc_free_port()?;
    let admin_port = alloc_free_port()?;
    let proxy_addr = format!("127.0.0.1:{proxy_port}");
    let admin_addr = format!("127.0.0.1:{admin_port}");
    let num_domains = 100_000usize;
    let max_rps = 150isize;

    let mut guard = ChildGuard(Vec::new());
    let child = Command::new(pingora_bin)
        .arg("--listen")
        .arg(&proxy_addr)
        .arg("--admin-listen")
        .arg(&admin_addr)
        .arg("--backend-a")
        .arg(back_a_addr.to_string())
        .arg("--backend-b")
        .arg(back_b_addr.to_string())
        .arg("--num-domains")
        .arg(num_domains.to_string())
        .arg("--max-rps")
        .arg(max_rps.to_string())
        .stdout(Stdio::from(std::fs::File::create(logs_dir.join("pingora.log"))?))
        .stderr(Stdio::from(std::fs::File::create(logs_dir.join("pingora.err.log"))?))
        .spawn()
        .context("spawn pingora_edge")?;
    let pingora_pid = child.id();
    guard.0.push(child);

    wait_http_ready(&format!("http://{admin_addr}/health"), Duration::from_secs(15)).await?;
    // Ensure Pingora TCP listener is bound and accepting requests too
    wait_http_ready(&format!("http://{proxy_addr}/ping"), Duration::from_secs(15)).await?;

    let pingora_rss_100k_domains_mb = read_pid_rss_mb(pingora_pid);

    let client = Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(30))
        .build_http::<Full<Bytes>>();

    // 1. Direct Backend A latency baseline (400 requests)
    let mut direct_rec = LatencyRecorder::new();
    let direct_uri: http::Uri = format!("http://{back_a_addr}/query").parse()?;
    for _ in 0..400 {
        let t0 = Instant::now();
        let resp = client.get(direct_uri.clone()).await?;
        assert_eq!(resp.status(), StatusCode::OK);
        let _ = resp.into_body().collect().await?;
        direct_rec.record_us(t0.elapsed().as_micros().max(1) as u64);
    }
    let direct_backend_latency = direct_rec.finish();

    // 2. Clean Pingora proxy latency (without abusive flood: 400 requests across 8 normal tenants)
    let mut clean_rec = LatencyRecorder::new();
    let proxy_uri: http::Uri = format!("http://{proxy_addr}/query").parse()?;
    for i in 0..400usize {
        let tid = i % 8;
        let t0 = Instant::now();
        let req = Request::builder()
            .method("GET")
            .uri(proxy_uri.clone())
            .header("host", format!("tenant-{tid:06}.edge.local"))
            .body(Full::new(Bytes::new()))?;
        let resp = client.request(req).await?;
        assert_eq!(resp.status(), StatusCode::OK);
        let _ = resp.into_body().collect().await?;
        clean_rec.record_us(t0.elapsed().as_micros().max(1) as u64);
    }
    let pingora_clean_latency = clean_rec.finish();

    // Sleep briefly so rate limiter window resets cleanly before Phase 3 flood
    tokio::time::sleep(Duration::from_millis(1100)).await;

    // 3. Concurrent Flood + Live ArcSwap migration at t=1.8s:
    //    - 8 normal tenants (~33 req/s each << 150 max_rps)
    //    - 1 abusive tenant (tenant-000999) across 6 tasks blasting at max speed (>> 150 max_rps)
    let stop_flood = Arc::new(AtomicBool::new(false));
    let norm_total = Arc::new(AtomicUsize::new(0));
    let norm_200 = Arc::new(AtomicUsize::new(0));
    let norm_429 = Arc::new(AtomicUsize::new(0));
    let norm_5xx = Arc::new(AtomicUsize::new(0));
    let hits_a = Arc::new(AtomicUsize::new(0));
    let hits_b = Arc::new(AtomicUsize::new(0));

    let ab_total = Arc::new(AtomicUsize::new(0));
    let ab_200 = Arc::new(AtomicUsize::new(0));
    let ab_429 = Arc::new(AtomicUsize::new(0));
    let ab_5xx = Arc::new(AtomicUsize::new(0));

    let mut norm_handles = Vec::with_capacity(8);
    for tid in 0..8usize {
        let cli = client.clone();
        let stop = Arc::clone(&stop_flood);
        let tot = Arc::clone(&norm_total);
        let c200 = Arc::clone(&norm_200);
        let c429 = Arc::clone(&norm_429);
        let c5xx = Arc::clone(&norm_5xx);
        let ha = Arc::clone(&hits_a);
        let hb = Arc::clone(&hits_b);
        let uri = proxy_uri.clone();
        let host = format!("tenant-{tid:06}.edge.local");

        norm_handles.push(tokio::spawn(async move {
            let mut rec = LatencyRecorder::new();
            while !stop.load(Ordering::Relaxed) {
                tot.fetch_add(1, Ordering::Relaxed);
                let t0 = Instant::now();
                let req = Request::builder()
                    .method("GET")
                    .uri(uri.clone())
                    .header("host", &host)
                    .body(Full::new(Bytes::new()))
                    .unwrap();
                match cli.request(req).await {
                    Ok(resp) => {
                        let st = resp.status();
                        let b = resp
                            .into_body()
                            .collect()
                            .await
                            .map(|x| x.to_bytes())
                            .unwrap_or_default();
                        let us = t0.elapsed().as_micros().max(1) as u64;
                        if st == StatusCode::OK {
                            c200.fetch_add(1, Ordering::Relaxed);
                            rec.record_us(us);
                            if b.as_ref() == b"backend-a" {
                                ha.fetch_add(1, Ordering::Relaxed);
                            } else if b.as_ref() == b"backend-b" {
                                hb.fetch_add(1, Ordering::Relaxed);
                            }
                        } else if st == StatusCode::TOO_MANY_REQUESTS {
                            c429.fetch_add(1, Ordering::Relaxed);
                        } else {
                            c5xx.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Err(_) => {
                        c5xx.fetch_add(1, Ordering::Relaxed);
                    }
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            rec
        }));
    }

    let mut ab_handles = Vec::with_capacity(6);
    for _ in 0..6 {
        let cli = client.clone();
        let stop = Arc::clone(&stop_flood);
        let tot = Arc::clone(&ab_total);
        let c200 = Arc::clone(&ab_200);
        let c429 = Arc::clone(&ab_429);
        let c5xx = Arc::clone(&ab_5xx);
        let uri = proxy_uri.clone();

        ab_handles.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                tot.fetch_add(1, Ordering::Relaxed);
                let req = Request::builder()
                    .method("GET")
                    .uri(uri.clone())
                    .header("host", "tenant-000999.edge.local")
                    .body(Full::new(Bytes::new()))
                    .unwrap();
                match cli.request(req).await {
                    Ok(resp) => {
                        let st = resp.status();
                        let _ = resp.into_body().collect().await;
                        if st == StatusCode::OK {
                            c200.fetch_add(1, Ordering::Relaxed);
                        } else if st == StatusCode::TOO_MANY_REQUESTS {
                            c429.fetch_add(1, Ordering::Relaxed);
                        } else {
                            c5xx.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Err(_) => {
                        c5xx.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
    }

    tokio::time::sleep(Duration::from_millis(1800)).await;

    // Trigger live ArcSwap route migration across all 100k domains: Backend A -> Backend B!
    let swap_resp = client
        .request(
            Request::builder()
                .method("POST")
                .uri(format!("http://{admin_addr}/swap"))
                .body(Full::new(Bytes::new()))?,
        )
        .await?;
    assert!(swap_resp.status().is_success());

    tokio::time::sleep(Duration::from_millis(1800)).await;
    stop_flood.store(true, Ordering::SeqCst);

    let mut norm_rec = LatencyRecorder::new();
    for h in norm_handles {
        norm_rec.merge(&h.await?);
    }
    for h in ab_handles {
        let _ = h.await;
    }
    let flood_normal_latency = norm_rec.finish();

    let fn_200 = norm_200.load(Ordering::Relaxed);
    let fn_429 = norm_429.load(Ordering::Relaxed);
    let fn_5xx = norm_5xx.load(Ordering::Relaxed);
    let fa_429 = ab_429.load(Ordering::Relaxed);
    let fa_5xx = ab_5xx.load(Ordering::Relaxed);
    let ha = hits_a.load(Ordering::Relaxed);
    let hb = hits_b.load(Ordering::Relaxed);

    drop(guard);
    back_a_stop.notify_waiters();
    back_b_stop.notify_waiters();

    Ok(Stage10Report {
        num_domains,
        pingora_max_rps_per_tenant: max_rps,
        pingora_rss_100k_domains_mb,
        direct_backend_latency: direct_backend_latency.clone(),
        pingora_clean_latency: pingora_clean_latency.clone(),
        pingora_added_p50_us: (pingora_clean_latency.p50_us as i64)
            - (direct_backend_latency.p50_us as i64),
        pingora_added_p99_us: (pingora_clean_latency.p99_us as i64)
            - (direct_backend_latency.p99_us as i64),
        flood_normal_requests: norm_total.load(Ordering::Relaxed),
        flood_normal_200: fn_200,
        flood_normal_429: fn_429,
        flood_normal_5xx: fn_5xx,
        flood_normal_latency,
        flood_abusive_requests: ab_total.load(Ordering::Relaxed),
        flood_abusive_200: ab_200.load(Ordering::Relaxed),
        flood_abusive_429: fa_429,
        flood_abusive_5xx: fa_5xx,
        normal_hits_backend_a: ha,
        normal_hits_backend_b: hb,
        live_swap_zero_5xx_verified: fn_5xx == 0 && fa_5xx == 0 && ha > 0 && hb > 0,
    })
}

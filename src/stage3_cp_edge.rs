use crate::metrics::{trim_allocator, LatencyRecorder, ProcMemStats};
use anyhow::{anyhow, bail, Result};
use arc_swap::ArcSwap;
use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto as hyper_server_auto;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::Notify;

#[repr(C)]
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct CompactLease {
    pub node_id: u16,
    pub flags: u16,
    pub generation_id: u32,
    pub lease_exp_ms: u64,
}

const _: () = assert!(std::mem::size_of::<CompactLease>() == 16);

pub struct CompactControlPlane {
    pub leases: Vec<CompactLease>,
    pub node_tenants: Vec<Vec<u32>>,
}

impl CompactControlPlane {
    pub fn new(num_tenants: usize, num_nodes: usize, initial_exp_ms: u64) -> Self {
        let mut leases = Vec::with_capacity(num_tenants);
        let mut node_tenants = vec![Vec::new(); num_nodes];
        for tid in 0..num_tenants {
            let nid = (tid % num_nodes) as u16;
            leases.push(CompactLease {
                node_id: nid,
                flags: 1, // active
                generation_id: 1,
                lease_exp_ms: initial_exp_ms,
            });
            node_tenants[nid as usize].push(tid as u32);
        }
        Self {
            leases,
            node_tenants,
        }
    }

    pub fn heartbeat_node(&mut self, node_id: u16, new_exp_ms: u64) -> usize {
        let tenants = &self.node_tenants[node_id as usize];
        let mut renewed = 0usize;
        for &tid in tenants {
            let entry = &mut self.leases[tid as usize];
            if entry.node_id == node_id {
                entry.lease_exp_ms = new_exp_ms;
                renewed += 1;
            }
        }
        renewed
    }

    pub fn promote_tenant(&mut self, tenant_id: u32, new_node_id: u16, new_exp_ms: u64) -> u32 {
        let entry = &mut self.leases[tenant_id as usize];
        entry.node_id = new_node_id;
        entry.generation_id += 1;
        entry.lease_exp_ms = new_exp_ms;
        self.node_tenants[new_node_id as usize].push(tenant_id);
        entry.generation_id
    }

    pub fn check_fence(&self, tenant_id: u32, node_id: u16, generation_id: u32) -> bool {
        if let Some(entry) = self.leases.get(tenant_id as usize) {
            entry.node_id == node_id && entry.generation_id == generation_id
        } else {
            false
        }
    }
}

#[derive(Clone)]
struct NaiveLease {
    _tenant_id: String,
    node_addr: String,
    _generation_id: u64,
    lease_exp_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseScaleBenchmark {
    pub num_tenants: usize,
    pub num_nodes: usize,
    pub compact_rss_delta_mb: f64,
    pub compact_bytes_per_tenant: f64,
    pub compact_heartbeat_round_ms: f64,
    pub traditional_rss_delta_mb: f64,
    pub traditional_bytes_per_tenant: f64,
    pub traditional_heartbeat_round_ms: f64,
    pub ram_savings_ratio: f64,
    pub cpu_speedup_ratio: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EdgeRouterMetrics {
    pub num_domains: usize,
    pub rss_delta_mb: f64,
    pub bytes_per_domain: f64,
    pub arcswap_lookup_ns_mean: f64,
    pub arcswap_lookup_ns_p50: u64,
    pub arcswap_lookup_ns_p95: u64,
    pub arcswap_lookup_ns_p99: u64,
    pub rwlock_lookup_ns_mean: f64,
    pub rwlock_lookup_ns_p50: u64,
    pub rwlock_lookup_ns_p95: u64,
    pub rwlock_lookup_ns_p99: u64,
    pub lookup_speedup_ratio: f64,
    pub hot_path_requests: usize,
    pub hot_path_cp_calls: u64,
    pub not_owner_retry_status: u16,
    pub node_drop_retry_status: u16,
    pub transparent_retries_succeeded: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stage3Report {
    pub lease_scales: Vec<LeaseScaleBenchmark>,
    pub fencing_stale_gen_rejected: bool,
    pub edge_router: EdgeRouterMetrics,
}

fn bench_lease_scale(num_tenants: usize, num_nodes: usize) -> LeaseScaleBenchmark {
    trim_allocator();
    let mem_before_c = ProcMemStats::read();
    let mut cp = CompactControlPlane::new(num_tenants, num_nodes, 10_000);
    // Touch pages so RSS reflects real allocated memory
    let t0 = Instant::now();
    let mut total_renewed = 0usize;
    for nid in 0..num_nodes as u16 {
        total_renewed += cp.heartbeat_node(nid, 20_000 + nid as u64);
    }
    let compact_heartbeat_round_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(total_renewed, num_tenants);

    let mem_after_c = ProcMemStats::read();
    let compact_rss_delta_kb = mem_after_c.vm_rss_kb.saturating_sub(mem_before_c.vm_rss_kb);
    let compact_rss_delta_mb = compact_rss_delta_kb as f64 / 1024.0;
    let compact_bytes_per_tenant = (compact_rss_delta_kb as f64 * 1024.0) / num_tenants as f64;

    drop(cp);
    trim_allocator();

    // Traditional HashMap<String, NaiveLease> with per-tenant heartbeat updates
    let mem_before_t = ProcMemStats::read();
    let mut naive: HashMap<String, NaiveLease> = HashMap::with_capacity(num_tenants);
    for tid in 0..num_tenants {
        let key = format!("tenant-{tid:07}");
        let node_addr = format!("http://10.0.0.{}:9001", (tid % num_nodes) + 1);
        naive.insert(
            key.clone(),
            NaiveLease {
                _tenant_id: key,
                node_addr,
                _generation_id: 1,
                lease_exp_ms: 10_000,
            },
        );
    }
    let mem_after_t = ProcMemStats::read();
    let trad_rss_delta_kb = mem_after_t.vm_rss_kb.saturating_sub(mem_before_t.vm_rss_kb);
    let traditional_rss_delta_mb = trad_rss_delta_kb as f64 / 1024.0;
    let traditional_bytes_per_tenant = (trad_rss_delta_kb as f64 * 1024.0) / num_tenants as f64;
    let keys: Vec<String> = naive.keys().cloned().collect();

    let tt0 = Instant::now();
    let mut trad_renewed = 0usize;
    for k in &keys {
        if let Some(entry) = naive.get_mut(k) {
            entry.lease_exp_ms = 20_000;
            let _ = &entry.node_addr;
            trad_renewed += 1;
        }
    }
    let traditional_heartbeat_round_ms = tt0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(trad_renewed, num_tenants);

    drop(keys);
    drop(naive);
    trim_allocator();

    let ram_savings_ratio = traditional_rss_delta_mb / compact_rss_delta_mb.max(0.01);
    let cpu_speedup_ratio = traditional_heartbeat_round_ms / compact_heartbeat_round_ms.max(0.001);

    LeaseScaleBenchmark {
        num_tenants,
        num_nodes,
        compact_rss_delta_mb,
        compact_bytes_per_tenant,
        compact_heartbeat_round_ms,
        traditional_rss_delta_mb,
        traditional_bytes_per_tenant,
        traditional_heartbeat_round_ms,
        ram_savings_ratio,
        cpu_speedup_ratio,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteEntry {
    pub tenant_id: u32,
    pub node_idx: u16,
    pub generation_id: u32,
}

#[derive(Debug, Clone)]
pub struct RoutingTable {
    pub domains: FxHashMap<Box<str>, RouteEntry>,
    pub nodes: Vec<String>,
    pub version: u64,
}

async fn run_edge_router_bench() -> Result<EdgeRouterMetrics> {
    let num_domains = 100_000usize;
    let nodes = vec![
        "http://127.0.0.1:18081".to_string(),
        "http://127.0.0.1:18082".to_string(),
    ];

    trim_allocator();
    let mem_before = ProcMemStats::read();

    let mut domains: FxHashMap<Box<str>, RouteEntry> =
        FxHashMap::with_capacity_and_hasher(num_domains, Default::default());
    let mut sample_keys = Vec::with_capacity(1024);
    for i in 0..num_domains {
        let dom: Box<str> = format!("tenant-{i:06}.edge.local").into_boxed_str();
        if i < 1024 {
            sample_keys.push(dom.to_string());
        }
        domains.insert(
            dom,
            RouteEntry {
                tenant_id: i as u32,
                node_idx: (i % 2) as u16,
                generation_id: 1,
            },
        );
    }

    let mem_after = ProcMemStats::read();
    let rss_delta_kb = mem_after.vm_rss_kb.saturating_sub(mem_before.vm_rss_kb);
    let rss_delta_mb = rss_delta_kb as f64 / 1024.0;
    let bytes_per_domain = (rss_delta_kb as f64 * 1024.0) / num_domains as f64;

    let arc_table = Arc::new(ArcSwap::from_pointee(RoutingTable {
        domains: domains.clone(),
        nodes: nodes.clone(),
        version: 1,
    }));

    // Build RwLock baseline over the same domain keys
    let mut rw_map = HashMap::with_capacity(num_domains);
    for (k, v) in &domains {
        rw_map.insert(k.to_string(), v.clone());
    }
    let rw_table = Arc::new(RwLock::new(rw_map));
    let keys_arc = Arc::new(sample_keys);

    // Concurrent lookup benchmark: 4 readers + periodic writer contention
    let stop_flag = Arc::new(AtomicBool::new(false));
    let stop_w = Arc::clone(&stop_flag);
    let arc_w = Arc::clone(&arc_table);
    let writer_arc = std::thread::spawn(move || {
        let mut ver = 2u64;
        while !stop_w.load(Ordering::Relaxed) {
            let snap = arc_w.load();
            let mut next = (**snap).clone();
            next.version = ver;
            ver += 1;
            arc_w.store(Arc::new(next));
            std::thread::sleep(Duration::from_millis(5));
        }
    });

    let workers = 4usize;
    let lookups_per_worker = 250_000usize;
    let mut handles = Vec::with_capacity(workers);
    let t0_arc = Instant::now();
    for w in 0..workers {
        let table = Arc::clone(&arc_table);
        let keys = Arc::clone(&keys_arc);
        handles.push(std::thread::spawn(move || {
            let mut rec = LatencyRecorder::new();
            let mut hits = 0usize;
            for i in 0..lookups_per_worker {
                let k = &keys[(i + w * 13) & 1023];
                let op_t0 = Instant::now();
                let guard = table.load();
                if let Some(entry) = guard.domains.get(k.as_str()) {
                    hits += entry.generation_id as usize;
                }
                if i % 64 == 0 {
                    rec.record_us((op_t0.elapsed().as_nanos() as u64).max(1));
                }
            }
            (hits, rec)
        }));
    }
    let mut arc_rec = LatencyRecorder::new();
    let mut arc_hits = 0usize;
    for h in handles {
        let (hits, rec) = h.join().map_err(|_| anyhow!("arc lookup panicked"))?;
        arc_hits += hits;
        arc_rec.merge(&rec);
    }
    let arc_total_ns = t0_arc.elapsed().as_nanos() as f64;
    stop_flag.store(true, Ordering::Relaxed);
    let _ = writer_arc.join();
    assert!(arc_hits > 0);
    let arc_stats = arc_rec.finish();
    let arcswap_lookup_ns_mean = arc_total_ns / (workers * lookups_per_worker) as f64;

    // RwLock contention benchmark (4 readers + periodic write lock)
    let stop_rw = Arc::new(AtomicBool::new(false));
    let stop_rww = Arc::clone(&stop_rw);
    let rw_w = Arc::clone(&rw_table);
    let writer_rw = std::thread::spawn(move || {
        while !stop_rww.load(Ordering::Relaxed) {
            {
                let mut g = rw_w.write().unwrap();
                if let Some(v) = g.get_mut("tenant-000000.edge.local") {
                    v.generation_id = v.generation_id.wrapping_add(1);
                }
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    });

    let mut rw_handles = Vec::with_capacity(workers);
    let t0_rw = Instant::now();
    for w in 0..workers {
        let table = Arc::clone(&rw_table);
        let keys = Arc::clone(&keys_arc);
        rw_handles.push(std::thread::spawn(move || {
            let mut rec = LatencyRecorder::new();
            let mut hits = 0usize;
            for i in 0..lookups_per_worker {
                let k = &keys[(i + w * 13) & 1023];
                let op_t0 = Instant::now();
                let guard = table.read().unwrap();
                if let Some(entry) = guard.get(k.as_str()) {
                    hits += entry.generation_id as usize;
                }
                if i % 64 == 0 {
                    rec.record_us((op_t0.elapsed().as_nanos() as u64).max(1));
                }
            }
            (hits, rec)
        }));
    }
    let mut rw_rec = LatencyRecorder::new();
    let mut rw_hits = 0usize;
    for h in rw_handles {
        let (hits, rec) = h.join().map_err(|_| anyhow!("rw lookup panicked"))?;
        rw_hits += hits;
        rw_rec.merge(&rec);
    }
    let rw_total_ns = t0_rw.elapsed().as_nanos() as f64;
    stop_rw.store(true, Ordering::Relaxed);
    let _ = writer_rw.join();
    assert!(rw_hits > 0);
    let rw_stats = rw_rec.finish();
    let rwlock_lookup_ns_mean = rw_total_ns / (workers * lookups_per_worker) as f64;

    drop(rw_table);
    drop(arc_table);
    drop(domains);
    trim_allocator();

    // Live hyper HTTP test: 0 CP calls on hot path + transparent NOT_OWNER and node drop retry
    let cp_calls = Arc::new(AtomicU64::new(0));
    let route_target_idx = Arc::new(AtomicU64::new(0)); // 0 => node1, 1 => node2
    let node1_not_owner = Arc::new(AtomicBool::new(false));

    let (cp_addr, cp_stop) = spawn_mock_cp(Arc::clone(&cp_calls), Arc::clone(&route_target_idx)).await?;
    let (n1_addr, n1_stop) = spawn_mock_node("node-1", Arc::clone(&node1_not_owner)).await?;
    let (n2_addr, n2_stop) = spawn_mock_node("node-2", Arc::new(AtomicBool::new(false))).await?;

    let mut live_domains = FxHashMap::default();
    live_domains.insert(
        "tenant-000001.edge.local".into(),
        RouteEntry {
            tenant_id: 1,
            node_idx: 0,
            generation_id: 1,
        },
    );
    let live_routing = Arc::new(ArcSwap::from_pointee(RoutingTable {
        domains: live_domains,
        nodes: vec![format!("http://{n1_addr}"), format!("http://{n2_addr}")],
        version: 1,
    }));

    let (edge_addr, edge_stop) =
        spawn_inproc_edge_router(Arc::clone(&live_routing), format!("http://{cp_addr}")).await?;

    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    cp_calls.store(0, Ordering::SeqCst);

    // 1. Hot-path test: 500 requests -> 0 CP calls
    let hot_path_requests = 500usize;
    for i in 0..hot_path_requests {
        let req = Request::builder()
            .method("POST")
            .uri(format!("http://{edge_addr}/write?k={i}"))
            .header("host", "tenant-000001.edge.local")
            .body(Full::new(Bytes::from_static(b"ok")))?;
        let resp = client.request(req).await?;
        if resp.status() != StatusCode::OK {
            bail!("hot path returned unexpected {}", resp.status());
        }
    }
    let hot_path_cp_calls = cp_calls.load(Ordering::SeqCst);
    if hot_path_cp_calls != 0 {
        bail!("expected 0 CP calls on hot path, got {hot_path_cp_calls}");
    }

    // 2. NOT_OWNER retry test: Node 1 starts returning 421 NOT_OWNER, CP points to Node 2
    route_target_idx.store(1, Ordering::SeqCst);
    node1_not_owner.store(true, Ordering::SeqCst);
    let req_not_owner = Request::builder()
        .method("POST")
        .uri(format!("http://{edge_addr}/write?k=after-move"))
        .header("host", "tenant-000001.edge.local")
        .body(Full::new(Bytes::from_static(b"move")))?;
    let resp_not_owner = client.request(req_not_owner).await?;
    let not_owner_retry_status = resp_not_owner.status().as_u16();
    let body_no = resp_not_owner.into_body().collect().await?.to_bytes();
    assert_eq!(not_owner_retry_status, 200);
    assert!(String::from_utf8_lossy(&body_no).contains("node-2"));

    // 3. Node drop retry test: reset Edge Router back to Node 1, kill Node 1 listener, keep CP on Node 2
    {
        let mut stale = (**live_routing.load()).clone();
        if let Some(r) = stale.domains.get_mut("tenant-000001.edge.local") {
            r.node_idx = 0;
        }
        live_routing.store(Arc::new(stale));
    }
    n1_stop.notify_waiters();
    tokio::time::sleep(Duration::from_millis(30)).await;

    let req_drop = Request::builder()
        .method("POST")
        .uri(format!("http://{edge_addr}/write?k=after-drop"))
        .header("host", "tenant-000001.edge.local")
        .body(Full::new(Bytes::from_static(b"drop")))?;
    let resp_drop = client.request(req_drop).await?;
    let node_drop_retry_status = resp_drop.status().as_u16();
    let body_drop = resp_drop.into_body().collect().await?.to_bytes();
    assert_eq!(node_drop_retry_status, 200);
    assert!(String::from_utf8_lossy(&body_drop).contains("node-2"));

    edge_stop.notify_waiters();
    n2_stop.notify_waiters();
    cp_stop.notify_waiters();

    Ok(EdgeRouterMetrics {
        num_domains,
        rss_delta_mb,
        bytes_per_domain,
        arcswap_lookup_ns_mean,
        arcswap_lookup_ns_p50: arc_stats.p50_us,
        arcswap_lookup_ns_p95: arc_stats.p95_us,
        arcswap_lookup_ns_p99: arc_stats.p99_us,
        rwlock_lookup_ns_mean,
        rwlock_lookup_ns_p50: rw_stats.p50_us,
        rwlock_lookup_ns_p95: rw_stats.p95_us,
        rwlock_lookup_ns_p99: rw_stats.p99_us,
        lookup_speedup_ratio: rwlock_lookup_ns_mean / arcswap_lookup_ns_mean.max(0.01),
        hot_path_requests,
        hot_path_cp_calls,
        not_owner_retry_status,
        node_drop_retry_status,
        transparent_retries_succeeded: not_owner_retry_status == 200
            && node_drop_retry_status == 200,
    })
}

async fn spawn_mock_cp(
    cp_calls: Arc<AtomicU64>,
    target_idx: Arc<AtomicU64>,
) -> Result<(SocketAddr, Arc<Notify>)> {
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
                        let calls = Arc::clone(&cp_calls);
                        let tgt = Arc::clone(&target_idx);
                        tokio::spawn(async move {
                            let svc = service_fn(move |_req: Request<Incoming>| {
                                let calls = Arc::clone(&calls);
                                let tgt = Arc::clone(&tgt);
                                async move {
                                    calls.fetch_add(1, Ordering::SeqCst);
                                    let idx = tgt.load(Ordering::SeqCst);
                                    let json = format!("{{\"node_idx\":{idx},\"generation_id\":2}}");
                                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(json))))
                                }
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

async fn spawn_mock_node(
    name: &'static str,
    not_owner: Arc<AtomicBool>,
) -> Result<(SocketAddr, Arc<Notify>)> {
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
                        let flag = Arc::clone(&not_owner);
                        tokio::spawn(async move {
                            let svc = service_fn(move |_req: Request<Incoming>| {
                                let flag = Arc::clone(&flag);
                                async move {
                                    if flag.load(Ordering::SeqCst) {
                                        let resp = Response::builder()
                                            .status(StatusCode::MISDIRECTED_REQUEST)
                                            .header("x-edge-error", "NOT_OWNER")
                                            .body(Full::new(Bytes::from_static(b"NOT_OWNER")))
                                            .unwrap();
                                        Ok::<_, Infallible>(resp)
                                    } else {
                                        Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(format!("ok:{name}")))))
                                    }
                                }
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

async fn spawn_inproc_edge_router(
    routing: Arc<ArcSwap<RoutingTable>>,
    cp_url: String,
) -> Result<(SocketAddr, Arc<Notify>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let stop = Arc::new(Notify::new());
    let stop_rx = Arc::clone(&stop);
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop_rx.notified() => break,
                res = listener.accept() => {
                    if let Ok((stream, _)) = res {
                        let rt = Arc::clone(&routing);
                        let cp = cp_url.clone();
                        let cli = client.clone();
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let rt = Arc::clone(&rt);
                                let cp = cp.clone();
                                let cli = cli.clone();
                                async move {
                                    let host = req
                                        .headers()
                                        .get("host")
                                        .and_then(|h| h.to_str().ok())
                                        .unwrap_or("tenant-000001.edge.local")
                                        .to_string();
                                    let pq = req
                                        .uri()
                                        .path_and_query()
                                        .map(|p| p.as_str())
                                        .unwrap_or("/")
                                        .to_string();
                                    let body = req.into_body().collect().await.map(|b| b.to_bytes()).unwrap_or_default();

                                    for _attempt in 0..3 {
                                        let node_url = {
                                            let snap = rt.load();
                                            snap.domains
                                                .get(host.as_str())
                                                .and_then(|e| snap.nodes.get(e.node_idx as usize))
                                                .cloned()
                                                .unwrap_or_else(|| snap.nodes[0].clone())
                                        };
                                        let uri = format!("{node_url}{pq}");
                                        let fwd = Request::builder()
                                            .method("POST")
                                            .uri(&uri)
                                            .body(Full::new(body.clone()))
                                            .unwrap();
                                        match cli.request(fwd).await {
                                            Ok(resp) if resp.status() != StatusCode::MISDIRECTED_REQUEST => {
                                                let st = resp.status();
                                                let b = resp.into_body().collect().await.map(|x| x.to_bytes()).unwrap_or_default();
                                                return Ok::<_, Infallible>(
                                                    Response::builder().status(st).body(Full::new(b)).unwrap(),
                                                );
                                            }
                                            _ => {
                                                // Refresh routes from CP and atomically swap ArcSwap
                                                if let Ok(cp_resp) = cli.get(cp.parse().unwrap()).await {
                                                    if let Ok(cp_bytes) = cp_resp.into_body().collect().await {
                                                        if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&cp_bytes.to_bytes()) {
                                                            if let Some(new_idx) = val.get("node_idx").and_then(|v| v.as_u64()) {
                                                                let mut next = (**rt.load()).clone();
                                                                if let Some(e) = next.domains.get_mut(host.as_str()) {
                                                                    e.node_idx = new_idx as u16;
                                                                    e.generation_id = 2;
                                                                }
                                                                next.version += 1;
                                                                rt.store(Arc::new(next));
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::BAD_GATEWAY)
                                            .body(Full::new(Bytes::from_static(b"retry exhausted")))
                                            .unwrap(),
                                    )
                                }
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

pub async fn run_stage3() -> Result<Stage3Report> {
    let mut lease_scales = Vec::new();
    for &n in &[100_000usize, 500_000usize, 1_000_000usize] {
        lease_scales.push(bench_lease_scale(n, 100));
    }

    // Fencing proof
    let mut cp = CompactControlPlane::new(100, 4, 10_000);
    assert!(cp.check_fence(5, 1, 1));
    let new_gen = cp.promote_tenant(5, 2, 20_000);
    assert_eq!(new_gen, 2);
    let fencing_stale_gen_rejected = !cp.check_fence(5, 1, 1) && cp.check_fence(5, 2, 2);
    drop(cp);

    let edge_router = run_edge_router_bench().await?;

    Ok(Stage3Report {
        lease_scales,
        fencing_stale_gen_rejected,
        edge_router,
    })
}

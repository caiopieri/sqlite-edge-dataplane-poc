use anyhow::Result;
use bytes::Bytes;
use clap::Parser;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto as hyper_server_auto;
use sqlite_edge_dataplane_poc::stage4_failover::{
    now_ms, AdoptReq, AdoptTenantItem, CpMetrics, FenceCheckReq, HeartbeatReq, HeartbeatResp,
    RouteNodeInfo, RouteTenantInfo, RoutesSnapshot,
};
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::net::TcpListener;

#[derive(Parser, Debug)]
struct Args {
    #[arg(long)]
    listen: String,
    #[arg(long)]
    node_a_url: String,
    #[arg(long)]
    node_b_url: String,
    #[arg(long, default_value_t = 600)]
    lease_ttl_ms: u64,
}

#[derive(Clone)]
struct TenantLease {
    node_id: u16,
    generation_id: u32,
    lease_exp_ms: u64,
}

struct CpState {
    leases: Vec<TenantLease>,
    node_urls: HashMap<u16, String>,
    node_fenced: HashMap<u16, bool>,
    version: u64,
    lease_ttl_ms: u64,
    failover_triggered: bool,
    failover_detected_ms: Option<u64>,
    failover_promoted_ms: Option<u64>,
    adopt_ack_ms: Option<u64>,
}

impl CpState {
    fn snapshot(&self) -> RoutesSnapshot {
        let mut nodes: Vec<RouteNodeInfo> = self
            .node_urls
            .iter()
            .map(|(&node_id, url)| RouteNodeInfo {
                node_id,
                url: url.clone(),
            })
            .collect();
        nodes.sort_by_key(|n| n.node_id);

        let tenants = self
            .leases
            .iter()
            .enumerate()
            .map(|(tid, l)| RouteTenantInfo {
                tenant_id: tid as u32,
                node_id: l.node_id,
                url: self.node_urls.get(&l.node_id).cloned().unwrap_or_default(),
                generation_id: l.generation_id,
            })
            .collect();

        RoutesSnapshot {
            version: self.version,
            nodes,
            tenants,
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let start_ms = now_ms();
    let mut leases = Vec::with_capacity(20);
    for tid in 0..20usize {
        leases.push(TenantLease {
            node_id: if tid < 10 { 1 } else { 2 },
            generation_id: 1,
            lease_exp_ms: start_ms + args.lease_ttl_ms * 4,
        });
    }
    let mut node_urls = HashMap::new();
    node_urls.insert(1u16, args.node_a_url.clone());
    node_urls.insert(2u16, args.node_b_url.clone());
    let mut node_fenced = HashMap::new();
    node_fenced.insert(1u16, false);
    node_fenced.insert(2u16, false);

    let state = Arc::new(RwLock::new(CpState {
        leases,
        node_urls,
        node_fenced,
        version: 1,
        lease_ttl_ms: args.lease_ttl_ms,
        failover_triggered: false,
        failover_detected_ms: None,
        failover_promoted_ms: None,
        adopt_ack_ms: None,
    }));
    let route_fetch_count = Arc::new(AtomicU64::new(0));

    // Background lease expiration watchdog -> triggers atomic promotion + Node B adoption
    let wd_state = Arc::clone(&state);
    let node_b_url = args.node_b_url.clone();
    tokio::spawn(async move {
        let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
        loop {
            tokio::time::sleep(Duration::from_millis(40)).await;
            let adopt_payload_opt = {
                let mut st = wd_state.write().unwrap();
                if st.failover_triggered {
                    None
                } else {
                    let now = now_ms();
                    let expired = st
                        .leases
                        .iter()
                        .take(10)
                        .any(|l| l.node_id == 1 && l.lease_exp_ms < now);
                    if expired {
                        st.failover_triggered = true;
                        st.failover_detected_ms = Some(now);
                        st.node_fenced.insert(1, true);
                        let mut adopt_items = Vec::with_capacity(10);
                        let grace_exp = now + st.lease_ttl_ms * 8;
                        for tid in 0..10usize {
                            st.leases[tid].node_id = 2;
                            st.leases[tid].generation_id += 1;
                            st.leases[tid].lease_exp_ms = grace_exp;
                            adopt_items.push(AdoptTenantItem {
                                tenant_id: tid as u32,
                                generation_id: st.leases[tid].generation_id,
                            });
                        }
                        st.version += 1;
                        st.failover_promoted_ms = Some(now_ms());
                        Some(AdoptReq {
                            tenants: adopt_items,
                        })
                    } else {
                        None
                    }
                }
            };

            if let Some(req_body) = adopt_payload_opt {
                let body_bytes = Bytes::from(serde_json::to_vec(&req_body).unwrap());
                let adopt_uri = format!("{node_b_url}/admin/adopt");
                loop {
                    let req = Request::builder()
                        .method("POST")
                        .uri(&adopt_uri)
                        .header("content-type", "application/json")
                        .body(Full::new(body_bytes.clone()))
                        .unwrap();
                    if let Ok(resp) = client.request(req).await {
                        if resp.status().is_success() {
                            let mut st = wd_state.write().unwrap();
                            st.adopt_ack_ms = Some(now_ms());
                            break;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    });

    let listener = TcpListener::bind(&args.listen).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        let st = Arc::clone(&state);
        let rfc = Arc::clone(&route_fetch_count);
        tokio::spawn(async move {
            let svc = service_fn(move |req: Request<Incoming>| {
                let st = Arc::clone(&st);
                let rfc = Arc::clone(&rfc);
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
                        ("GET", "/routes") => {
                            rfc.fetch_add(1, Ordering::Relaxed);
                            let snap = st.read().unwrap().snapshot();
                            let json = serde_json::to_vec(&snap).unwrap();
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(json)))
                                .unwrap()
                        }
                        ("POST", "/heartbeat") => {
                            if let Ok(hb) = serde_json::from_slice::<HeartbeatReq>(&body) {
                                let mut g = st.write().unwrap();
                                if *g.node_fenced.get(&hb.node_id).unwrap_or(&false) {
                                    Response::builder()
                                        .status(StatusCode::CONFLICT)
                                        .body(Full::new(Bytes::from_static(
                                            b"FENCED_STALE_GENERATION",
                                        )))
                                        .unwrap()
                                } else {
                                    let now = now_ms();
                                    let new_exp = now + g.lease_ttl_ms;
                                    let mut renewed = 0usize;
                                    for l in &mut g.leases {
                                        if l.node_id == hb.node_id && hb.generation_id >= l.generation_id {
                                            l.lease_exp_ms = new_exp;
                                            renewed += 1;
                                        }
                                    }
                                    let out = serde_json::to_vec(&HeartbeatResp {
                                        renewed,
                                        lease_exp_ms: new_exp,
                                    })
                                    .unwrap();
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(out)))
                                        .unwrap()
                                }
                            } else {
                                Response::builder()
                                    .status(StatusCode::BAD_REQUEST)
                                    .body(Full::new(Bytes::from_static(b"bad heartbeat")))
                                    .unwrap()
                            }
                        }
                        ("POST", "/fence_check") => {
                            if let Ok(fc) = serde_json::from_slice::<FenceCheckReq>(&body) {
                                let g = st.read().unwrap();
                                let ok = g
                                    .leases
                                    .get(fc.tenant_id as usize)
                                    .map(|l| {
                                        l.node_id == fc.node_id
                                            && l.generation_id == fc.generation_id
                                    })
                                    .unwrap_or(false);
                                if ok {
                                    Response::new(Full::new(Bytes::from_static(b"OK")))
                                } else {
                                    Response::builder()
                                        .status(StatusCode::CONFLICT)
                                        .body(Full::new(Bytes::from_static(
                                            b"FENCED_STALE_GENERATION",
                                        )))
                                        .unwrap()
                                }
                            } else {
                                Response::builder()
                                    .status(StatusCode::BAD_REQUEST)
                                    .body(Full::new(Bytes::from_static(b"bad fence req")))
                                    .unwrap()
                            }
                        }
                        ("GET", "/metrics") => {
                            let g = st.read().unwrap();
                            let m = CpMetrics {
                                route_fetch_count: rfc.load(Ordering::Relaxed),
                                failover_detected_ms: g.failover_detected_ms,
                                failover_promoted_ms: g.failover_promoted_ms,
                                adopt_ack_ms: g.adopt_ack_ms,
                            };
                            let json = serde_json::to_vec(&m).unwrap();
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

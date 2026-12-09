use anyhow::Result;
use arc_swap::ArcSwap;
use async_trait::async_trait;
use bytes::Bytes;
use clap::Parser;
use http::{Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto as hyper_server_auto;
use pingora_core::server::configuration::ServerConf;
use pingora_core::server::Server;
use pingora_core::upstreams::peer::HttpPeer;
use pingora_http::ResponseHeader;
use pingora_limits::rate::Rate;
use pingora_proxy::{http_proxy_service, ProxyHttp, Session};
use rustc_hash::FxHashMap;
use sqlite_edge_dataplane_poc::stage10_pingora::PingoraEdgeMetrics;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

#[derive(Parser, Debug)]
struct Args {
    #[arg(long)]
    listen: String,
    #[arg(long)]
    admin_listen: String,
    #[arg(long)]
    backend_a: String,
    #[arg(long)]
    backend_b: String,
    #[arg(long, default_value_t = 100_000)]
    num_domains: usize,
    #[arg(long, default_value_t = 150)]
    max_rps: isize,
}

#[derive(Clone)]
struct PingoraRouteTable {
    domains: FxHashMap<Box<str>, String>,
    default_backend: String,
}

struct EdgeProxy {
    routing: Arc<ArcSwap<PingoraRouteTable>>,
    rate_limiter: Rate,
    max_rps: isize,
    allowed_total: Arc<AtomicU64>,
    rate_limited_429: Arc<AtomicU64>,
}

#[derive(Clone)]
struct ReqCtx {
    tenant: String,
    target_addr: String,
}

#[async_trait]
impl ProxyHttp for EdgeProxy {
    type CTX = ReqCtx;

    fn new_ctx(&self) -> Self::CTX {
        ReqCtx {
            tenant: String::new(),
            target_addr: String::new(),
        }
    }

    async fn request_filter(
        &self,
        session: &mut Session,
        ctx: &mut Self::CTX,
    ) -> pingora_core::Result<bool> {
        let host = session
            .req_header()
            .headers
            .get("host")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("tenant-000000.edge.local");
        let tenant_key = host.split(':').next().unwrap_or(host);
        ctx.tenant = tenant_key.to_string();

        // Check in-RAM sliding rate limit via pingora_limits::rate::Rate
        let curr_rate = self.rate_limiter.observe(&ctx.tenant, 1);
        if curr_rate > self.max_rps {
            self.rate_limited_429.fetch_add(1, Ordering::Relaxed);
            let mut header = ResponseHeader::build(429, None)?;
            header.insert_header("content-length", "15")?;
            header.insert_header("retry-after", "1")?;
            header.insert_header("x-ratelimit-blocked", "1")?;
            session.write_response_header(Box::new(header), false).await?;
            session
                .write_response_body(Some(Bytes::from_static(b"rate_limit_429\n")), true)
                .await?;
            return Ok(true);
        }

        // Lock-free 100k-domain lookup via ArcSwap
        let table = self.routing.load();
        ctx.target_addr = table
            .domains
            .get(tenant_key)
            .cloned()
            .unwrap_or_else(|| table.default_backend.clone());
        self.allowed_total.fetch_add(1, Ordering::Relaxed);
        Ok(false)
    }

    async fn upstream_peer(
        &self,
        _session: &mut Session,
        ctx: &mut Self::CTX,
    ) -> pingora_core::Result<Box<HttpPeer>> {
        Ok(Box::new(HttpPeer::new(&ctx.target_addr, false, String::new())))
    }
}

fn build_route_table(num_domains: usize, backend: &str) -> PingoraRouteTable {
    let mut domains: FxHashMap<Box<str>, String> =
        FxHashMap::with_capacity_and_hasher(num_domains, Default::default());
    for i in 0..num_domains {
        let dom: Box<str> = format!("tenant-{i:06}.edge.local").into_boxed_str();
        domains.insert(dom, backend.to_string());
    }
    PingoraRouteTable {
        domains,
        default_backend: backend.to_string(),
    }
}

fn main() -> Result<()> {
    let args = Args::parse();
    let table_a = build_route_table(args.num_domains, &args.backend_a);
    let routing = Arc::new(ArcSwap::from_pointee(table_a));
    let allowed_total = Arc::new(AtomicU64::new(0));
    let rate_limited_429 = Arc::new(AtomicU64::new(0));
    let swap_count = Arc::new(AtomicU64::new(0));

    // Spawn lightweight admin HTTP server on dedicated thread before Pingora takes over main thread
    {
        let admin_addr = args.admin_listen.clone();
        let rt_arc = Arc::clone(&routing);
        let backend_b = args.backend_b.clone();
        let num_domains = args.num_domains;
        let max_rps = args.max_rps;
        let allow = Arc::clone(&allowed_total);
        let rl = Arc::clone(&rate_limited_429);
        let sw = Arc::clone(&swap_count);
        std::thread::spawn(move || {
            let tokio_rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            tokio_rt.block_on(async move {
                let listener = TcpListener::bind(&admin_addr).await.unwrap();
                loop {
                    if let Ok((stream, _)) = listener.accept().await {
                        let rt_arc = Arc::clone(&rt_arc);
                        let backend_b = backend_b.clone();
                        let allow = Arc::clone(&allow);
                        let rl = Arc::clone(&rl);
                        let sw = Arc::clone(&sw);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let rt_arc = Arc::clone(&rt_arc);
                                let backend_b = backend_b.clone();
                                let allow = Arc::clone(&allow);
                                let rl = Arc::clone(&rl);
                                let sw = Arc::clone(&sw);
                                async move {
                                    let method = req.method().clone();
                                    let path = req.uri().path().to_string();
                                    let resp = match (method.as_str(), path.as_str()) {
                                        ("GET", "/health") => {
                                            Response::new(Full::new(Bytes::from_static(b"ok")))
                                        }
                                        ("POST", "/swap") => {
                                            let next_table =
                                                build_route_table(num_domains, &backend_b);
                                            rt_arc.store(Arc::new(next_table));
                                            sw.fetch_add(1, Ordering::Relaxed);
                                            Response::new(Full::new(Bytes::from_static(b"swapped")))
                                        }
                                        ("GET", "/metrics") => {
                                            let m = PingoraEdgeMetrics {
                                                num_domains,
                                                max_rps,
                                                allowed_total: allow.load(Ordering::Relaxed),
                                                rate_limited_429: rl.load(Ordering::Relaxed),
                                                swap_count: sw.load(Ordering::Relaxed),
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
            });
        });
    }

    let mut conf = ServerConf::default();
    conf.threads = 2;
    let conf_arc = Arc::new(conf);

    let mut server = Server::new(None).unwrap();
    server.bootstrap();

    let proxy = EdgeProxy {
        routing,
        rate_limiter: Rate::new_with_estimator_config(Duration::from_secs(1), 4, 8192),
        max_rps: args.max_rps,
        allowed_total,
        rate_limited_429,
    };
    let mut proxy_service = http_proxy_service(&conf_arc, proxy);
    proxy_service.add_tcp(&args.listen);

    server.add_service(proxy_service);
    server.run_forever();
}

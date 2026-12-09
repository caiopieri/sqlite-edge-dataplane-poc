use anyhow::Result;
use arc_swap::ArcSwap;
use bytes::Bytes;
use clap::Parser;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto as hyper_server_auto;
use rustc_hash::FxHashMap;
use sqlite_edge_dataplane_poc::stage4_failover::{EdgeMetrics, RoutesSnapshot};
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

#[derive(Parser, Debug)]
struct Args {
    #[arg(long)]
    listen: String,
    #[arg(long)]
    cp_url: String,
}

#[derive(Clone)]
struct EdgeRouteTable {
    version: u64,
    by_host: FxHashMap<Box<str>, String>,
    by_tid: FxHashMap<u32, String>,
}

#[derive(Clone)]
struct EdgeCtx {
    routing: Arc<ArcSwap<EdgeRouteTable>>,
    cp_url: String,
    client: Client<hyper_util::client::legacy::connect::HttpConnector, Full<Bytes>>,
    refresh_lock: Arc<Mutex<(u64, Instant)>>,
    total_requests: Arc<AtomicU64>,
    ok_200: Arc<AtomicU64>,
    err_5xx: Arc<AtomicU64>,
    retries_performed: Arc<AtomicU64>,
    cp_refreshes: Arc<AtomicU64>,
}

async fn fetch_routes(
    client: &Client<hyper_util::client::legacy::connect::HttpConnector, Full<Bytes>>,
    cp_url: &str,
) -> Result<EdgeRouteTable> {
    let uri: http::Uri = format!("{cp_url}/routes").parse()?;
    let resp = client.get(uri).await?;
    let bytes = resp.into_body().collect().await?.to_bytes();
    let snap: RoutesSnapshot = serde_json::from_slice(&bytes)?;
    let mut by_host = FxHashMap::with_capacity_and_hasher(snap.tenants.len(), Default::default());
    let mut by_tid = FxHashMap::with_capacity_and_hasher(snap.tenants.len(), Default::default());
    for t in snap.tenants {
        let dom: Box<str> = format!("tenant-{:06}.edge.local", t.tenant_id).into_boxed_str();
        by_host.insert(dom, t.url.clone());
        by_tid.insert(t.tenant_id, t.url);
    }
    Ok(EdgeRouteTable {
        version: snap.version,
        by_host,
        by_tid,
    })
}

async fn refresh_coalesced(ctx: &EdgeCtx, failed_version: u64) {
    let mut guard = ctx.refresh_lock.lock().await;
    let current_ver = ctx.routing.load().version;
    if current_ver > failed_version || guard.1.elapsed() < Duration::from_millis(40) {
        return;
    }
    if let Ok(table) = fetch_routes(&ctx.client, &ctx.cp_url).await {
        let new_ver = table.version;
        ctx.cp_refreshes.fetch_add(1, Ordering::Relaxed);
        ctx.routing.store(Arc::new(table));
        *guard = (new_ver, Instant::now());
    }
}

fn extract_tid_from_host(host: &str) -> Option<u32> {
    let rest = host.strip_prefix("tenant-")?;
    let num = rest.split('.').next()?;
    num.parse::<u32>().ok()
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let client = Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(30))
        .build_http::<Full<Bytes>>();

    let init_table = fetch_routes(&client, &args.cp_url).await?;
    let init_ver = init_table.version;

    let ctx = EdgeCtx {
        routing: Arc::new(ArcSwap::from_pointee(init_table)),
        cp_url: args.cp_url,
        client,
        refresh_lock: Arc::new(Mutex::new((init_ver, Instant::now() - Duration::from_secs(1)))),
        total_requests: Arc::new(AtomicU64::new(0)),
        ok_200: Arc::new(AtomicU64::new(0)),
        err_5xx: Arc::new(AtomicU64::new(0)),
        retries_performed: Arc::new(AtomicU64::new(0)),
        cp_refreshes: Arc::new(AtomicU64::new(0)),
    };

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
                    let pq = req
                        .uri()
                        .path_and_query()
                        .map(|p| p.as_str())
                        .unwrap_or("/")
                        .to_string();
                    let host = req
                        .headers()
                        .get("host")
                        .and_then(|h| h.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let body = req
                        .into_body()
                        .collect()
                        .await
                        .map(|b| b.to_bytes())
                        .unwrap_or_default();

                    if method == http::Method::GET && path == "/health" {
                        return Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(
                            b"ok",
                        ))));
                    }
                    if method == http::Method::GET && path == "/metrics" {
                        let m = EdgeMetrics {
                            total_requests: app.total_requests.load(Ordering::Relaxed),
                            ok_200: app.ok_200.load(Ordering::Relaxed),
                            err_5xx: app.err_5xx.load(Ordering::Relaxed),
                            retries_performed: app.retries_performed.load(Ordering::Relaxed),
                            cp_refreshes: app.cp_refreshes.load(Ordering::Relaxed),
                        };
                        let json = serde_json::to_vec(&m).unwrap();
                        return Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(json)))
                                .unwrap(),
                        );
                    }

                    app.total_requests.fetch_add(1, Ordering::Relaxed);
                    let tid_opt = extract_tid_from_host(&host);
                    let deadline = Instant::now() + Duration::from_secs(15);

                    while Instant::now() < deadline {
                        let (target_url, route_ver) = {
                            let snap = app.routing.load();
                            let url = snap
                                .by_host
                                .get(host.as_str())
                                .cloned()
                                .or_else(|| tid_opt.and_then(|t| snap.by_tid.get(&t).cloned()));
                            (url, snap.version)
                        };

                        let Some(base_url) = target_url else {
                            refresh_coalesced(&app, route_ver).await;
                            tokio::time::sleep(Duration::from_millis(30)).await;
                            continue;
                        };

                        let fwd_uri: http::Uri = format!("{base_url}{pq}").parse().unwrap();
                        let fwd_req = Request::builder()
                            .method(method.clone())
                            .uri(fwd_uri)
                            .header("content-type", "application/json")
                            .body(Full::new(body.clone()))
                            .unwrap();

                        match tokio::time::timeout(
                            Duration::from_millis(1500),
                            app.client.request(fwd_req),
                        )
                        .await
                        {
                            Ok(Ok(resp)) => {
                                let status = resp.status();
                                if status == StatusCode::OK {
                                    let b = resp
                                        .into_body()
                                        .collect()
                                        .await
                                        .map(|x| x.to_bytes())
                                        .unwrap_or_default();
                                    app.ok_200.fetch_add(1, Ordering::Relaxed);
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header("content-type", "application/json")
                                            .body(Full::new(b))
                                            .unwrap(),
                                    );
                                } else if status == StatusCode::MISDIRECTED_REQUEST {
                                    app.retries_performed.fetch_add(1, Ordering::Relaxed);
                                    refresh_coalesced(&app, route_ver).await;
                                    tokio::time::sleep(Duration::from_millis(40)).await;
                                } else if status == StatusCode::SERVICE_UNAVAILABLE {
                                    app.retries_performed.fetch_add(1, Ordering::Relaxed);
                                    tokio::time::sleep(Duration::from_millis(50)).await;
                                } else {
                                    let b = resp
                                        .into_body()
                                        .collect()
                                        .await
                                        .map(|x| x.to_bytes())
                                        .unwrap_or_default();
                                    if status.is_server_error() {
                                        app.err_5xx.fetch_add(1, Ordering::Relaxed);
                                    }
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(status)
                                            .body(Full::new(b))
                                            .unwrap(),
                                    );
                                }
                            }
                            Ok(Err(_)) | Err(_) => {
                                app.retries_performed.fetch_add(1, Ordering::Relaxed);
                                refresh_coalesced(&app, route_ver).await;
                                tokio::time::sleep(Duration::from_millis(40)).await;
                            }
                        }
                    }

                    app.err_5xx.fetch_add(1, Ordering::Relaxed);
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(StatusCode::BAD_GATEWAY)
                            .body(Full::new(Bytes::from_static(b"failover retry budget exhausted")))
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

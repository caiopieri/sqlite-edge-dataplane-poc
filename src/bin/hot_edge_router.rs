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
use sqlite_edge_dataplane_poc::stage7_hot_standby::PromoteResp;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

#[derive(Parser, Debug)]
struct Args {
    #[arg(long)]
    listen: String,
    #[arg(long)]
    primary_url: String,
    #[arg(long)]
    standby_url: String,
}

#[derive(Clone)]
struct HotEdgeCtx {
    active_url: Arc<ArcSwap<String>>,
    standby_url: String,
    client: Client<hyper_util::client::legacy::connect::HttpConnector, Full<Bytes>>,
    promote_lock: Arc<Mutex<bool>>,
    retries_performed: Arc<AtomicU64>,
    promote_elapsed_us: Arc<AtomicU64>,
}

async fn trigger_failover(ctx: &HotEdgeCtx) {
    let mut done = ctx.promote_lock.lock().await;
    if *done {
        return;
    }
    let uri: http::Uri = format!("{}/promote", ctx.standby_url).parse().unwrap();
    for _ in 0..20 {
        let req = Request::builder()
            .method("POST")
            .uri(uri.clone())
            .body(Full::new(Bytes::new()))
            .unwrap();
        if let Ok(resp) = ctx.client.request(req).await {
            if resp.status().is_success() {
                if let Ok(b) = resp.into_body().collect().await {
                    if let Ok(pr) = serde_json::from_slice::<PromoteResp>(&b.to_bytes()) {
                        ctx.promote_elapsed_us
                            .store(pr.promote_elapsed_us, Ordering::Relaxed);
                    }
                }
                ctx.active_url.store(Arc::new(ctx.standby_url.clone()));
                *done = true;
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let client = Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(30))
        .build_http::<Full<Bytes>>();

    let ctx = HotEdgeCtx {
        active_url: Arc::new(ArcSwap::from_pointee(args.primary_url)),
        standby_url: args.standby_url,
        client,
        promote_lock: Arc::new(Mutex::new(false)),
        retries_performed: Arc::new(AtomicU64::new(0)),
        promote_elapsed_us: Arc::new(AtomicU64::new(0)),
    };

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
                    let pq = req
                        .uri()
                        .path_and_query()
                        .map(|p| p.as_str())
                        .unwrap_or("/")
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
                        let json = serde_json::json!({
                            "retries_performed": app.retries_performed.load(Ordering::Relaxed),
                            "promote_elapsed_us": app.promote_elapsed_us.load(Ordering::Relaxed),
                        })
                        .to_string();
                        return Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(json)))
                                .unwrap(),
                        );
                    }

                    for _attempt in 0..30 {
                        let target = app.active_url.load_full();
                        let uri: http::Uri = format!("{target}{pq}").parse().unwrap();
                        let fwd = Request::builder()
                            .method(method.clone())
                            .uri(uri)
                            .header("content-type", "application/json")
                            .body(Full::new(body.clone()))
                            .unwrap();

                        match tokio::time::timeout(
                            Duration::from_millis(500),
                            app.client.request(fwd),
                        )
                        .await
                        {
                            Ok(Ok(resp)) if resp.status() == StatusCode::OK => {
                                let b = resp
                                    .into_body()
                                    .collect()
                                    .await
                                    .map(|x| x.to_bytes())
                                    .unwrap_or_default();
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(b))
                                        .unwrap(),
                                );
                            }
                            _ => {
                                app.retries_performed.fetch_add(1, Ordering::Relaxed);
                                trigger_failover(&app).await;
                                tokio::time::sleep(Duration::from_millis(1)).await;
                            }
                        }
                    }

                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(StatusCode::BAD_GATEWAY)
                            .body(Full::new(Bytes::from_static(b"hot failover failed")))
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

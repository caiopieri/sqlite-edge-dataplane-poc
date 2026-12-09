use crate::metrics::{LatencyRecorder, LatencyStats};
use crate::stage1_dataplane::open_tenant_db;
use crate::storage::StorageConfig;
use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use http::Request;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use rusqlite::params;
use serde::{Deserialize, Serialize};
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RagBenchReport {
    pub num_vectors: usize,
    pub dimensions: usize,
    pub categories: usize,
    pub avx2_fma_active: bool,
    pub insert_elapsed_ms: f64,
    pub queries_count: usize,
    pub scalar_db_scan_latency: LatencyStats,
    pub simd_db_scan_latency: LatencyStats,
    pub simd_hot_index_latency: LatencyStats,
    pub simd_vs_scalar_speedup: f64,
    pub hot_index_vs_scalar_speedup: f64,
    pub recall_at_5: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueStatusResp {
    pub node_id: u16,
    pub total_jobs: i64,
    pub pending: i64,
    pub leased: i64,
    pub completed: i64,
    pub dead_letter: i64,
    pub sum_completed_count: i64,
    pub max_completed_count: i64,
    pub backoff_retries_executed: i64,
    pub leases_reclaimed: i64,
    pub integrity_check: String,
    pub wal_segments_replicated: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueFailoverReport {
    pub storage_backend: String,
    pub total_jobs_enqueued: usize,
    pub expected_completed: i64,
    pub expected_dead_letter: i64,
    pub completed_before_kill_on_node_a: i64,
    pub leased_in_flight_at_kill: i64,
    pub node_b_leases_reclaimed: i64,
    pub final_completed: i64,
    pub final_dead_letter: i64,
    pub final_pending: i64,
    pub final_leased: i64,
    pub sum_completed_count: i64,
    pub max_completed_count: i64,
    pub lost_jobs: i64,
    pub duplicate_completions: i64,
    pub backoff_retries_executed: i64,
    pub node_b_integrity_check: String,
    pub drain_elapsed_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stage9Report {
    pub rag: RagBenchReport,
    pub durable_queue_failover: QueueFailoverReport,
}

#[inline]
pub fn dot_scalar(a: &[f32], b: &[f32]) -> f32 {
    let mut sum = 0.0f32;
    for (x, y) in a.iter().zip(b.iter()) {
        sum += x * y;
    }
    sum
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2", enable = "fma")]
unsafe fn dot_avx2_fma_inner(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::x86_64::*;
    let len = a.len().min(b.len());
    let mut acc = _mm256_setzero_ps();
    let mut i = 0usize;
    while i + 8 <= len {
        let va = _mm256_loadu_ps(a.as_ptr().add(i));
        let vb = _mm256_loadu_ps(b.as_ptr().add(i));
        acc = _mm256_fmadd_ps(va, vb, acc);
        i += 8;
    }
    // Horizontal sum of 8 floats in acc
    let hi = _mm256_extractf128_ps(acc, 1);
    let lo = _mm256_castps256_ps128(acc);
    let sum128 = _mm_add_ps(lo, hi);
    let shuf = _mm_movehdup_ps(sum128);
    let sums = _mm_add_ps(sum128, shuf);
    let shuf2 = _mm_movehl_ps(sums, sums);
    let final_s = _mm_add_ss(sums, shuf2);
    let mut res = _mm_cvtss_f32(final_s);
    while i < len {
        res += *a.get_unchecked(i) * *b.get_unchecked(i);
        i += 1;
    }
    res
}

#[inline]
pub fn dot_simd(a: &[f32], b: &[f32]) -> f32 {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
            return unsafe { dot_avx2_fma_inner(a, b) };
        }
    }
    dot_scalar(a, b)
}

fn normalize(v: &mut [f32]) {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-8);
    for x in v.iter_mut() {
        *x /= norm;
    }
}

fn vec_to_le_bytes(v: &[f32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(v.len() * 4);
    for x in v {
        out.extend_from_slice(&x.to_le_bytes());
    }
    out
}

fn bytes_as_f32_vec(b: &[u8]) -> Vec<f32> {
    let mut out = Vec::with_capacity(b.len() / 4);
    for chunk in b.chunks_exact(4) {
        out.push(f32::from_le_bytes(chunk.try_into().unwrap()));
    }
    out
}

fn push_top_k(top: &mut Vec<(i64, f32)>, id: i64, score: f32, k: usize) {
    if top.len() < k {
        top.push((id, score));
        if top.len() == k {
            top.sort_by(|a, b| b.1.total_cmp(&a.1));
        }
    } else if score > top[k - 1].1 {
        top[k - 1] = (id, score);
        top.sort_by(|a, b| b.1.total_cmp(&a.1));
    }
}

pub fn run_rag_benchmark(work_dir: &Path) -> Result<RagBenchReport> {
    let rag_dir = work_dir.join("stage9_rag");
    if rag_dir.exists() {
        std::fs::remove_dir_all(&rag_dir)?;
    }
    std::fs::create_dir_all(&rag_dir)?;
    let db_path = rag_dir.join("rag.db");
    let mut conn = open_tenant_db(&db_path)?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS rag_docs (
            id INTEGER PRIMARY KEY,
            category TEXT NOT NULL,
            title TEXT NOT NULL,
            embedding BLOB NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_rag_category ON rag_docs(category);",
    )?;

    let num_vectors = 10_000usize;
    let dims = 384usize;
    let categories = 10usize;

    #[cfg(target_arch = "x86_64")]
    let avx2_fma_active = is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma");
    #[cfg(not(target_arch = "x86_64"))]
    let avx2_fma_active = false;

    // Build 10 orthogonal category anchors so planted Top-5 neighbors have deterministic high recall
    let mut anchors = vec![vec![0.0f32; dims]; categories];
    for c in 0..categories {
        for j in 0..32 {
            anchors[c][(c * 32 + j) % dims] = 1.0;
        }
        normalize(&mut anchors[c]);
    }

    let mut all_vectors = Vec::with_capacity(num_vectors);
    let mut cat_index: Vec<Vec<(i64, Vec<f32>)>> = vec![Vec::new(); categories];
    let mut state = 0x1234_5678_9abc_def0u64;

    let t_ins0 = Instant::now();
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    {
        let mut stmt = tx.prepare_cached(
            "INSERT INTO rag_docs (id, category, title, embedding) VALUES (?1, ?2, ?3, ?4)",
        )?;
        for id in 0..num_vectors {
            let cat = id % categories;
            let pos_in_cat = id / categories;
            let mut vec = vec![0.0f32; dims];
            if pos_in_cat < 5 {
                // Planted Top-5 neighbors aligned strongly with category anchor
                let weight = 1.0 - (pos_in_cat as f32) * 0.02;
                for d in 0..dims {
                    vec[d] = anchors[cat][d] * weight;
                }
                vec[(cat * 32 + 35 + pos_in_cat) % dims] = 0.05 * ((pos_in_cat + 1) as f32);
            } else {
                // Random orthogonal-ish background noise in subspace disjoint from anchor peak
                for d in 0..dims {
                    state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                    let r = ((state >> 32) as u32) as f32 / (u32::MAX as f32) - 0.5;
                    vec[d] = r;
                }
                // Dampen anchor dimensions so planted neighbors reliably rank Top-5
                for j in 0..32 {
                    vec[(cat * 32 + j) % dims] *= 0.02;
                }
            }
            normalize(&mut vec);
            let blob = vec_to_le_bytes(&vec);
            stmt.execute(params![
                id as i64,
                format!("cat-{cat}"),
                format!("doc-{id:05}"),
                blob
            ])?;
            cat_index[cat].push((id as i64, vec.clone()));
            all_vectors.push(vec);
        }
    }
    tx.commit()?;
    let insert_elapsed_ms = t_ins0.elapsed().as_secs_f64() * 1000.0;

    let queries_count = 200usize;
    let mut scalar_rec = LatencyRecorder::new();
    let mut simd_scan_rec = LatencyRecorder::new();
    let mut hot_rec = LatencyRecorder::new();

    // 1. Scalar SQLite BLOB scan + WHERE category = ?1
    {
        let mut stmt = conn.prepare_cached("SELECT id, embedding FROM rag_docs WHERE category = ?1")?;
        for q in 0..queries_count {
            let cat = q % categories;
            let qvec = &anchors[cat];
            let cat_str = format!("cat-{cat}");
            let t0 = Instant::now();
            let mut top = Vec::with_capacity(5);
            let mut rows = stmt.query(params![cat_str])?;
            while let Some(row) = rows.next()? {
                let id: i64 = row.get(0)?;
                let blob = row.get_ref(1)?.as_blob()?;
                let fvec = bytes_as_f32_vec(blob);
                let score = dot_scalar(qvec, &fvec);
                push_top_k(&mut top, id, score, 5);
            }
            scalar_rec.record_us(t0.elapsed().as_micros().max(1) as u64);
        }
    }

    // 2. SIMD AVX2+FMA SQLite BLOB scan + WHERE category = ?1 (zero intermediate heap alloc on aligned path)
    {
        let mut stmt = conn.prepare_cached("SELECT id, embedding FROM rag_docs WHERE category = ?1")?;
        let mut scratch = vec![0.0f32; dims];
        let mut recall_hits = 0usize;
        for q in 0..queries_count {
            let cat = q % categories;
            let qvec = &anchors[cat];
            let cat_str = format!("cat-{cat}");
            let t0 = Instant::now();
            let mut top = Vec::with_capacity(5);
            let mut rows = stmt.query(params![cat_str])?;
            while let Some(row) = rows.next()? {
                let id: i64 = row.get(0)?;
                let blob = row.get_ref(1)?.as_blob()?;
                for (i, ch) in blob.chunks_exact(4).take(dims).enumerate() {
                    scratch[i] = f32::from_le_bytes(ch.try_into().unwrap());
                }
                let score = dot_simd(qvec, &scratch);
                push_top_k(&mut top, id, score, 5);
            }
            simd_scan_rec.record_us(t0.elapsed().as_micros().max(1) as u64);

            // Verify recall on planted IDs (cat, cat+10, cat+20, cat+30, cat+40)
            let expected: Vec<i64> = (0..5).map(|k| (cat + k * categories) as i64).collect();
            for (id, _) in &top {
                if expected.contains(id) {
                    recall_hits += 1;
                }
            }
        }
        let recall_check = recall_hits as f64 / (queries_count * 5) as f64;
        if recall_check < 0.99 {
            bail!("unexpected RAG Top-5 recall {recall_check}");
        }
    }

    // 3. In-Actor Hot SIMD Matrix (category-filtered) + SQLite metadata join
    let mut recall_hits_hot = 0usize;
    {
        let mut meta_stmt = conn.prepare_cached(
            "SELECT id, title FROM rag_docs WHERE id IN (?1, ?2, ?3, ?4, ?5) AND category = ?6",
        )?;
        for q in 0..queries_count {
            let cat = q % categories;
            let qvec = &anchors[cat];
            let cat_str = format!("cat-{cat}");
            let t0 = Instant::now();
            let mut top = Vec::with_capacity(5);
            for (id, vec) in &cat_index[cat] {
                let score = dot_simd(qvec, vec);
                push_top_k(&mut top, *id, score, 5);
            }
            let ids = [top[0].0, top[1].0, top[2].0, top[3].0, top[4].0];
            let mut rows = meta_stmt.query(params![ids[0], ids[1], ids[2], ids[3], ids[4], cat_str])?;
            let mut fetched = 0usize;
            while let Some(r) = rows.next()? {
                let _id: i64 = r.get(0)?;
                let _title: String = r.get(1)?;
                fetched += 1;
            }
            assert_eq!(fetched, 5);
            hot_rec.record_us(t0.elapsed().as_micros().max(1) as u64);

            let expected: Vec<i64> = (0..5).map(|k| (cat + k * categories) as i64).collect();
            for (id, _) in &top {
                if expected.contains(id) {
                    recall_hits_hot += 1;
                }
            }
        }
    }
    let recall_at_5 = recall_hits_hot as f64 / (queries_count * 5) as f64;

    let scalar_stats = scalar_rec.finish();
    let simd_stats = simd_scan_rec.finish();
    let hot_stats = hot_rec.finish();

    Ok(RagBenchReport {
        num_vectors,
        dimensions: dims,
        categories,
        avx2_fma_active,
        insert_elapsed_ms,
        queries_count,
        scalar_db_scan_latency: scalar_stats.clone(),
        simd_db_scan_latency: simd_stats.clone(),
        simd_hot_index_latency: hot_stats.clone(),
        simd_vs_scalar_speedup: scalar_stats.p50_us as f64 / simd_stats.p50_us.max(1) as f64,
        hot_index_vs_scalar_speedup: scalar_stats.p50_us as f64 / hot_stats.p50_us.max(1) as f64,
        recall_at_5,
    })
}

pub fn discover_queue_node_bin() -> Result<PathBuf> {
    let exe = std::env::current_exe()?;
    let dir = exe.parent().ok_or_else(|| anyhow!("no exe parent"))?;
    for c in [Some(dir.to_path_buf()), dir.parent().map(|p| p.to_path_buf())]
        .into_iter()
        .flatten()
    {
        let qn = c.join("queue_node");
        if qn.exists() {
            return Ok(qn);
        }
    }
    bail!("could not locate queue_node binary next to {:?}", exe)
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
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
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

pub async fn run_queue_failover_bench(
    work_dir: &Path,
    storage_cfg: &StorageConfig,
    queue_bin: &Path,
) -> Result<QueueFailoverReport> {
    let stage_dir = work_dir.join("stage9_queue");
    if stage_dir.exists() {
        std::fs::remove_dir_all(&stage_dir)?;
    }
    std::fs::create_dir_all(&stage_dir)?;
    let node_a_dir = stage_dir.join("node_a_queue");
    let node_b_dir = stage_dir.join("node_b_queue");
    let logs_dir = stage_dir.join("logs");
    std::fs::create_dir_all(&node_a_dir)?;
    std::fs::create_dir_all(&node_b_dir)?;
    std::fs::create_dir_all(&logs_dir)?;

    let (_, backend_label) = crate::storage::build_object_store(storage_cfg).await?;
    let store_prefix = format!(
        "stage9-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
    );

    let port_a = alloc_free_port()?;
    let port_b = alloc_free_port()?;
    let url_a = format!("http://127.0.0.1:{port_a}");
    let url_b = format!("http://127.0.0.1:{port_b}");

    // 1. Spawn queue_node A (fresh mode)
    let mut cmd_a = Command::new(queue_bin);
    cmd_a
        .arg("--node-id")
        .arg("1")
        .arg("--mode")
        .arg("fresh")
        .arg("--listen")
        .arg(format!("127.0.0.1:{port_a}"))
        .arg("--data-dir")
        .arg(&node_a_dir)
        .stdout(Stdio::from(std::fs::File::create(logs_dir.join("qa.log"))?))
        .stderr(Stdio::from(std::fs::File::create(logs_dir.join("qa.err.log"))?));
    append_storage_args(&mut cmd_a, storage_cfg, &store_prefix);
    let mut child_a = cmd_a.spawn().context("spawn queue_node A")?;
    let pid_a = child_a.id();

    if let Err(e) = wait_http_ready(&format!("{url_a}/health"), Duration::from_secs(15)).await {
        let _ = child_a.kill();
        let _ = child_a.wait();
        return Err(e);
    }

    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let total_jobs = 5_000usize;
    let transient_jobs = 50usize;
    let poison_jobs = 20usize;
    let expected_completed = (total_jobs - poison_jobs) as i64;
    let expected_dead_letter = poison_jobs as i64;

    // 2. Enqueue 5,000 jobs durably on Node A (WAL + MinIO PutMode::Create)
    let t_start = Instant::now();
    let enq_req = serde_json::json!({
        "total": total_jobs,
        "transient_count": transient_jobs,
        "poison_count": poison_jobs,
    });
    let resp = client
        .request(
            Request::builder()
                .method("POST")
                .uri(format!("{url_a}/enqueue_batch"))
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(serde_json::to_vec(&enq_req)?)))?,
        )
        .await?;
    if !resp.status().is_success() {
        let _ = child_a.kill();
        let _ = child_a.wait();
        bail!("enqueue_batch failed with {}", resp.status());
    }

    // 3. Start worker loop on Node A
    let start_resp = client
        .request(
            Request::builder()
                .method("POST")
                .uri(format!("{url_a}/start_workers"))
                .body(Full::new(Bytes::new()))?,
        )
        .await?;
    assert!(start_resp.status().is_success());

    // Wait until Node A has completed >= 1,500 jobs and likely has active leased jobs in flight
    let mut status_a: QueueStatusResp;
    let deadline_a = Instant::now() + Duration::from_secs(30);
    loop {
        let r = client.get(format!("{url_a}/status").parse()?).await?;
        let b = r.into_body().collect().await?.to_bytes();
        status_a = serde_json::from_slice(&b)?;
        if status_a.completed >= 1500 || Instant::now() >= deadline_a {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // 4. Execute kill -9 on Node A and delete its local data dir!
    unsafe {
        libc::kill(pid_a as libc::pid_t, libc::SIGKILL);
    }
    let _ = child_a.wait();
    std::fs::remove_dir_all(&node_a_dir)?;

    // 5. Spawn queue_node B (recover from MinIO S3, reclaim expired leases, finish draining)
    let mut guard = ChildGuard(Vec::new());
    let mut cmd_b = Command::new(queue_bin);
    cmd_b
        .arg("--node-id")
        .arg("2")
        .arg("--mode")
        .arg("recover")
        .arg("--listen")
        .arg(format!("127.0.0.1:{port_b}"))
        .arg("--data-dir")
        .arg(&node_b_dir)
        .stdout(Stdio::from(std::fs::File::create(logs_dir.join("qb.log"))?))
        .stderr(Stdio::from(std::fs::File::create(logs_dir.join("qb.err.log"))?));
    append_storage_args(&mut cmd_b, storage_cfg, &store_prefix);
    let child_b = cmd_b.spawn().context("spawn queue_node B")?;
    guard.0.push(child_b);
    wait_http_ready(&format!("{url_b}/health"), Duration::from_secs(15)).await?;

    let start_b = client
        .request(
            Request::builder()
                .method("POST")
                .uri(format!("{url_b}/start_workers"))
                .body(Full::new(Bytes::new()))?,
        )
        .await?;
    assert!(start_b.status().is_success());

    // Wait for Node B to drain all 5,000 jobs to completion or dead_letter
    let mut final_b: QueueStatusResp;
    let deadline_b = Instant::now() + Duration::from_secs(60);
    loop {
        let r = client.get(format!("{url_b}/status").parse()?).await?;
        let b = r.into_body().collect().await?.to_bytes();
        final_b = serde_json::from_slice(&b)?;
        if (final_b.pending == 0 && final_b.leased == 0) || Instant::now() >= deadline_b {
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    let drain_elapsed_ms = t_start.elapsed().as_secs_f64() * 1000.0;

    let lost_jobs = (total_jobs as i64) - final_b.total_jobs;
    let duplicate_completions = final_b.sum_completed_count - final_b.completed;

    drop(guard);

    Ok(QueueFailoverReport {
        storage_backend: backend_label,
        total_jobs_enqueued: total_jobs,
        expected_completed,
        expected_dead_letter,
        completed_before_kill_on_node_a: status_a.completed,
        leased_in_flight_at_kill: status_a.leased,
        node_b_leases_reclaimed: final_b.leases_reclaimed,
        final_completed: final_b.completed,
        final_dead_letter: final_b.dead_letter,
        final_pending: final_b.pending,
        final_leased: final_b.leased,
        sum_completed_count: final_b.sum_completed_count,
        max_completed_count: final_b.max_completed_count,
        lost_jobs,
        duplicate_completions,
        backoff_retries_executed: final_b.backoff_retries_executed,
        node_b_integrity_check: final_b.integrity_check,
        drain_elapsed_ms,
    })
}

pub async fn run_stage9(
    work_dir: &Path,
    storage_cfg: &StorageConfig,
    queue_bin: &Path,
) -> Result<Stage9Report> {
    let rag = run_rag_benchmark(work_dir)?;
    let durable_queue_failover =
        run_queue_failover_bench(work_dir, storage_cfg, queue_bin).await?;
    Ok(Stage9Report {
        rag,
        durable_queue_failover,
    })
}

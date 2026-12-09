use crate::metrics::{trim_allocator, LatencyRecorder, LatencyStats, SmapsRollup};
use crate::stage2_wal_rep::sha256_file;
use crate::stage6_finops::MeteringRecord;
use anyhow::{anyhow, bail, Context, Result};
use arc_swap::ArcSwap;
use arrow_array::{
    Array, ArrayRef, BinaryArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::TryStreamExt;
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOpts, PutOptions, PutPayload, PutResult,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_writer::ArrowWriter;
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use parquet::arrow::ProjectionMask;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use rusqlite::{params, Connection, OpenFlags};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::io::Write;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const NUM_CATEGORIES: usize = 20;
const NUM_BRANDS: usize = 50;
const NUM_KEYWORDS: usize = 1000;
const EMBEDDING_DIMS: usize = 64;
const REGIONS: [&str; 5] = ["us-east", "us-west", "eu-central", "sa-east", "ap-south"];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SealedDatasetInfo {
    pub s3_key_v1: String,
    pub v1_rows: usize,
    pub v1_raw_bytes: u64,
    pub v1_zst_bytes: u64,
    pub v1_compression_ratio: f64,
    pub v1_build_and_seal_ms: f64,
    pub v1_download_and_decompress_ms: f64,
    pub v1_sha256_match: bool,
    pub v1_no_wal_or_shm_files: bool,
    pub v1_integrity_check: String,
    pub v1_mmap_size_active: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SharedReadBenchmark {
    pub concurrent_threads: usize,
    pub duration_secs_per_mode: f64,
    pub immutable_mmap_total_queries: u64,
    pub immutable_mmap_qps: f64,
    pub immutable_mmap_latency: LatencyStats,
    pub wal_std_total_queries: u64,
    pub wal_std_qps: f64,
    pub wal_std_latency: LatencyStats,
    pub qps_speedup_ratio: f64,
    pub p99_speedup_ratio: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RamScalePoint {
    pub open_connections: usize,
    pub rss_mb: f64,
    pub pss_mb: f64,
    pub pss_file_mb: f64,
    pub pss_anon_mb: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RamSharingComparison {
    pub baseline_pss_mb: f64,
    pub immutable_points: Vec<RamScalePoint>,
    pub immutable_extra_pss_per_client_mb: f64,
    pub immutable_extra_pss_file_mb: f64,
    pub wal_std_points: Vec<RamScalePoint>,
    pub wal_std_extra_pss_per_client_mb: f64,
    pub dedicated_db_per_client_mb: f64,
    pub physical_ram_savings_vs_wal_ratio: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZeroDowntimeSwapStats {
    pub s3_key_v2: String,
    pub v2_rows: i64,
    pub v2_raw_bytes: u64,
    pub v2_zst_bytes: u64,
    pub v2_build_upload_download_ms: f64,
    pub swap_atomic_ns: u64,
    pub swap_workers: usize,
    pub simulated_tenants: usize,
    pub total_queries: u64,
    pub v1_queries_served: u64,
    pub v2_queries_served: u64,
    pub v2_new_records_verified_queries: u64,
    pub swap_errors: u64,
    pub lock_blocked_errors: u64,
    pub swap_window_latency: LatencyStats,
    pub metering_jsonl_path: String,
    pub metering_records_count: usize,
    pub metering_total_db_reads: u64,
    pub metering_schema_valid: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParquetAnalyticsComparison {
    pub s3_key_parquet: String,
    pub parquet_file_bytes: u64,
    pub parquet_row_groups: usize,
    pub sqlite_raw_bytes: u64,
    pub sqlite_group_by_cold_ms: f64,
    pub sqlite_group_by_warm_ms: f64,
    pub sqlite_group_by_pss_delta_mb: f64,
    pub parquet_s3_projected_cold_ms: f64,
    pub parquet_s3_projected_warm_ms: f64,
    pub parquet_s3_projected_pss_delta_mb: f64,
    pub parquet_local_projected_warm_ms: f64,
    pub parquet_s3_bytes_fetched_per_query: u64,
    pub parquet_s3_range_requests_per_query: u64,
    pub parquet_s3_bytes_skipped_pct: f64,
    pub groups_verified: usize,
    pub results_exact_match: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stage11Report {
    pub storage_backend: String,
    pub sealed: SealedDatasetInfo,
    pub read_benchmark: SharedReadBenchmark,
    pub ram_sharing: RamSharingComparison,
    pub zero_downtime_swap: ZeroDowntimeSwapStats,
    pub parquet_analytics: ParquetAnalyticsComparison,
}

#[derive(Debug, Clone)]
struct DatasetVersion {
    version_id: u32,
    uri: String,
    mmap_size_bytes: i64,
}

struct SharedDatasetRouter {
    active: Arc<ArcSwap<DatasetVersion>>,
}

/// ObjectStore wrapper that records exact HTTP GET / Range GET bytes fetched by ParquetObjectReader.
struct CountingObjectStore {
    inner: Arc<dyn ObjectStore>,
    bytes_fetched: Arc<AtomicU64>,
    range_requests: Arc<AtomicU64>,
}

impl fmt::Debug for CountingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CountingObjectStore")
            .field("bytes_fetched", &self.bytes_fetched.load(Ordering::Relaxed))
            .field(
                "range_requests",
                &self.range_requests.load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl fmt::Display for CountingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CountingObjectStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CountingObjectStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: PutMultipartOpts,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let is_head = options.head;
        let res = self.inner.get_opts(location, options).await?;
        if !is_head {
            self.range_requests.fetch_add(1, Ordering::Relaxed);
        }
        Ok(res)
    }

    async fn get_range(&self, location: &ObjPath, range: Range<usize>) -> object_store::Result<Bytes> {
        let b = self.inner.get_range(location, range).await?;
        self.range_requests.fetch_add(1, Ordering::Relaxed);
        self.bytes_fetched
            .fetch_add(b.len() as u64, Ordering::Relaxed);
        Ok(b)
    }

    async fn get_ranges(
        &self,
        location: &ObjPath,
        ranges: &[Range<usize>],
    ) -> object_store::Result<Vec<Bytes>> {
        let out = self.inner.get_ranges(location, ranges).await?;
        let sum: u64 = out.iter().map(|b| b.len() as u64).sum();
        self.range_requests
            .fetch_add(ranges.len() as u64, Ordering::Relaxed);
        self.bytes_fetched.fetch_add(sum, Ordering::Relaxed);
        Ok(out)
    }

    async fn head(&self, location: &ObjPath) -> object_store::Result<ObjectMeta> {
        self.inner.head(location).await
    }

    async fn delete(&self, location: &ObjPath) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'_, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

fn dataset_obj_path(prefix: &str, name: &str) -> ObjPath {
    if prefix.is_empty() {
        ObjPath::from(format!("datasets/catalogo/{name}"))
    } else {
        ObjPath::from(format!("{prefix}/datasets/catalogo/{name}"))
    }
}

fn deterministic_embedding(id: usize) -> Vec<u8> {
    let mut state = (id as u64).wrapping_mul(6364136223846793005).wrapping_add(17);
    let mut vals = [0.0f32; EMBEDDING_DIMS];
    let mut norm_sq = 0.0f32;
    for v in &mut vals {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let f = (((state >> 32) as u32) as f32 / (u32::MAX as f32)) - 0.5;
        *v = f;
        norm_sq += f * f;
    }
    let inv = 1.0 / norm_sq.sqrt().max(1e-6);
    let mut bytes = Vec::with_capacity(EMBEDDING_DIMS * 4);
    for v in &vals {
        bytes.extend_from_slice(&(*v * inv).to_le_bytes());
    }
    bytes
}

fn insert_catalog_rows(conn: &Connection, start_id: usize, count: usize, release_ver: i64) -> Result<()> {
    let tx = conn.unchecked_transaction()?;
    {
        let mut stmt = tx.prepare_cached(
            "INSERT INTO catalog_items (
                id, sku, category, brand, region, price_cents, rating, stock, in_stock, release_ver,
                title, description, embedding
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        )?;
        for offset in 0..count {
            let id = start_id + offset;
            let cat_idx = id % NUM_CATEGORIES;
            let brand_idx = (id / 3) % NUM_BRANDS;
            let reg_idx = (id / 7) % REGIONS.len();
            let kw_idx = (id * 13 + cat_idx) % NUM_KEYWORDS;
            let price_cents = 500 + ((id * 37 + cat_idx * 113) % 95_000) as i64;
            let rating = 3.0 + (((id * 19 + brand_idx) % 200) as f64) / 100.0;
            let stock = ((id * 11) % 250) as i64;
            let in_stock = if stock > 0 { 1i64 } else { 0i64 };
            let sku = format!("SKU-{cat_idx:02}-{id:06}");
            let category = format!("cat-{cat_idx:02}");
            let brand = format!("brand-{brand_idx:02}");
            let region = REGIONS[reg_idx];
            let release_kw = if release_ver >= 2 { "novaedge_v2 " } else { "" };
            let title = format!(
                "{release_kw}Edge Catalog Item {id} kw{kw_idx:03} {brand} {category}"
            );
            let description = format!(
                "{release_kw}Curated immutable shared record #{id} for {category} in {region} featuring kw{kw_idx:03} high throughput telemetry and edge vector metadata"
            );
            let emb = deterministic_embedding(id);
            stmt.execute(params![
                id as i64,
                sku,
                category,
                brand,
                region,
                price_cents,
                rating,
                stock,
                in_stock,
                release_ver,
                title,
                description,
                emb
            ])?;
        }
    }
    tx.commit()?;
    Ok(())
}

fn build_and_seal_v1(db_path: &Path, total_rows: usize) -> Result<()> {
    if db_path.exists() {
        let _ = std::fs::remove_file(db_path);
    }
    for s in ["-wal", "-shm", "-journal"] {
        let p = PathBuf::from(format!("{}{}", db_path.display(), s));
        if p.exists() {
            let _ = std::fs::remove_file(p);
        }
    }

    {
        let conn = Connection::open(db_path)?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=OFF;
             PRAGMA temp_store=MEMORY;
             PRAGMA page_size=4096;
             CREATE TABLE catalog_items (
                 id INTEGER PRIMARY KEY,
                 sku TEXT NOT NULL,
                 category TEXT NOT NULL,
                 brand TEXT NOT NULL,
                 region TEXT NOT NULL,
                 price_cents INTEGER NOT NULL,
                 rating REAL NOT NULL,
                 stock INTEGER NOT NULL,
                 in_stock INTEGER NOT NULL,
                 release_ver INTEGER NOT NULL,
                 title TEXT NOT NULL,
                 description TEXT NOT NULL,
                 embedding BLOB NOT NULL
             );
             CREATE VIRTUAL TABLE catalog_fts USING fts5(
                 title,
                 description,
                 category,
                 content='catalog_items',
                 content_rowid='id'
             );",
        )?;

        insert_catalog_rows(&conn, 1, total_rows, 1)?;

        conn.execute_batch(
            "CREATE INDEX idx_items_cat_price ON catalog_items(category, in_stock, price_cents, rating DESC);
             INSERT INTO catalog_fts(catalog_fts) VALUES('rebuild');
             PRAGMA synchronous=NORMAL;
             PRAGMA journal_mode=DELETE;
             VACUUM;
             ANALYZE;
             PRAGMA optimize;
             PRAGMA journal_mode=DELETE;",
        )?;
    }

    let wal_path = PathBuf::from(format!("{}-wal", db_path.display()));
    let shm_path = PathBuf::from(format!("{}-shm", db_path.display()));
    if wal_path.exists() || shm_path.exists() {
        bail!("sealed v1 DB unexpectedly left -wal/-shm sidecar files behind");
    }

    let ro = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let ic: String = ro.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
    if ic != "ok" {
        bail!("v1 integrity_check failed: {ic}");
    }
    Ok(())
}

fn build_and_seal_v2(v1_path: &Path, v2_path: &Path, extra_rows: usize, base_rows: usize) -> Result<i64> {
    if v2_path.exists() {
        let _ = std::fs::remove_file(v2_path);
    }
    for s in ["-wal", "-shm", "-journal"] {
        let p = PathBuf::from(format!("{}{}", v2_path.display(), s));
        if p.exists() {
            let _ = std::fs::remove_file(p);
        }
    }
    std::fs::copy(v1_path, v2_path).context("copy v1.db to build v2")?;

    {
        let conn = Connection::open(v2_path)?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=OFF;
             PRAGMA temp_store=MEMORY;",
        )?;
        insert_catalog_rows(&conn, base_rows + 1, extra_rows, 2)?;
        conn.execute(
            "INSERT INTO catalog_fts(rowid, title, description, category)
             SELECT id, title, description, category FROM catalog_items WHERE id > ?1",
            params![base_rows as i64],
        )?;
        conn.execute_batch(
            "PRAGMA journal_mode=DELETE;
             ANALYZE;
             PRAGMA optimize;
             PRAGMA journal_mode=DELETE;",
        )?;
    }

    let wal_path = PathBuf::from(format!("{}-wal", v2_path.display()));
    let shm_path = PathBuf::from(format!("{}-shm", v2_path.display()));
    if wal_path.exists() || shm_path.exists() {
        bail!("sealed v2 DB unexpectedly left -wal/-shm sidecar files behind");
    }

    let ro = Connection::open_with_flags(v2_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let ic: String = ro.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
    if ic != "ok" {
        bail!("v2 integrity_check failed: {ic}");
    }
    let count: i64 = ro.query_row("SELECT COUNT(*) FROM catalog_items", [], |r| r.get(0))?;
    Ok(count)
}

fn immutable_uri(path: &Path) -> Result<String> {
    let abs = std::fs::canonicalize(path)
        .with_context(|| format!("canonicalize path {:?}", path))?;
    Ok(format!("file:{}?mode=ro&immutable=1", abs.display()))
}

fn open_immutable_mmap(uri: &str, mmap_bytes: i64, cache_kb: i64) -> Result<(Connection, i64)> {
    let conn = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.execute_batch(&format!(
        "PRAGMA mmap_size = {mmap_bytes};
         PRAGMA query_only = ON;
         PRAGMA cache_size = -{cache_kb};
         PRAGMA temp_store = MEMORY;"
    ))?;
    let active_mmap: i64 = conn.query_row("PRAGMA mmap_size;", [], |r| r.get(0))?;
    Ok((conn, active_mmap))
}

fn open_standard_wal_reader(path: &Path, cache_kb: i64) -> Result<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.execute_batch(&format!(
        "PRAGMA query_only = ON;
         PRAGMA mmap_size = 0;
         PRAGMA cache_size = -{cache_kb};
         PRAGMA busy_timeout = 5000;
         PRAGMA temp_store = MEMORY;"
    ))?;
    Ok(conn)
}

const SHARED_FTS_QUERY_SQL: &str = "
    SELECT c.id, c.sku, c.price_cents, c.rating, c.title
    FROM catalog_fts f
    JOIN catalog_items c ON c.id = f.rowid
    WHERE catalog_fts MATCH ?1
      AND c.category = ?2
      AND c.price_cents <= ?3
      AND c.in_stock = 1
    ORDER BY c.rating DESC
    LIMIT 10
";

fn run_fts_query_step(conn: &Connection, step: usize) -> Result<usize> {
    let cat_idx = step % NUM_CATEGORIES;
    let kw_idx = (step * 7 + cat_idx) % NUM_KEYWORDS;
    let max_price = 30_000 + ((step * 997) % 65_000) as i64;
    let kw = format!("kw{kw_idx:03}");
    let cat = format!("cat-{cat_idx:02}");
    let mut stmt = conn.prepare_cached(SHARED_FTS_QUERY_SQL)?;
    let mut rows = stmt.query(params![kw, cat, max_price])?;
    let mut cnt = 0usize;
    while let Some(r) = rows.next()? {
        let _id: i64 = r.get(0)?;
        cnt += 1;
    }
    Ok(cnt)
}

fn bench_concurrent_reads_immutable(
    uri: &str,
    mmap_bytes: i64,
    threads: usize,
    duration: Duration,
) -> Result<(u64, LatencyStats)> {
    // Warm Page Cache once
    {
        let (warm_conn, active_mmap) = open_immutable_mmap(uri, mmap_bytes, 128)?;
        if active_mmap <= 0 {
            bail!("expected active PRAGMA mmap_size > 0, got {active_mmap}");
        }
        for s in 0..400 {
            let _ = run_fts_query_step(&warm_conn, s)?;
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let total_ops = Arc::new(AtomicU64::new(0));
    let ready = Arc::new(AtomicU64::new(0));
    let go = Arc::new(AtomicBool::new(false));

    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let uri_s = uri.to_string();
        let stop_c = Arc::clone(&stop);
        let ops_c = Arc::clone(&total_ops);
        let ready_c = Arc::clone(&ready);
        let go_c = Arc::clone(&go);
        handles.push(std::thread::spawn(move || -> Result<LatencyRecorder> {
            let (conn, _) = open_immutable_mmap(&uri_s, mmap_bytes, 128)?;
            for w in 0..20 {
                let _ = run_fts_query_step(&conn, tid * 100 + w)?;
            }
            ready_c.fetch_add(1, Ordering::Release);
            while !go_c.load(Ordering::Acquire) {
                std::hint::spin_loop();
            }
            let mut rec = LatencyRecorder::new();
            let mut step = tid * 13;
            while !stop_c.load(Ordering::Relaxed) {
                let t0 = Instant::now();
                let _ = run_fts_query_step(&conn, step)?;
                rec.record_us(t0.elapsed().as_micros().max(1) as u64);
                ops_c.fetch_add(1, Ordering::Relaxed);
                step += 1;
            }
            Ok(rec)
        }));
    }

    while ready.load(Ordering::Acquire) < threads as u64 {
        std::thread::sleep(Duration::from_millis(2));
    }
    go.store(true, Ordering::Release);
    std::thread::sleep(duration);
    stop.store(true, Ordering::Release);

    let mut merged = LatencyRecorder::new();
    for h in handles {
        let r = h.join().map_err(|_| anyhow!("immutable thread panicked"))??;
        merged.merge(&r);
    }
    Ok((total_ops.load(Ordering::Relaxed), merged.finish()))
}

fn bench_concurrent_reads_wal_std(
    wal_db_path: &Path,
    threads: usize,
    duration: Duration,
) -> Result<(u64, LatencyStats)> {
    // Warm WAL once
    {
        let warm = open_standard_wal_reader(wal_db_path, 2000)?;
        for s in 0..400 {
            let _ = run_fts_query_step(&warm, s)?;
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let total_ops = Arc::new(AtomicU64::new(0));
    let ready = Arc::new(AtomicU64::new(0));
    let go = Arc::new(AtomicBool::new(false));

    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let p = wal_db_path.to_path_buf();
        let stop_c = Arc::clone(&stop);
        let ops_c = Arc::clone(&total_ops);
        let ready_c = Arc::clone(&ready);
        let go_c = Arc::clone(&go);
        handles.push(std::thread::spawn(move || -> Result<LatencyRecorder> {
            let conn = open_standard_wal_reader(&p, 2000)?;
            for w in 0..20 {
                let _ = run_fts_query_step(&conn, tid * 100 + w)?;
            }
            ready_c.fetch_add(1, Ordering::Release);
            while !go_c.load(Ordering::Acquire) {
                std::hint::spin_loop();
            }
            let mut rec = LatencyRecorder::new();
            let mut step = tid * 13;
            while !stop_c.load(Ordering::Relaxed) {
                let t0 = Instant::now();
                let _ = run_fts_query_step(&conn, step)?;
                rec.record_us(t0.elapsed().as_micros().max(1) as u64);
                ops_c.fetch_add(1, Ordering::Relaxed);
                step += 1;
            }
            Ok(rec)
        }));
    }

    while ready.load(Ordering::Acquire) < threads as u64 {
        std::thread::sleep(Duration::from_millis(2));
    }
    go.store(true, Ordering::Release);
    std::thread::sleep(duration);
    stop.store(true, Ordering::Release);

    let mut merged = LatencyRecorder::new();
    for h in handles {
        let r = h.join().map_err(|_| anyhow!("wal thread panicked"))??;
        merged.merge(&r);
    }
    Ok((total_ops.load(Ordering::Relaxed), merged.finish()))
}

fn measure_ram_sharing(
    v1_uri: &str,
    v1_raw_bytes: u64,
    wal_db_path: &Path,
    mmap_bytes: i64,
) -> Result<RamSharingComparison> {
    let counts = [1usize, 32, 128];

    // Pre-warm Page Cache cleanly once and then measure clean baseline after dropping warmup
    {
        let (c, _) = open_immutable_mmap(v1_uri, mmap_bytes, 128)?;
        let _: i64 = c.query_row(
            "SELECT SUM(length(title) + length(description) + length(embedding)) FROM catalog_items",
            [],
            |r| r.get(0),
        )?;
        let _: i64 = c.query_row(
            "SELECT COUNT(*) FROM catalog_fts WHERE catalog_fts MATCH 'edge'",
            [],
            |r| r.get(0),
        )?;
        for s in 0..50 {
            let _ = run_fts_query_step(&c, s)?;
        }
    }
    trim_allocator();
    let baseline = SmapsRollup::read();

    // 1. Immutable + mmap scaling (1 -> 32 -> 128 open connections)
    let mut imm_conns: Vec<Connection> = Vec::with_capacity(128);
    let mut imm_points = Vec::with_capacity(counts.len());
    for &target in &counts {
        while imm_conns.len() < target {
            let idx = imm_conns.len();
            let (conn, _) = open_immutable_mmap(v1_uri, mmap_bytes, 128)?;
            if idx == 0 {
                // Ensure the entire 65MB file mapping is resident in Linux Page Cache from conn #1
                let _: i64 = conn.query_row(
                    "SELECT SUM(length(title) + length(description) + length(embedding)) FROM catalog_items",
                    [],
                    |r| r.get(0),
                )?;
            }
            for q in 0..10 {
                let _ = run_fts_query_step(&conn, idx * 7 + q)?;
            }
            imm_conns.push(conn);
        }
        trim_allocator();
        let m = SmapsRollup::read();
        imm_points.push(RamScalePoint {
            open_connections: target,
            rss_mb: m.rss_mb(),
            pss_mb: m.pss_mb(),
            pss_file_mb: m.pss_file_mb(),
            pss_anon_mb: m.pss_anon_mb(),
        });
    }
    drop(imm_conns);
    trim_allocator();

    // 2. Standard WAL scaling without mmap (1 -> 32 -> 128 open connections)
    let mut wal_conns: Vec<Connection> = Vec::with_capacity(128);
    let mut wal_points = Vec::with_capacity(counts.len());
    for &target in &counts {
        while wal_conns.len() < target {
            let idx = wal_conns.len();
            let conn = open_standard_wal_reader(wal_db_path, 2000)?;
            // Deterministically fault ~2MB of distinct row/index pages into each WAL connection's private pcache
            let lo = ((idx * 650) % 90_000) as i64 + 1;
            let hi = lo + 6500;
            let _: i64 = conn.query_row(
                "SELECT SUM(length(embedding)) FROM catalog_items WHERE id BETWEEN ?1 AND ?2",
                params![lo, hi],
                |r| r.get(0),
            )?;
            for q in 0..10 {
                let _ = run_fts_query_step(&conn, idx * 11 + q)?;
            }
            wal_conns.push(conn);
        }
        trim_allocator();
        let m = SmapsRollup::read();
        wal_points.push(RamScalePoint {
            open_connections: target,
            rss_mb: m.rss_mb(),
            pss_mb: m.pss_mb(),
            pss_file_mb: m.pss_file_mb(),
            pss_anon_mb: m.pss_anon_mb(),
        });
    }
    drop(wal_conns);
    trim_allocator();

    let imm_1 = &imm_points[0];
    let imm_128 = &imm_points[2];
    let wal_1 = &wal_points[0];
    let wal_128 = &wal_points[2];

    let imm_extra_pss_per_client = ((imm_128.pss_mb - imm_1.pss_mb).max(0.0)) / 127.0;
    let imm_extra_pss_file = (imm_128.pss_file_mb - imm_1.pss_file_mb).max(0.0);
    let wal_extra_pss_per_client = ((wal_128.pss_mb - wal_1.pss_mb).max(0.0)) / 127.0;

    let dedicated_db_per_client_mb = v1_raw_bytes as f64 / (1024.0 * 1024.0);
    let savings_ratio = if imm_extra_pss_per_client > 0.0001 {
        wal_extra_pss_per_client / imm_extra_pss_per_client
    } else {
        1.0
    };

    Ok(RamSharingComparison {
        baseline_pss_mb: baseline.pss_mb(),
        immutable_points: imm_points,
        immutable_extra_pss_per_client_mb: imm_extra_pss_per_client,
        immutable_extra_pss_file_mb: imm_extra_pss_file,
        wal_std_points: wal_points,
        wal_std_extra_pss_per_client_mb: wal_extra_pss_per_client,
        dedicated_db_per_client_mb,
        physical_ram_savings_vs_wal_ratio: savings_ratio,
    })
}

async fn upload_put_create(
    store: &Arc<dyn ObjectStore>,
    path: &ObjPath,
    data: Vec<u8>,
) -> Result<()> {
    let _ = store.delete(path).await;
    store
        .put_opts(
            path,
            PutPayload::from_bytes(Bytes::from(data)),
            PutMode::Create.into(),
        )
        .await
        .with_context(|| format!("PutMode::Create upload failed for {}", path))?;
    Ok(())
}

fn export_v1_to_parquet(v1_path: &Path, parquet_path: &Path) -> Result<(u64, usize)> {
    let conn = Connection::open_with_flags(v1_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sku", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("brand", DataType::Utf8, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("price_cents", DataType::Int64, false),
        Field::new("rating", DataType::Float64, false),
        Field::new("stock", DataType::Int64, false),
        Field::new("in_stock", DataType::Int32, false),
        Field::new("title", DataType::Utf8, false),
        Field::new("description", DataType::Utf8, false),
        Field::new("embedding", DataType::Binary, false),
    ]));

    let file = File::create(parquet_path)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_max_row_group_size(10_000)
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))?;

    let mut stmt = conn.prepare(
        "SELECT id, sku, category, brand, region, price_cents, rating, stock, in_stock, title, description, embedding
         FROM catalog_items ORDER BY id",
    )?;
    let mut rows = stmt.query([])?;

    let batch_cap = 10_000usize;
    let mut ids = Vec::with_capacity(batch_cap);
    let mut skus = Vec::with_capacity(batch_cap);
    let mut cats = Vec::with_capacity(batch_cap);
    let mut brands = Vec::with_capacity(batch_cap);
    let mut regs = Vec::with_capacity(batch_cap);
    let mut prices = Vec::with_capacity(batch_cap);
    let mut ratings = Vec::with_capacity(batch_cap);
    let mut stocks = Vec::with_capacity(batch_cap);
    let mut in_stocks = Vec::with_capacity(batch_cap);
    let mut titles = Vec::with_capacity(batch_cap);
    let mut descs = Vec::with_capacity(batch_cap);
    let mut embs: Vec<Vec<u8>> = Vec::with_capacity(batch_cap);

    let mut row_groups = 0usize;
    let flush_batch = |writer: &mut ArrowWriter<File>,
                       schema: &Arc<Schema>,
                       ids: &mut Vec<i64>,
                       skus: &mut Vec<String>,
                       cats: &mut Vec<String>,
                       brands: &mut Vec<String>,
                       regs: &mut Vec<String>,
                       prices: &mut Vec<i64>,
                       ratings: &mut Vec<f64>,
                       stocks: &mut Vec<i64>,
                       in_stocks: &mut Vec<i32>,
                       titles: &mut Vec<String>,
                       descs: &mut Vec<String>,
                       embs: &mut Vec<Vec<u8>>|
     -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let emb_refs: Vec<&[u8]> = embs.iter().map(|v| v.as_slice()).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(std::mem::take(ids))) as ArrayRef,
                Arc::new(StringArray::from(std::mem::take(skus))) as ArrayRef,
                Arc::new(StringArray::from(std::mem::take(cats))) as ArrayRef,
                Arc::new(StringArray::from(std::mem::take(brands))) as ArrayRef,
                Arc::new(StringArray::from(std::mem::take(regs))) as ArrayRef,
                Arc::new(Int64Array::from(std::mem::take(prices))) as ArrayRef,
                Arc::new(Float64Array::from(std::mem::take(ratings))) as ArrayRef,
                Arc::new(Int64Array::from(std::mem::take(stocks))) as ArrayRef,
                Arc::new(Int32Array::from(std::mem::take(in_stocks))) as ArrayRef,
                Arc::new(StringArray::from(std::mem::take(titles))) as ArrayRef,
                Arc::new(StringArray::from(std::mem::take(descs))) as ArrayRef,
                Arc::new(BinaryArray::from_vec(emb_refs)) as ArrayRef,
            ],
        )?;
        embs.clear();
        writer.write(&batch)?;
        writer.flush()?;
        Ok(())
    };

    while let Some(r) = rows.next()? {
        ids.push(r.get(0)?);
        skus.push(r.get(1)?);
        cats.push(r.get(2)?);
        brands.push(r.get(3)?);
        regs.push(r.get(4)?);
        prices.push(r.get(5)?);
        ratings.push(r.get(6)?);
        stocks.push(r.get(7)?);
        in_stocks.push(r.get(8)?);
        titles.push(r.get(9)?);
        descs.push(r.get(10)?);
        embs.push(r.get(11)?);
        if ids.len() == batch_cap {
            flush_batch(
                &mut writer,
                &schema,
                &mut ids,
                &mut skus,
                &mut cats,
                &mut brands,
                &mut regs,
                &mut prices,
                &mut ratings,
                &mut stocks,
                &mut in_stocks,
                &mut titles,
                &mut descs,
                &mut embs,
            )?;
            row_groups += 1;
        }
    }
    if !ids.is_empty() {
        flush_batch(
            &mut writer,
            &schema,
            &mut ids,
            &mut skus,
            &mut cats,
            &mut brands,
            &mut regs,
            &mut prices,
            &mut ratings,
            &mut stocks,
            &mut in_stocks,
            &mut titles,
            &mut descs,
            &mut embs,
        )?;
        row_groups += 1;
    }
    writer.close()?;
    let size = std::fs::metadata(parquet_path)?.len();
    Ok((size, row_groups))
}

#[derive(Debug, Clone, Default)]
struct GroupAgg {
    count: i64,
    sum_price: i64,
    sum_rating: f64,
    sum_stock: i64,
}

fn sqlite_group_by_query(uri: &str, mmap_bytes: i64) -> Result<BTreeMap<(String, String), (i64, i64, f64, i64)>> {
    let (conn, _) = open_immutable_mmap(uri, mmap_bytes, 128)?;
    let mut stmt = conn.prepare(
        "SELECT category, region, COUNT(*), SUM(price_cents), AVG(rating), SUM(stock)
         FROM catalog_items
         GROUP BY category, region",
    )?;
    let mut rows = stmt.query([])?;
    let mut out = BTreeMap::new();
    while let Some(r) = rows.next()? {
        let cat: String = r.get(0)?;
        let reg: String = r.get(1)?;
        let cnt: i64 = r.get(2)?;
        let sum_p: i64 = r.get(3)?;
        let avg_r: f64 = r.get(4)?;
        let sum_s: i64 = r.get(5)?;
        out.insert((cat, reg), (cnt, sum_p, avg_r, sum_s));
    }
    Ok(out)
}

fn accumulate_batch(
    batch: &RecordBatch,
    map: &mut FxHashMap<(String, String), GroupAgg>,
) -> Result<()> {
    let cats = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| anyhow!("missing category col"))?;
    let regs = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| anyhow!("missing region col"))?;
    let prices = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| anyhow!("missing price_cents col"))?;
    let ratings = batch
        .column(3)
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| anyhow!("missing rating col"))?;
    let stocks = batch
        .column(4)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| anyhow!("missing stock col"))?;

    for i in 0..batch.num_rows() {
        let cat = cats.value(i);
        let reg = regs.value(i);
        let price = prices.value(i);
        let rating = ratings.value(i);
        let stock = stocks.value(i);
        if let Some(entry) = map.get_mut(&(cat.to_string(), reg.to_string())) {
            entry.count += 1;
            entry.sum_price += price;
            entry.sum_rating += rating;
            entry.sum_stock += stock;
        } else {
            map.insert(
                (cat.to_string(), reg.to_string()),
                GroupAgg {
                    count: 1,
                    sum_price: price,
                    sum_rating: rating,
                    sum_stock: stock,
                },
            );
        }
    }
    Ok(())
}

async fn parquet_s3_group_by(
    counting_store: Arc<CountingObjectStore>,
    _obj_path: &ObjPath,
    meta: ObjectMeta,
) -> Result<BTreeMap<(String, String), (i64, i64, f64, i64)>> {
    let store_dyn: Arc<dyn ObjectStore> = counting_store;
    let reader = ParquetObjectReader::new(store_dyn, meta);
    let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
    // Columns 2=category, 4=region, 5=price_cents, 6=rating, 7=stock
    let mask = ProjectionMask::roots(builder.parquet_schema(), [2, 4, 5, 6, 7]);
    let mut stream = builder.with_projection(mask).build()?;
    let mut map: FxHashMap<(String, String), GroupAgg> = FxHashMap::default();
    while let Some(batch) = stream.try_next().await? {
        accumulate_batch(&batch, &mut map)?;
    }
    let out = map
        .into_iter()
        .map(|(k, v)| (k, (v.count, v.sum_price, v.sum_rating / v.count as f64, v.sum_stock)))
        .collect();
    Ok(out)
}

fn parquet_local_group_by(parquet_path: &Path) -> Result<BTreeMap<(String, String), (i64, i64, f64, i64)>> {
    let file = File::open(parquet_path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), [2, 4, 5, 6, 7]);
    let reader = builder.with_projection(mask).build()?;
    let mut map: FxHashMap<(String, String), GroupAgg> = FxHashMap::default();
    for batch_res in reader {
        let batch = batch_res?;
        accumulate_batch(&batch, &mut map)?;
    }
    let out = map
        .into_iter()
        .map(|(k, v)| (k, (v.count, v.sum_price, v.sum_rating / v.count as f64, v.sum_stock)))
        .collect();
    Ok(out)
}

fn median_of_three(vals: &mut [f64]) -> f64 {
    vals.sort_by(|a, b| a.total_cmp(b));
    vals[vals.len() / 2]
}

pub async fn run_stage11(
    work_dir: &Path,
    store: &Arc<dyn ObjectStore>,
    storage_backend: &str,
    metering_stage11_path: &Path,
) -> Result<Stage11Report> {
    let stage_dir = work_dir.join("stage11");
    if stage_dir.exists() {
        std::fs::remove_dir_all(&stage_dir)?;
    }
    std::fs::create_dir_all(&stage_dir)?;
    let local_cache_dir = stage_dir.join("local_cache");
    std::fs::create_dir_all(&local_cache_dir)?;

    if let Some(p) = metering_stage11_path.parent() {
        std::fs::create_dir_all(p)?;
    }

    let prefix = if storage_backend.starts_with("S3 ") {
        "stage11_run".to_string()
    } else {
        String::new()
    };

    // ---------------------------------------------------------
    // 1. Build, Seal (DELETE + VACUUM + ANALYZE), Compress & Publish v1.db.zst
    // ---------------------------------------------------------
    let v1_rows = 100_000usize;
    let v1_build_path = stage_dir.join("v1_build.db");
    let v1_key = if prefix.is_empty() {
        ObjPath::from("datasets/catalogo/v1.db.zst")
    } else {
        dataset_obj_path(&prefix, "v1.db.zst")
    };
    let s3_key_v1_str = "datasets/catalogo/v1.db.zst".to_string();

    let t_seal0 = Instant::now();
    build_and_seal_v1(&v1_build_path, v1_rows)?;
    let v1_raw_bytes = std::fs::metadata(&v1_build_path)?.len();
    let v1_orig_sha = sha256_file(&v1_build_path)?;
    let v1_bytes = std::fs::read(&v1_build_path)?;
    let v1_zst = zstd::bulk::compress(&v1_bytes, 3)?;
    let v1_zst_bytes = v1_zst.len() as u64;
    drop(v1_bytes);
    upload_put_create(store, &v1_key, v1_zst).await?;
    let v1_build_and_seal_ms = t_seal0.elapsed().as_secs_f64() * 1000.0;

    // Download & decompress into local_cache/v1.db atomically
    let v1_local_path = local_cache_dir.join("v1.db");
    let v1_tmp_path = local_cache_dir.join("v1.db.tmp");
    let t_dl0 = Instant::now();
    let dl_bytes = store.get(&v1_key).await?.bytes().await?;
    let decompressed_v1 = zstd::stream::decode_all(dl_bytes.as_ref())?;
    std::fs::write(&v1_tmp_path, &decompressed_v1)?;
    std::fs::rename(&v1_tmp_path, &v1_local_path)?;
    let v1_download_and_decompress_ms = t_dl0.elapsed().as_secs_f64() * 1000.0;
    drop(decompressed_v1);

    let v1_dl_sha = sha256_file(&v1_local_path)?;
    let v1_sha256_match = v1_dl_sha == v1_orig_sha;
    let v1_no_wal_or_shm = !PathBuf::from(format!("{}-wal", v1_local_path.display())).exists()
        && !PathBuf::from(format!("{}-shm", v1_local_path.display())).exists();
    let v1_uri = immutable_uri(&v1_local_path)?;
    let mmap_bytes = 268_435_456i64; // 256 MiB
    let (v1_integrity_check, v1_mmap_size_active) = {
        let (c, active_mmap) = open_immutable_mmap(&v1_uri, mmap_bytes, 128)?;
        let ic: String = c.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
        (ic, active_mmap)
    };

    let sealed = SealedDatasetInfo {
        s3_key_v1: s3_key_v1_str,
        v1_rows,
        v1_raw_bytes,
        v1_zst_bytes,
        v1_compression_ratio: v1_raw_bytes as f64 / v1_zst_bytes.max(1) as f64,
        v1_build_and_seal_ms,
        v1_download_and_decompress_ms,
        v1_sha256_match,
        v1_no_wal_or_shm_files: v1_no_wal_or_shm,
        v1_integrity_check,
        v1_mmap_size_active,
    };

    // ---------------------------------------------------------
    // 2. Shared Read Benchmark: immutable=1 + mmap vs. standard WAL + RAM PSS scaling
    // ---------------------------------------------------------
    let wal_std_path = stage_dir.join("v1_wal_std.db");
    std::fs::copy(&v1_local_path, &wal_std_path)?;
    {
        let w = Connection::open(&wal_std_path)?;
        w.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA wal_autocheckpoint=0;
             PRAGMA synchronous=NORMAL;
             CREATE TABLE IF NOT EXISTS _wal_marker (k INTEGER PRIMARY KEY);
             INSERT OR REPLACE INTO _wal_marker VALUES (1);",
        )?;
    }

    let bench_threads = 32usize;
    let bench_secs = 2.0f64;
    let bench_dur = Duration::from_secs_f64(bench_secs);

    let (imm_ops, imm_lat) =
        bench_concurrent_reads_immutable(&v1_uri, mmap_bytes, bench_threads, bench_dur)?;
    let (wal_ops, wal_lat) =
        bench_concurrent_reads_wal_std(&wal_std_path, bench_threads, bench_dur)?;

    let imm_qps = imm_ops as f64 / bench_secs;
    let wal_qps = wal_ops as f64 / bench_secs;
    let read_benchmark = SharedReadBenchmark {
        concurrent_threads: bench_threads,
        duration_secs_per_mode: bench_secs,
        immutable_mmap_total_queries: imm_ops,
        immutable_mmap_qps: imm_qps,
        immutable_mmap_latency: imm_lat.clone(),
        wal_std_total_queries: wal_ops,
        wal_std_qps: wal_qps,
        wal_std_latency: wal_lat.clone(),
        qps_speedup_ratio: imm_qps / wal_qps.max(1.0),
        p99_speedup_ratio: wal_lat.p99_us as f64 / imm_lat.p99_us.max(1) as f64,
    };

    let ram_sharing = measure_ram_sharing(&v1_uri, v1_raw_bytes, &wal_std_path, mmap_bytes)?;

    // ---------------------------------------------------------
    // 3. Zero-Downtime Update (v1 -> v2) with ArcSwap + Metering JSONL
    // ---------------------------------------------------------
    let router = Arc::new(SharedDatasetRouter {
        active: Arc::new(ArcSwap::from_pointee(DatasetVersion {
            version_id: 1,
            uri: v1_uri.clone(),
            mmap_size_bytes: mmap_bytes,
        })),
    });

    let num_tenants = 100usize;
    let tenant_reads: Vec<AtomicU64> = (0..num_tenants).map(|_| AtomicU64::new(0)).collect();
    let tenant_cpu_us: Vec<AtomicU64> = (0..num_tenants).map(|_| AtomicU64::new(0)).collect();
    let tenant_egress: Vec<AtomicU64> = (0..num_tenants).map(|_| AtomicU64::new(0)).collect();
    let tenant_last_gen: Vec<AtomicU32> = (0..num_tenants).map(|_| AtomicU32::new(1)).collect();
    let tenant_reads = Arc::new(tenant_reads);
    let tenant_cpu_us = Arc::new(tenant_cpu_us);
    let tenant_egress = Arc::new(tenant_egress);
    let tenant_last_gen = Arc::new(tenant_last_gen);

    let swap_stop = Arc::new(AtomicBool::new(false));
    let v1_served = Arc::new(AtomicU64::new(0));
    let v2_served = Arc::new(AtomicU64::new(0));
    let v2_new_verified = Arc::new(AtomicU64::new(0));
    let swap_errors = Arc::new(AtomicU64::new(0));
    let lock_errors = Arc::new(AtomicU64::new(0));
    let swap_ready = Arc::new(AtomicU64::new(0));

    let swap_workers = 16usize;
    let mut worker_handles = Vec::with_capacity(swap_workers);
    for tid in 0..swap_workers {
        let rtr = Arc::clone(&router);
        let stop_c = Arc::clone(&swap_stop);
        let v1_c = Arc::clone(&v1_served);
        let v2_c = Arc::clone(&v2_served);
        let v2_new_c = Arc::clone(&v2_new_verified);
        let err_c = Arc::clone(&swap_errors);
        let lock_c = Arc::clone(&lock_errors);
        let ready_c = Arc::clone(&swap_ready);
        let t_reads = Arc::clone(&tenant_reads);
        let t_cpu = Arc::clone(&tenant_cpu_us);
        let t_eg = Arc::clone(&tenant_egress);
        let t_gen = Arc::clone(&tenant_last_gen);

        worker_handles.push(std::thread::spawn(move || -> LatencyRecorder {
            let mut local_ver = rtr.active.load_full();
            let mut conn = match open_immutable_mmap(&local_ver.uri, local_ver.mmap_size_bytes, 128)
            {
                Ok((c, _)) => c,
                Err(_) => {
                    err_c.fetch_add(1, Ordering::Relaxed);
                    return LatencyRecorder::new();
                }
            };
            ready_c.fetch_add(1, Ordering::Release);

            let mut rec = LatencyRecorder::new();
            let mut step = tid * 17;
            while !stop_c.load(Ordering::Relaxed) {
                let cur = rtr.active.load();
                if cur.version_id != local_ver.version_id {
                    let cur_full = rtr.active.load_full();
                    match open_immutable_mmap(&cur_full.uri, cur_full.mmap_size_bytes, 128) {
                        Ok((new_conn, _)) => {
                            conn = new_conn;
                            local_ver = cur_full;
                        }
                        Err(_) => {
                            err_c.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }

                let tenant_idx = (tid + step) % num_tenants;
                let t0 = Instant::now();
                let res = if local_ver.version_id >= 2 && step % 16 == 0 {
                    // Verify newly added v2 records (+10k rows with id > 100_000 and novaedge_v2 token)
                    conn.prepare_cached(
                        "SELECT c.id FROM catalog_fts f
                         JOIN catalog_items c ON c.id = f.rowid
                         WHERE catalog_fts MATCH 'novaedge_v2' AND c.id > 100000
                         LIMIT 5",
                    )
                    .and_then(|mut s| {
                        let mut rows = s.query([])?;
                        let mut cnt = 0usize;
                        while let Some(_) = rows.next()? {
                            cnt += 1;
                        }
                        Ok(cnt)
                    })
                    .map_err(anyhow::Error::from)
                } else {
                    run_fts_query_step(&conn, step)
                };
                let us = t0.elapsed().as_micros().max(1) as u64;

                match res {
                    Ok(rows_returned) => {
                        rec.record_us(us);
                        if local_ver.version_id == 1 {
                            v1_c.fetch_add(1, Ordering::Relaxed);
                        } else {
                            v2_c.fetch_add(1, Ordering::Relaxed);
                            if step % 16 == 0 && rows_returned > 0 {
                                v2_new_c.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        t_reads[tenant_idx].fetch_add(1, Ordering::Relaxed);
                        t_cpu[tenant_idx].fetch_add(us, Ordering::Relaxed);
                        t_eg[tenant_idx]
                            .fetch_add((rows_returned as u64) * 192 + 64, Ordering::Relaxed);
                        t_gen[tenant_idx].store(local_ver.version_id, Ordering::Relaxed);
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        if msg.contains("locked") || msg.contains("busy") {
                            lock_c.fetch_add(1, Ordering::Relaxed);
                        }
                        err_c.fetch_add(1, Ordering::Relaxed);
                    }
                }
                step += 1;
            }
            rec
        }));
    }

    while swap_ready.load(Ordering::Acquire) < swap_workers as u64 {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    // Sustain v1 read load for 500ms while generating/uploading/downloading v2 in background
    let t_v2_bg0 = Instant::now();
    tokio::time::sleep(Duration::from_millis(350)).await;

    let extra_rows = 10_000usize;
    let v2_build_path = stage_dir.join("v2_build.db");
    let v1_clone_for_v2 = v1_local_path.clone();
    let v2_build_path_c = v2_build_path.clone();
    let (v2_rows_count, v2_zst) = tokio::task::spawn_blocking(move || -> Result<(i64, Vec<u8>)> {
        let count = build_and_seal_v2(&v1_clone_for_v2, &v2_build_path_c, extra_rows, v1_rows)?;
        let bytes = std::fs::read(&v2_build_path_c)?;
        let zst = zstd::bulk::compress(&bytes, 3)?;
        Ok((count, zst))
    })
    .await??;

    let v2_raw_bytes = std::fs::metadata(&v2_build_path)?.len();
    let v2_zst_bytes = v2_zst.len() as u64;
    let v2_key = if prefix.is_empty() {
        ObjPath::from("datasets/catalogo/v2.db.zst")
    } else {
        dataset_obj_path(&prefix, "v2.db.zst")
    };
    upload_put_create(store, &v2_key, v2_zst).await?;

    let v2_dl_bytes = store.get(&v2_key).await?.bytes().await?;
    let v2_local_path = local_cache_dir.join("v2.db");
    let v2_tmp_path = local_cache_dir.join("v2.db.tmp");
    let v2_local_c = v2_local_path.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        let dec = zstd::stream::decode_all(v2_dl_bytes.as_ref())?;
        std::fs::write(&v2_tmp_path, &dec)?;
        std::fs::rename(&v2_tmp_path, &v2_local_c)?;
        Ok(())
    })
    .await??;

    let v2_uri = immutable_uri(&v2_local_path)?;
    // Warm v2 handle & check novaedge_v2 rows before swapping traffic atomically
    {
        let (c2, _) = open_immutable_mmap(&v2_uri, mmap_bytes, 128)?;
        let v2_matches: i64 = c2.query_row(
            "SELECT COUNT(*) FROM catalog_fts WHERE catalog_fts MATCH 'novaedge_v2'",
            [],
            |r| r.get(0),
        )?;
        if v2_matches != extra_rows as i64 {
            bail!("expected {extra_rows} novaedge_v2 rows in v2.db, got {v2_matches}");
        }
    }
    let v2_build_upload_download_ms = t_v2_bg0.elapsed().as_secs_f64() * 1000.0;

    // Atomic ArcSwap publish v1 -> v2 under live load
    let v2_ver = Arc::new(DatasetVersion {
        version_id: 2,
        uri: v2_uri.clone(),
        mmap_size_bytes: mmap_bytes,
    });
    let t_swap0 = Instant::now();
    router.active.store(v2_ver);
    let swap_atomic_ns = t_swap0.elapsed().as_nanos().max(1) as u64;

    // Continue serving traffic on v2 cleanly for 1.2s
    tokio::time::sleep(Duration::from_millis(1200)).await;
    swap_stop.store(true, Ordering::Release);

    let mut swap_rec = LatencyRecorder::new();
    for h in worker_handles {
        let r = h.join().map_err(|_| anyhow!("swap worker panicked"))?;
        swap_rec.merge(&r);
    }

    // Write metering_stage11.jsonl using identical Stage 6 MeteringRecord JSON schema
    let mem_peak_mb = SmapsRollup::read().pss_mb();
    let mut mf = File::create(metering_stage11_path)?;
    let mut sum_reads_logged = 0u64;
    for i in 0..num_tenants {
        let reads = tenant_reads[i].load(Ordering::Relaxed);
        sum_reads_logged += reads;
        let rec = MeteringRecord {
            tenant_id: format!("tenant-shared-{i:04}"),
            generation_id: tenant_last_gen[i].load(Ordering::Relaxed),
            cpu_usec: tenant_cpu_us[i].load(Ordering::Relaxed),
            mem_peak_mb,
            db_reads: reads,
            db_writes: 0,
            egress_bytes: tenant_egress[i].load(Ordering::Relaxed),
        };
        serde_json::to_writer(&mut mf, &rec)?;
        writeln!(&mut mf)?;
    }
    mf.flush()?;

    let mut parsed_records = 0usize;
    let m_text = std::fs::read_to_string(metering_stage11_path)?;
    for line in m_text.lines().filter(|l| !l.trim().is_empty()) {
        let _: MeteringRecord = serde_json::from_str(line)?;
        parsed_records += 1;
    }

    let v1_q = v1_served.load(Ordering::Relaxed);
    let v2_q = v2_served.load(Ordering::Relaxed);
    let zero_downtime_swap = ZeroDowntimeSwapStats {
        s3_key_v2: "datasets/catalogo/v2.db.zst".to_string(),
        v2_rows: v2_rows_count,
        v2_raw_bytes,
        v2_zst_bytes,
        v2_build_upload_download_ms,
        swap_atomic_ns,
        swap_workers,
        simulated_tenants: num_tenants,
        total_queries: v1_q + v2_q,
        v1_queries_served: v1_q,
        v2_queries_served: v2_q,
        v2_new_records_verified_queries: v2_new_verified.load(Ordering::Relaxed),
        swap_errors: swap_errors.load(Ordering::Relaxed),
        lock_blocked_errors: lock_errors.load(Ordering::Relaxed),
        swap_window_latency: swap_rec.finish(),
        metering_jsonl_path: metering_stage11_path.display().to_string(),
        metering_records_count: parsed_records,
        metering_total_db_reads: sum_reads_logged,
        metering_schema_valid: parsed_records == num_tenants && sum_reads_logged == v1_q + v2_q,
    };

    // ---------------------------------------------------------
    // 4. Apache Parquet Analytical Layer on MinIO S3 vs. SQLite immutable=1
    // ---------------------------------------------------------
    let parquet_local_path = stage_dir.join("v1.parquet");
    let v1_local_for_pq = v1_local_path.clone();
    let pq_local_c = parquet_local_path.clone();
    let (parquet_file_bytes, parquet_row_groups) =
        tokio::task::spawn_blocking(move || export_v1_to_parquet(&v1_local_for_pq, &pq_local_c))
            .await??;

    let pq_key = if prefix.is_empty() {
        ObjPath::from("datasets/catalogo/v1.parquet")
    } else {
        dataset_obj_path(&prefix, "v1.parquet")
    };
    let pq_bytes = std::fs::read(&parquet_local_path)?;
    upload_put_create(store, &pq_key, pq_bytes).await?;
    let pq_meta = store.head(&pq_key).await?;

    // Copy v1.db to cold path so SQLite analytical cold measurement starts with clean OS cache state on separate file
    let v1_cold_path = stage_dir.join("v1_analytics_cold.db");
    std::fs::copy(&v1_local_path, &v1_cold_path)?;
    let v1_cold_uri = immutable_uri(&v1_cold_path)?;

    // SQLite immutable=1 analytical GROUP BY (cold + 3 warm runs)
    trim_allocator();
    let pss_sq_before = SmapsRollup::read().pss_mb();
    let t_sq_cold = Instant::now();
    let sqlite_agg = sqlite_group_by_query(&v1_cold_uri, mmap_bytes)?;
    let sqlite_group_by_cold_ms = t_sq_cold.elapsed().as_secs_f64() * 1000.0;
    let pss_sq_after = SmapsRollup::read().pss_mb();
    let sqlite_group_by_pss_delta_mb = (pss_sq_after - pss_sq_before).max(0.0);

    let mut sq_warm_runs = [0.0f64; 3];
    for slot in &mut sq_warm_runs {
        let t0 = Instant::now();
        let _ = sqlite_group_by_query(&v1_cold_uri, mmap_bytes)?;
        *slot = t0.elapsed().as_secs_f64() * 1000.0;
    }
    let sqlite_group_by_warm_ms = median_of_three(&mut sq_warm_runs);

    // Parquet on-demand S3 with column projection pushdown [category, region, price_cents, rating, stock]
    trim_allocator();
    let bytes_counter = Arc::new(AtomicU64::new(0));
    let req_counter = Arc::new(AtomicU64::new(0));
    let counting_store = Arc::new(CountingObjectStore {
        inner: Arc::clone(store),
        bytes_fetched: Arc::clone(&bytes_counter),
        range_requests: Arc::clone(&req_counter),
    });

    let pss_pq_before = SmapsRollup::read().pss_mb();
    let t_pq_cold = Instant::now();
    let parquet_agg = parquet_s3_group_by(Arc::clone(&counting_store), &pq_key, pq_meta.clone()).await?;
    let parquet_s3_projected_cold_ms = t_pq_cold.elapsed().as_secs_f64() * 1000.0;
    let pss_pq_after = SmapsRollup::read().pss_mb();
    let parquet_s3_projected_pss_delta_mb = (pss_pq_after - pss_pq_before).max(0.0);

    let bytes_per_query = bytes_counter.load(Ordering::Relaxed);
    let range_reqs_per_query = req_counter.load(Ordering::Relaxed);

    let mut pq_warm_runs = [0.0f64; 3];
    for slot in &mut pq_warm_runs {
        let t0 = Instant::now();
        let _ = parquet_s3_group_by(Arc::clone(&counting_store), &pq_key, pq_meta.clone()).await?;
        *slot = t0.elapsed().as_secs_f64() * 1000.0;
    }
    let parquet_s3_projected_warm_ms = median_of_three(&mut pq_warm_runs);

    let mut pq_local_runs = [0.0f64; 3];
    for slot in &mut pq_local_runs {
        let p_c = parquet_local_path.clone();
        let t0 = Instant::now();
        let _ = tokio::task::spawn_blocking(move || parquet_local_group_by(&p_c)).await??;
        *slot = t0.elapsed().as_secs_f64() * 1000.0;
    }
    let parquet_local_projected_warm_ms = median_of_three(&mut pq_local_runs);

    // Verify 100% exact equality across all 100 (category, region) groups
    let mut results_exact_match = sqlite_agg.len() == parquet_agg.len() && sqlite_agg.len() == 100;
    for (k, (s_cnt, s_sum_p, s_avg_r, s_sum_s)) in &sqlite_agg {
        match parquet_agg.get(k) {
            Some((p_cnt, p_sum_p, p_avg_r, p_sum_s)) => {
                if s_cnt != p_cnt
                    || s_sum_p != p_sum_p
                    || s_sum_s != p_sum_s
                    || (s_avg_r - p_avg_r).abs() > 1e-6
                {
                    results_exact_match = false;
                }
            }
            None => results_exact_match = false,
        }
    }

    let bytes_skipped_pct = if parquet_file_bytes > 0 {
        (1.0 - (bytes_per_query as f64 / parquet_file_bytes as f64)) * 100.0
    } else {
        0.0
    };

    Ok(Stage11Report {
        storage_backend: storage_backend.to_string(),
        sealed,
        read_benchmark,
        ram_sharing,
        zero_downtime_swap,
        parquet_analytics: ParquetAnalyticsComparison {
            s3_key_parquet: "datasets/catalogo/v1.parquet".to_string(),
            parquet_file_bytes,
            parquet_row_groups,
            sqlite_raw_bytes: v1_raw_bytes,
            sqlite_group_by_cold_ms,
            sqlite_group_by_warm_ms,
            sqlite_group_by_pss_delta_mb,
            parquet_s3_projected_cold_ms,
            parquet_s3_projected_warm_ms,
            parquet_s3_projected_pss_delta_mb,
            parquet_local_projected_warm_ms,
            parquet_s3_bytes_fetched_per_query: bytes_per_query,
            parquet_s3_range_requests_per_query: range_reqs_per_query,
            parquet_s3_bytes_skipped_pct: bytes_skipped_pct,
            groups_verified: sqlite_agg.len(),
            results_exact_match,
        },
    })
}

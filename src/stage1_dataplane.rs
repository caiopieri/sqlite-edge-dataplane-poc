use crate::metrics::{trim_allocator, LatencyRecorder, LatencyStats, ProcMemStats};
use anyhow::{anyhow, Context, Result};
use lru::LruCache;
use rusqlite::{params, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MultiDbPoolMetrics {
    pub num_dbs: usize,
    pub lru_capacity: usize,
    pub total_writes: usize,
    pub lru_evictions: u64,
    pub init_elapsed_ms: f64,
    pub workload_elapsed_ms: f64,
    pub throughput_writes_per_sec: f64,
    pub rss_before_mb: f64,
    pub rss_after_1000_dbs_mb: f64,
    pub rss_delta_mb: f64,
    pub hwm_mb: f64,
    pub open_fds_before: usize,
    pub open_fds_after: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NoQueueMetrics {
    pub concurrent_writers: usize,
    pub total_attempts: usize,
    pub commits_ok: usize,
    pub sqlite_busy_errors: usize,
    pub busy_failure_rate_pct: f64,
    pub elapsed_ms: f64,
    pub throughput_commits_per_sec: f64,
    pub latency_ok: LatencyStats,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupCommitMetrics {
    pub concurrent_writers: usize,
    pub window_ms: u64,
    pub total_writes: usize,
    pub commits_ok: usize,
    pub sqlite_busy_errors: usize,
    pub total_batches: usize,
    pub avg_batch_size: f64,
    pub batch_reduction_factor: f64,
    pub elapsed_ms: f64,
    pub throughput_writes_per_sec: f64,
    pub latency: LatencyStats,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalBloatMetrics {
    pub writes_count: usize,
    pub payload_bytes: usize,
    pub read_timeout_ms: u64,
    pub wal_bytes_after_writes: u64,
    pub blocked_ckpt_busy: i64,
    pub blocked_ckpt_log_frames: i64,
    pub blocked_ckpt_done_frames: i64,
    pub wal_bytes_after_blocked_ckpt: u64,
    pub reader_interrupted_and_closed: bool,
    pub final_ckpt_busy: i64,
    pub final_ckpt_log_frames: i64,
    pub final_ckpt_done_frames: i64,
    pub wal_bytes_after_truncate: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stage1Report {
    pub multi_db_pool: MultiDbPoolMetrics,
    pub hot_tenant_no_queue: NoQueueMetrics,
    pub hot_tenant_group_commit: GroupCommitMetrics,
    pub wal_bloat: WalBloatMetrics,
}

pub fn configure_wal_pragmas(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA wal_autocheckpoint=0;
         PRAGMA synchronous=NORMAL;
         PRAGMA temp_store=MEMORY;",
    )
    .context("failed to apply WAL pragmas")?;
    Ok(())
}

pub fn open_tenant_db(path: &Path) -> Result<Connection> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_CREATE
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(path, flags)
        .with_context(|| format!("failed to open sqlite db {:?}", path))?;
    configure_wal_pragmas(&conn)?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS kv (
            k TEXT PRIMARY KEY,
            v BLOB NOT NULL
        );",
    )?;
    Ok(conn)
}

pub struct TenantConnPool {
    lru: LruCache<u32, Connection>,
    base_dir: PathBuf,
    pub evictions: u64,
}

impl TenantConnPool {
    pub fn new(base_dir: PathBuf, capacity: usize) -> Result<Self> {
        std::fs::create_dir_all(&base_dir)?;
        let cap = NonZeroUsize::new(capacity).ok_or_else(|| anyhow!("LRU capacity must be > 0"))?;
        Ok(Self {
            lru: LruCache::new(cap),
            base_dir,
            evictions: 0,
        })
    }

    pub fn db_path(&self, tenant_id: u32) -> PathBuf {
        self.base_dir.join(format!("tenant_{tenant_id:04}.db"))
    }

    pub fn get_or_open(&mut self, tenant_id: u32) -> Result<&mut Connection> {
        if !self.lru.contains(&tenant_id) {
            if self.lru.len() >= self.lru.cap().get() {
                if let Some((_evicted_id, evicted_conn)) = self.lru.pop_lru() {
                    drop(evicted_conn);
                    self.evictions += 1;
                }
            }
            let path = self.db_path(tenant_id);
            let conn = open_tenant_db(&path)?;
            self.lru.push(tenant_id, conn);
        }
        Ok(self.lru.get_mut(&tenant_id).expect("just inserted"))
    }

    pub fn open_len(&self) -> usize {
        self.lru.len()
    }
}

pub fn run_multi_db_pool_bench(
    base_dir: &Path,
    num_dbs: usize,
    lru_cap: usize,
    workload_writes: usize,
) -> Result<MultiDbPoolMetrics> {
    trim_allocator();
    let mem_before = ProcMemStats::read();

    let mut pool = TenantConnPool::new(base_dir.join("tenants_1000"), lru_cap)?;
    let init_t0 = Instant::now();
    let seed_val = vec![0x42u8; 128];
    for id in 0..num_dbs as u32 {
        let conn = pool.get_or_open(id)?;
        conn.execute(
            "INSERT OR REPLACE INTO kv (k, v) VALUES (?1, ?2)",
            params![format!("init-{id}"), &seed_val],
        )?;
    }
    let init_elapsed_ms = init_t0.elapsed().as_secs_f64() * 1000.0;

    let work_t0 = Instant::now();
    let payload = vec![0x77u8; 256];
    for step in 0..workload_writes {
        // Pseudo-Zipf / spread across all DBs to exercise LRU eviction and reopen
        let tenant_id = ((step * 73) % num_dbs) as u32;
        let conn = pool.get_or_open(tenant_id)?;
        conn.execute(
            "INSERT OR REPLACE INTO kv (k, v) VALUES (?1, ?2)",
            params![format!("k-{step}"), &payload],
        )?;
    }
    let workload_elapsed_ms = work_t0.elapsed().as_secs_f64() * 1000.0;

    trim_allocator();
    let mem_after = ProcMemStats::read();
    let throughput = workload_writes as f64 / (workload_elapsed_ms / 1000.0).max(1e-9);

    Ok(MultiDbPoolMetrics {
        num_dbs,
        lru_capacity: lru_cap,
        total_writes: workload_writes,
        lru_evictions: pool.evictions,
        init_elapsed_ms,
        workload_elapsed_ms,
        throughput_writes_per_sec: throughput,
        rss_before_mb: mem_before.rss_mb(),
        rss_after_1000_dbs_mb: mem_after.rss_mb(),
        rss_delta_mb: (mem_after.rss_mb() - mem_before.rss_mb()).max(0.0),
        hwm_mb: mem_after.hwm_mb(),
        open_fds_before: mem_before.open_fds,
        open_fds_after: mem_after.open_fds,
    })
}

pub fn run_hot_tenant_no_queue(
    db_path: &Path,
    writers: usize,
    writes_per_writer: usize,
) -> Result<NoQueueMetrics> {
    if let Some(p) = db_path.parent() {
        std::fs::create_dir_all(p)?;
    }
    {
        let init_conn = open_tenant_db(db_path)?;
        drop(init_conn);
    }

    let barrier = Arc::new(Barrier::new(writers));
    let mut handles = Vec::with_capacity(writers);
    let payload = Arc::new(vec![0x33u8; 256]);
    let t0 = Instant::now();

    for wid in 0..writers {
        let p = db_path.to_path_buf();
        let b = Arc::clone(&barrier);
        let data = Arc::clone(&payload);
        handles.push(std::thread::spawn(move || -> Result<(usize, usize, LatencyRecorder)> {
            let conn = Connection::open_with_flags(
                &p,
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            conn.execute_batch(
                "PRAGMA journal_mode=WAL;
                 PRAGMA wal_autocheckpoint=0;
                 PRAGMA synchronous=NORMAL;
                 PRAGMA busy_timeout=0;",
            )?;
            let mut ok = 0usize;
            let mut busy = 0usize;
            let mut rec = LatencyRecorder::new();

            b.wait();
            for seq in 0..writes_per_writer {
                let op_t0 = Instant::now();
                let key = format!("nq-{wid}-{seq}");
                let res = (|| -> rusqlite::Result<()> {
                    conn.execute_batch("BEGIN IMMEDIATE;")?;
                    conn.execute(
                        "INSERT OR REPLACE INTO kv (k, v) VALUES (?1, ?2)",
                        params![key, data.as_slice()],
                    )?;
                    conn.execute_batch("COMMIT;")?;
                    Ok(())
                })();
                match res {
                    Ok(()) => {
                        ok += 1;
                        rec.record_us(op_t0.elapsed().as_micros() as u64);
                    }
                    Err(e) => {
                        let _ = conn.execute_batch("ROLLBACK;");
                        if let rusqlite::Error::SqliteFailure(err, _) = &e {
                            if err.code == rusqlite::ErrorCode::DatabaseBusy
                                || err.code == rusqlite::ErrorCode::DatabaseLocked
                            {
                                busy += 1;
                                continue;
                            }
                        }
                        if e.to_string().contains("locked") || e.to_string().contains("busy") {
                            busy += 1;
                        } else {
                            return Err(anyhow!("unexpected sqlite error: {e}"));
                        }
                    }
                }
            }
            Ok((ok, busy, rec))
        }));
    }

    let mut total_ok = 0usize;
    let mut total_busy = 0usize;
    let mut total_rec = LatencyRecorder::new();
    for h in handles {
        let (ok, busy, rec) = h.join().map_err(|_| anyhow!("writer thread panicked"))??;
        total_ok += ok;
        total_busy += busy;
        total_rec.merge(&rec);
    }
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let total_attempts = writers * writes_per_writer;

    Ok(NoQueueMetrics {
        concurrent_writers: writers,
        total_attempts,
        commits_ok: total_ok,
        sqlite_busy_errors: total_busy,
        busy_failure_rate_pct: (total_busy as f64 / total_attempts as f64) * 100.0,
        elapsed_ms,
        throughput_commits_per_sec: total_ok as f64 / (elapsed_ms / 1000.0).max(1e-9),
        latency_ok: total_rec.finish(),
    })
}

pub struct WriteCmd {
    pub key: String,
    pub val: Vec<u8>,
    pub resp: oneshot::Sender<Result<()>>,
}

pub struct TenantActorHandle {
    pub tx: mpsc::Sender<WriteCmd>,
}

impl TenantActorHandle {
    pub fn spawn(conn: Connection, window_ms: u64, max_batch: usize) -> (Self, tokio::task::JoinHandle<usize>) {
        let (tx, mut rx) = mpsc::channel::<WriteCmd>(4096);
        let join = tokio::spawn(async move {
            let mut conn_opt = Some(conn);
            let mut total_batches = 0usize;
            while let Some(first) = rx.recv().await {
                let mut batch = Vec::with_capacity(64);
                batch.push(first);
                let deadline = tokio::time::Instant::now() + Duration::from_millis(window_ms);

                while batch.len() < max_batch {
                    tokio::select! {
                        biased;
                        maybe_cmd = rx.recv() => {
                            match maybe_cmd {
                                Some(cmd) => batch.push(cmd),
                                None => break,
                            }
                        }
                        _ = tokio::time::sleep_until(deadline) => {
                            break;
                        }
                    }
                }

                let mut kv_pairs = Vec::with_capacity(batch.len());
                let mut responders = Vec::with_capacity(batch.len());
                for item in batch {
                    kv_pairs.push((item.key, item.val));
                    responders.push(item.resp);
                }

                let mut c = conn_opt.take().expect("connection present");
                let (c_back, res) = tokio::task::spawn_blocking(move || {
                    let r = commit_kv_batch(&mut c, &kv_pairs);
                    (c, r)
                })
                .await
                .expect("spawn_blocking commit");
                conn_opt = Some(c_back);
                total_batches += 1;

                match res {
                    Ok(()) => {
                        for r in responders {
                            let _ = r.send(Ok(()));
                        }
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        for r in responders {
                            let _ = r.send(Err(anyhow!("{msg}")));
                        }
                    }
                }
            }
            total_batches
        });
        (Self { tx }, join)
    }

    pub async fn write(&self, key: String, val: Vec<u8>) -> Result<()> {
        let (resp_tx, resp_rx) = oneshot::channel();
        self.tx
            .send(WriteCmd {
                key,
                val,
                resp: resp_tx,
            })
            .await
            .map_err(|_| anyhow!("tenant actor closed"))?;
        resp_rx.await.map_err(|_| anyhow!("tenant actor dropped resp"))?
    }
}

pub fn commit_kv_batch(conn: &mut Connection, pairs: &[(String, Vec<u8>)]) -> Result<()> {
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    {
        let mut stmt = tx.prepare_cached("INSERT OR REPLACE INTO kv (k, v) VALUES (?1, ?2)")?;
        for (k, v) in pairs {
            stmt.execute(params![k, v.as_slice()])?;
        }
    }
    tx.commit()?;
    Ok(())
}

pub async fn run_hot_tenant_group_commit(
    db_path: &Path,
    writers: usize,
    writes_per_writer: usize,
    window_ms: u64,
) -> Result<GroupCommitMetrics> {
    if let Some(p) = db_path.parent() {
        std::fs::create_dir_all(p)?;
    }
    let conn = open_tenant_db(db_path)?;
    let (actor, actor_join) = TenantActorHandle::spawn(conn, window_ms, 512);

    let barrier = Arc::new(tokio::sync::Barrier::new(writers));
    let payload = Arc::new(vec![0x55u8; 256]);
    let tx = actor.tx.clone();
    let t0 = Instant::now();

    let mut handles = Vec::with_capacity(writers);
    for wid in 0..writers {
        let b = Arc::clone(&barrier);
        let p = Arc::clone(&payload);
        let sender = tx.clone();
        handles.push(tokio::spawn(async move {
            let mut rec = LatencyRecorder::new();
            let mut ok = 0usize;
            let mut busy = 0usize;
            b.wait().await;
            for seq in 0..writes_per_writer {
                let op_t0 = Instant::now();
                let (rtx, rrx) = oneshot::channel();
                sender
                    .send(WriteCmd {
                        key: format!("gc-{wid}-{seq}"),
                        val: (*p).clone(),
                        resp: rtx,
                    })
                    .await
                    .map_err(|_| anyhow!("actor send failed"))?;
                match rrx.await? {
                    Ok(()) => {
                        ok += 1;
                        rec.record_us(op_t0.elapsed().as_micros() as u64);
                    }
                    Err(e) => {
                        if e.to_string().contains("busy") || e.to_string().contains("locked") {
                            busy += 1;
                        } else {
                            return Err(e);
                        }
                    }
                }
            }
            Ok::<_, anyhow::Error>((ok, busy, rec))
        }));
    }
    drop(tx);
    drop(actor);

    let mut total_ok = 0usize;
    let mut total_busy = 0usize;
    let mut total_rec = LatencyRecorder::new();
    for h in handles {
        let (ok, busy, rec) = h.await??;
        total_ok += ok;
        total_busy += busy;
        total_rec.merge(&rec);
    }
    let total_batches = actor_join.await?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let total_writes = writers * writes_per_writer;

    Ok(GroupCommitMetrics {
        concurrent_writers: writers,
        window_ms,
        total_writes,
        commits_ok: total_ok,
        sqlite_busy_errors: total_busy,
        total_batches,
        avg_batch_size: total_writes as f64 / total_batches.max(1) as f64,
        batch_reduction_factor: total_writes as f64 / total_batches.max(1) as f64,
        elapsed_ms,
        throughput_writes_per_sec: total_writes as f64 / (elapsed_ms / 1000.0).max(1e-9),
        latency: total_rec.finish(),
    })
}

pub fn run_wal_bloat_test(db_path: &Path, read_timeout_ms: u64) -> Result<WalBloatMetrics> {
    if let Some(p) = db_path.parent() {
        std::fs::create_dir_all(p)?;
    }
    let wal_path = PathBuf::from(format!("{}-wal", db_path.display()));
    let writer = open_tenant_db(db_path)?;
    writer.execute(
        "INSERT OR REPLACE INTO kv (k, v) VALUES ('seed', X'0102')",
        [],
    )?;
    let _ = checkpoint_truncate(&writer)?;

    // Open reader and explicitly execute a SELECT inside BEGIN DEFERRED to hold WAL read mark
    let reader = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    reader.execute_batch("BEGIN DEFERRED;")?;
    let _cnt: i64 = reader.query_row("SELECT COUNT(*) FROM kv", [], |r| r.get(0))?;

    let writes_count = 500usize;
    let payload_bytes = 4096usize;
    let payload = vec![0xABu8; payload_bytes];
    for i in 0..writes_count {
        writer.execute(
            "INSERT OR REPLACE INTO kv (k, v) VALUES (?1, ?2)",
            params![format!("bloat-{i:04}"), &payload],
        )?;
    }

    let wal_bytes_after_writes = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
    let (blocked_busy, blocked_log, blocked_done) = checkpoint_truncate(&writer)?;
    let wal_bytes_after_blocked_ckpt = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);

    // Enforce rigid read timeout using SQLite interrupt handle on a slow query + rollback & close
    let int_handle = reader.get_interrupt_handle();
    let watchdog = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(read_timeout_ms));
        int_handle.interrupt();
    });
    let slow_res: rusqlite::Result<i64> = reader.query_row(
        "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 50000000) SELECT SUM(x) FROM cnt",
        [],
        |r| r.get(0),
    );
    let _ = watchdog.join();
    let reader_interrupted_and_closed = slow_res.is_err();
    let _ = reader.execute_batch("ROLLBACK;");
    drop(reader);

    let (final_busy, final_log, final_done) = checkpoint_truncate(&writer)?;
    let wal_bytes_after_truncate = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
    drop(writer);

    Ok(WalBloatMetrics {
        writes_count,
        payload_bytes,
        read_timeout_ms,
        wal_bytes_after_writes,
        blocked_ckpt_busy: blocked_busy,
        blocked_ckpt_log_frames: blocked_log,
        blocked_ckpt_done_frames: blocked_done,
        wal_bytes_after_blocked_ckpt,
        reader_interrupted_and_closed,
        final_ckpt_busy: final_busy,
        final_ckpt_log_frames: final_log,
        final_ckpt_done_frames: final_done,
        wal_bytes_after_truncate,
    })
}

pub fn checkpoint_truncate(conn: &Connection) -> Result<(i64, i64, i64)> {
    let row = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
    })?;
    Ok(row)
}

pub async fn run_stage1(work_dir: &Path) -> Result<Stage1Report> {
    let stage_dir = work_dir.join("stage1");
    if stage_dir.exists() {
        std::fs::remove_dir_all(&stage_dir)?;
    }
    std::fs::create_dir_all(&stage_dir)?;

    let multi_db_pool = run_multi_db_pool_bench(&stage_dir, 1000, 64, 2000)?;
    let hot_tenant_no_queue =
        run_hot_tenant_no_queue(&stage_dir.join("hot_noqueue.db"), 16, 250)?;
    let hot_tenant_group_commit =
        run_hot_tenant_group_commit(&stage_dir.join("hot_group_commit.db"), 16, 250, 2).await?;
    let wal_bloat = run_wal_bloat_test(&stage_dir.join("bloat.db"), 50)?;

    Ok(Stage1Report {
        multi_db_pool,
        hot_tenant_no_queue,
        hot_tenant_group_commit,
        wal_bloat,
    })
}

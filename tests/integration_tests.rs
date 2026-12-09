use sqlite_edge_dataplane_poc::stage1_dataplane::run_stage1;
use sqlite_edge_dataplane_poc::stage2_wal_rep::run_stage2;
use sqlite_edge_dataplane_poc::stage3_cp_edge::run_stage3;
use sqlite_edge_dataplane_poc::stage4_failover::{run_stage4_failover, Stage4Binaries};
use sqlite_edge_dataplane_poc::stage5_mpk_tpc::run_stage5;
use sqlite_edge_dataplane_poc::stage6_finops::run_stage6;
use sqlite_edge_dataplane_poc::storage::{build_object_store, StorageConfig};
use std::path::PathBuf;
use tempfile::TempDir;

fn test_storage_config(temp_dir: &TempDir) -> StorageConfig {
    StorageConfig::from_env_or_local(temp_dir.path().join("obj_store"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_stage1_sqlite_dataplane_and_wal_bloat() {
    let tmp = TempDir::new().unwrap();
    let rep = run_stage1(tmp.path()).await.unwrap();

    // 1,000 real DBs with 64-conn LRU pool keeps open FDs bounded well below 1024
    assert_eq!(rep.multi_db_pool.num_dbs, 1000);
    assert!(rep.multi_db_pool.open_fds_after < 256);
    assert!(rep.multi_db_pool.lru_evictions > 0);

    // No-queue baseline experiences real SQLITE_BUSY contention; Group Commit eliminates it
    assert!(rep.hot_tenant_no_queue.sqlite_busy_errors > 0);
    assert_eq!(rep.hot_tenant_group_commit.sqlite_busy_errors, 0);
    assert_eq!(rep.hot_tenant_group_commit.commits_ok, 4000);
    assert!(rep.hot_tenant_group_commit.batch_reduction_factor > 2.0);

    // WAL Bloat test: 500 x 4KB writes grow -wal > 2MB, blocked while reader open, truncated to 0 after interrupt+close
    assert!(rep.wal_bloat.reader_interrupted_and_closed);
    assert!(rep.wal_bloat.wal_bytes_after_writes > 2_000_000);
    assert!(rep.wal_bloat.wal_bytes_after_blocked_ckpt > 2_000_000);
    assert_eq!(rep.wal_bloat.wal_bytes_after_truncate, 0);
    assert_eq!(rep.wal_bloat.final_ckpt_busy, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_stage2_wal_replicator_encryption_and_bit_exact_restore() {
    let tmp = TempDir::new().unwrap();
    let cfg = test_storage_config(&tmp);
    let (store, label) = build_object_store(&cfg).await.unwrap();
    let rep = run_stage2(tmp.path(), &store, &label).await.unwrap();

    assert!(rep.committed_frames_replicated > 0);
    assert!(rep.ignored_uncommitted_frames > 0);
    assert!(rep.duplicate_put_create_rejected);
    assert!(rep.aad_tamper_rejected);
    assert!(rep.sha256_match, "restored DB SHA-256 must equal source DB SHA-256");
    assert_eq!(rep.integrity_check, "ok");
    assert_eq!(rep.restored_committed_rows, 60);
    assert_eq!(rep.restored_uncommitted_rows, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_stage3_control_plane_leases_and_lock_free_edge_router() {
    let rep = run_stage3().await.unwrap();

    assert_eq!(rep.lease_scales.len(), 3);
    assert_eq!(rep.lease_scales[2].num_tenants, 1_000_000);
    assert!(rep.fencing_stale_gen_rejected);
    assert_eq!(rep.edge_router.num_domains, 100_000);
    assert_eq!(rep.edge_router.hot_path_cp_calls, 0);
    assert_eq!(rep.edge_router.not_owner_retry_status, 200);
    assert_eq!(rep.edge_router.node_drop_retry_status, 200);
    assert!(rep.edge_router.transparent_retries_succeeded);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_stage4_real_kill9_failover_rpo_zero_and_split_brain_block() {
    let tmp = TempDir::new().unwrap();
    let cfg = test_storage_config(&tmp);
    let bins = Stage4Binaries {
        cp_server: PathBuf::from(env!("CARGO_BIN_EXE_cp_server")),
        data_node: PathBuf::from(env!("CARGO_BIN_EXE_data_node")),
        edge_router: PathBuf::from(env!("CARGO_BIN_EXE_edge_router")),
    };

    let rep = run_stage4_failover(tmp.path(), &cfg, &bins).await.unwrap();

    assert_eq!(rep.client_err_5xx, 0, "client must observe 0 HTTP 5xx errors during failover");
    assert!(rep.client_ok_200 > 100);
    assert!(rep.rpo_zero_verified, "100% of confirmed keys must survive kill -9 on Node B");
    assert!(rep.node_b_all_integrity_ok);
    assert!(rep.zombie_put_create_wal_rejected);
    assert!(rep.zombie_put_create_fence_rejected);
    assert!(rep.zombie_cp_fence_rejected);
    assert!(rep.split_brain_fully_blocked);
}

#[test]
fn test_stage5_hardware_mpk_or_mlock_zeroize_and_thread_per_core() {
    let rep = run_stage5().unwrap();

    assert!(rep.mlock_zeroize.chacha_roundtrip_ok);
    assert!(rep.mlock_zeroize.vm_lck_delta_kb >= 4);
    assert!(rep.mlock_zeroize.zeroize_verified_all_zero);
    assert!(rep.thread_per_core.tpc_vs_mutex_speedup > 1.5);

    if rep.pku_probe.pku_available {
        let mpk = rep.mpk_hardware.expect("mpk_hardware report present when PKU available");
        assert!(mpk.encrypt_decrypt_roundtrip_ok);
        assert!(mpk.segv_pkuerr_verified_in_child);
        assert_eq!(mpk.child_exit_code, 42);
    }
}

#[test]
fn test_stage6_finops_3pool_scheduler_and_metering_jsonl() {
    let tmp = TempDir::new().unwrap();
    let metering_path = tmp.path().join("metering.jsonl");
    let rep = run_stage6(tmp.path(), &metering_path).unwrap();

    assert_eq!(rep.total_err_5xx, 0);
    assert!(rep.pool1_monthly_reqs > 0);
    assert!(rep.pool2_hourly_reqs > 0);
    assert!(rep.pool3_serverless_reqs > 0);
    assert!(rep.pool2_graceful_drains_completed > 0);
    assert!(rep.metering_schema_valid);
    assert_eq!(rep.metering_records_count, 10);
    assert!(rep.hybrid_total_cost_usd < rep.static_overprovisioned_cost_usd);
    assert!(rep.hybrid_total_cost_usd < rep.pure_serverless_cost_usd);
}

#[test]
fn test_stage7_hot_standby_sync_replica_and_sub50ms_failover() {
    use sqlite_edge_dataplane_poc::stage7_hot_standby::{run_stage7_hot_standby, Stage7Binaries};
    use sqlite_edge_dataplane_poc::storage::StorageConfig;
    use std::path::PathBuf;

    let tmp = TempDir::new().unwrap();
    let cfg = StorageConfig::from_env_or_local(tmp.path().join("obj_store"));
    let bins = Stage7Binaries {
        hot_standby_node: PathBuf::from(env!("CARGO_BIN_EXE_hot_standby_node")),
        hot_edge_router: PathBuf::from(env!("CARGO_BIN_EXE_hot_edge_router")),
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    let rep = rt.block_on(run_stage7_hot_standby(tmp.path(), &cfg, &bins)).unwrap();

    assert!(rep.failover_total_writes > 0);
    assert_eq!(rep.failover_err_5xx, 0);
    assert!(rep.rto_under_50ms, "expected RTO < 50ms, got {:.2}ms", rep.rto_first_write_on_node_b_ms);
    assert!(rep.rpo_zero_verified);
    assert!(rep.node_b_all_integrity_ok);
    assert!(rep.hot_replica_latency.p50_us < rep.s3_sync_wan_latency.p50_us);
    assert_eq!(rep.s3_async_errors, 0);
    assert!(rep.s3_async_segments_uploaded > 0);
}

#[tokio::test]
async fn test_stage8_compaction_pitr_time_travel_and_branching() {
    use sqlite_edge_dataplane_poc::stage8_pitr_branch::run_stage8;
    use sqlite_edge_dataplane_poc::storage::{build_object_store, StorageConfig};

    let tmp = TempDir::new().unwrap();
    let cfg = StorageConfig::from_env_or_local(tmp.path().join("obj_store"));
    let (store, backend) = build_object_store(&cfg).await.unwrap();
    let rep = run_stage8(tmp.path(), &store, &backend).await.unwrap();

    assert_eq!(rep.wal_segments_generated, 200);
    assert!(rep.compaction_sha256_match);
    assert!(rep.restore_after_compaction_ms < rep.restore_before_compaction_ms);
    assert_eq!(rep.pitr_restored_rows, rep.pitr_expected_rows);
    assert_eq!(rep.pitr_integrity_check, "ok");
    assert_eq!(rep.seq200_post_delete_rows, 50);
    assert_eq!(rep.prod_untouched_rows_verified, 50);
    assert!(rep.prod_sha256_unchanged);
    assert!(rep.branch_staging_rows_after_mutations > rep.pitr_restored_rows);
}

#[test]
fn test_stage9_embedded_rag_simd_and_durable_queue_kill9() {
    use sqlite_edge_dataplane_poc::stage9_rag_queue::run_stage9;
    use sqlite_edge_dataplane_poc::storage::StorageConfig;
    use std::path::PathBuf;

    let tmp = TempDir::new().unwrap();
    let cfg = StorageConfig::from_env_or_local(tmp.path().join("obj_store"));
    let queue_bin = PathBuf::from(env!("CARGO_BIN_EXE_queue_node"));
    let rt = tokio::runtime::Runtime::new().unwrap();
    let rep = rt.block_on(run_stage9(tmp.path(), &cfg, &queue_bin)).unwrap();

    assert_eq!(rep.rag.num_vectors, 10_000);
    assert_eq!(rep.rag.dimensions, 384);
    assert!(rep.rag.recall_at_5 >= 0.99);

    let q = &rep.durable_queue_failover;
    assert_eq!(q.total_jobs_enqueued, 5_000);
    assert_eq!(q.lost_jobs, 0);
    assert_eq!(q.duplicate_completions, 0);
    assert_eq!(q.final_completed, q.expected_completed);
    assert_eq!(q.final_dead_letter, q.expected_dead_letter);
    assert_eq!(q.final_pending, 0);
    assert_eq!(q.final_leased, 0);
    assert!(q.backoff_retries_executed > 0);
    assert_eq!(q.node_b_integrity_check, "ok");
}

#[test]
fn test_stage10_pingora_edge_proxy_rate_limiter_and_live_swap() {
    use sqlite_edge_dataplane_poc::stage10_pingora::run_stage10;
    use std::path::PathBuf;

    let tmp = TempDir::new().unwrap();
    let pingora_bin = PathBuf::from(env!("CARGO_BIN_EXE_pingora_edge"));
    let rt = tokio::runtime::Runtime::new().unwrap();
    let rep = rt.block_on(run_stage10(tmp.path(), &pingora_bin)).unwrap();

    assert_eq!(rep.num_domains, 100_000);
    assert!(rep.flood_normal_requests > 0);
    assert_eq!(rep.flood_normal_5xx, 0);
    assert_eq!(rep.flood_normal_429, 0);
    assert!(rep.flood_abusive_429 > 0);
    assert_eq!(rep.flood_abusive_5xx, 0);
    assert!(rep.live_swap_zero_5xx_verified);
}

#[tokio::test]
async fn test_stage11_shared_immutable_dataset_arcswap_and_parquet() {
    use sqlite_edge_dataplane_poc::stage11_shared_immutable::run_stage11;
    use sqlite_edge_dataplane_poc::storage::{build_object_store, StorageConfig};

    let tmp = TempDir::new().unwrap();
    let cfg = StorageConfig::from_env_or_local(tmp.path().join("obj_store"));
    let (store, backend) = build_object_store(&cfg).await.unwrap();
    let metering_path = tmp.path().join("metering_stage11.jsonl");
    let rep = run_stage11(tmp.path(), &store, &backend, &metering_path)
        .await
        .unwrap();

    assert_eq!(rep.sealed.v1_rows, 100_000);
    assert!(rep.sealed.v1_sha256_match);
    assert!(rep.sealed.v1_no_wal_or_shm_files);
    assert_eq!(rep.sealed.v1_integrity_check, "ok");
    assert!(rep.sealed.v1_mmap_size_active > 0);

    assert!(rep.read_benchmark.immutable_mmap_total_queries > 0);
    assert!(rep.read_benchmark.wal_std_total_queries > 0);

    assert!(
        rep.ram_sharing.immutable_extra_pss_per_client_mb
            < rep.ram_sharing.wal_std_extra_pss_per_client_mb,
        "expected immutable extra PSS ({:.4} MB) < wal std ({:.4} MB)",
        rep.ram_sharing.immutable_extra_pss_per_client_mb,
        rep.ram_sharing.wal_std_extra_pss_per_client_mb
    );
    assert!(
        rep.ram_sharing.immutable_extra_pss_file_mb < 2.0,
        "expected shared file page cache delta < 2.0 MB, got {:.4} MB",
        rep.ram_sharing.immutable_extra_pss_file_mb
    );

    let swap = &rep.zero_downtime_swap;
    assert_eq!(swap.v2_rows, 110_000);
    assert_eq!(swap.swap_errors, 0);
    assert_eq!(swap.lock_blocked_errors, 0);
    assert!(swap.v1_queries_served > 0);
    assert!(swap.v2_queries_served > 0);
    assert!(swap.v2_new_records_verified_queries > 0);
    assert!(swap.metering_schema_valid);
    assert_eq!(swap.metering_total_db_reads, swap.total_queries);

    let pq = &rep.parquet_analytics;
    assert_eq!(pq.groups_verified, 100);
    assert!(pq.results_exact_match);
    assert!(
        pq.parquet_s3_bytes_fetched_per_query < pq.parquet_file_bytes,
        "expected projection pushdown bytes ({}) < full parquet bytes ({})",
        pq.parquet_s3_bytes_fetched_per_query,
        pq.parquet_file_bytes
    );
}

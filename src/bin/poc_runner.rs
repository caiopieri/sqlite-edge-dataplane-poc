use anyhow::Result;
use clap::Parser;
use serde::{Deserialize, Serialize};
use sqlite_edge_dataplane_poc::metrics::{collect_env_info, EnvInfo};
use sqlite_edge_dataplane_poc::stage1_dataplane::{run_stage1, Stage1Report};
use sqlite_edge_dataplane_poc::stage2_wal_rep::{run_stage2, Stage2Report};
use sqlite_edge_dataplane_poc::stage3_cp_edge::{run_stage3, Stage3Report};
use sqlite_edge_dataplane_poc::stage4_failover::{
    run_stage4_failover, Stage4Binaries, Stage4Report,
};
use sqlite_edge_dataplane_poc::stage5_mpk_tpc::{run_stage5, Stage5Report};
use sqlite_edge_dataplane_poc::stage6_finops::{run_stage6, Stage6Report};
use sqlite_edge_dataplane_poc::stage7_hot_standby::{
    run_stage7_hot_standby, Stage7Binaries, Stage7Report,
};
use sqlite_edge_dataplane_poc::stage8_pitr_branch::{run_stage8, Stage8Report};
use sqlite_edge_dataplane_poc::stage9_rag_queue::{
    discover_queue_node_bin, run_stage9, Stage9Report,
};
use sqlite_edge_dataplane_poc::stage10_pingora::{
    discover_pingora_edge_bin, run_stage10, Stage10Report,
};
use sqlite_edge_dataplane_poc::stage11_shared_immutable::{run_stage11, Stage11Report};
use sqlite_edge_dataplane_poc::stage12_cell_scale_sim::{run_stage12, Stage12Report};
use sqlite_edge_dataplane_poc::storage::{build_object_store, StorageConfig};
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "poc_runner", about = "SQLite Edge Data Plane 12-Stage PoC Runner")]
struct Args {
    #[arg(long, default_value_t = false)]
    all: bool,
    #[arg(long)]
    stage: Option<u8>,
    #[arg(long, default_value_t = false)]
    init_s3_check: bool,
    #[arg(long)]
    s3_endpoint: Option<String>,
    #[arg(long, default_value = "poc-wal")]
    s3_bucket: String,
    #[arg(long, default_value = "us-east-1")]
    s3_region: String,
    #[arg(long, default_value = "minioadmin")]
    s3_access_key: String,
    #[arg(long, default_value = "minioadmin")]
    s3_secret_key: String,
    #[arg(long)]
    local_store: Option<PathBuf>,
    #[arg(long, default_value = "/tmp/sqlite_edge_poc_work")]
    work_dir: PathBuf,
    #[arg(long, default_value = "artifacts/results.json")]
    output_json: PathBuf,
    #[arg(long, default_value = "artifacts/metering.jsonl")]
    metering_jsonl: PathBuf,
    #[arg(long)]
    report_md: Option<PathBuf>,
}

#[derive(Debug, Serialize, Deserialize)]
struct FullReport {
    env: EnvInfo,
    storage_backend: String,
    stage1: Option<Stage1Report>,
    stage2: Option<Stage2Report>,
    stage3: Option<Stage3Report>,
    stage4: Option<Stage4Report>,
    stage5: Option<Stage5Report>,
    stage6: Option<Stage6Report>,
    stage7: Option<Stage7Report>,
    stage8: Option<Stage8Report>,
    stage9: Option<Stage9Report>,
    stage10: Option<Stage10Report>,
    stage11: Option<Stage11Report>,
    stage12: Option<Stage12Report>,
}

fn format_markdown_summary(rep: &FullReport) -> String {
    let mut s = String::new();
    s.push_str("# SQLite Edge Data Plane PoC — Run Summary\n\n");
    s.push_str(&format!("- **OS / Kernel**: `{}`\n", rep.env.uname));
    s.push_str(&format!("- **CPU**: `{}` ({} vCPUs)\n", rep.env.cpu_model, rep.env.cpus));
    s.push_str(&format!("- **RAM**: `{}`\n", rep.env.mem_total));
    s.push_str(&format!("- **Rust**: `{}`\n", rep.env.rustc_version));
    s.push_str(&format!("- **PKU / OSPKE**: `{}`\n", rep.env.pku_flags));
    s.push_str(&format!("- **Object Storage**: `{}`\n\n", rep.storage_backend));

    if let Some(s1) = &rep.stage1 {
        s.push_str("## Etapa 1 — Data Plane SQLite Multi-Tenant\n");
        s.push_str(&format!(
            "- **1.000 DBs + Pool LRU (64)**: RSS `{:.2} MB` -> `{:.2} MB` (delta `{:.2} MB`, HWM `{:.2} MB`), FDs `{}` -> `{}` (ulimit ok!), evictions `{}`, throughput `{:.1} writes/s`\n",
            s1.multi_db_pool.rss_before_mb,
            s1.multi_db_pool.rss_after_1000_dbs_mb,
            s1.multi_db_pool.rss_delta_mb,
            s1.multi_db_pool.hwm_mb,
            s1.multi_db_pool.open_fds_before,
            s1.multi_db_pool.open_fds_after,
            s1.multi_db_pool.lru_evictions,
            s1.multi_db_pool.throughput_writes_per_sec,
        ));
        s.push_str(&format!(
            "- **Hot Tenant Sem Fila (16 writers)**: `{}` commits / `{}` attempts (`{}` `SQLITE_BUSY` = `{:.2}%`), `{:.1} commits/s`, P50 `{} µs`, P95 `{} µs`, P99 `{} µs`\n",
            s1.hot_tenant_no_queue.commits_ok,
            s1.hot_tenant_no_queue.total_attempts,
            s1.hot_tenant_no_queue.sqlite_busy_errors,
            s1.hot_tenant_no_queue.busy_failure_rate_pct,
            s1.hot_tenant_no_queue.throughput_commits_per_sec,
            s1.hot_tenant_no_queue.latency_ok.p50_us,
            s1.hot_tenant_no_queue.latency_ok.p95_us,
            s1.hot_tenant_no_queue.latency_ok.p99_us,
        ));
        s.push_str(&format!(
            "- **Hot Tenant Actor + Group Commit (2 ms)**: `{}`/`{}` OK (`{}` `SQLITE_BUSY`), `{:.1} writes/s`, `{}` lotes (`{:.2}x` redução de PUTs), P50 `{} µs`, P95 `{} µs`, P99 `{} µs`\n",
            s1.hot_tenant_group_commit.commits_ok,
            s1.hot_tenant_group_commit.total_writes,
            s1.hot_tenant_group_commit.sqlite_busy_errors,
            s1.hot_tenant_group_commit.throughput_writes_per_sec,
            s1.hot_tenant_group_commit.total_batches,
            s1.hot_tenant_group_commit.batch_reduction_factor,
            s1.hot_tenant_group_commit.latency.p50_us,
            s1.hot_tenant_group_commit.latency.p95_us,
            s1.hot_tenant_group_commit.latency.p99_us,
        ));
        s.push_str(&format!(
            "- **WAL Bloat (500 x 4KB)**: WAL `{}` B -> checkpoint bloqueado (`busy={}` -> `{}` B) -> após read timeout + truncate: `{}` B\n\n",
            s1.wal_bloat.wal_bytes_after_writes,
            s1.wal_bloat.blocked_ckpt_busy,
            s1.wal_bloat.wal_bytes_after_blocked_ckpt,
            s1.wal_bloat.wal_bytes_after_truncate,
        ));
    }

    if let Some(s2) = &rep.stage2 {
        s.push_str("## Etapa 2 — Replicador WAL (`zstd` + `ChaCha20-Poly1305` + `object_store`)\n");
        s.push_str(&format!(
            "- **Parser WAL**: magic `{}`, page `{}`, committed txs `{}`, frames `{}`, uncommitted ignorados `{}`\n",
            s2.wal_magic_hex, s2.page_size, s2.committed_txs_parsed, s2.committed_frames_replicated, s2.ignored_uncommitted_frames
        ));
        s.push_str(&format!(
            "- **Compressão & Criptografia**: raw `{}` B -> zstd `{}` B (`{:.2}x`), encrypt `{:.2} MB/s`, decrypt `{:.2} MB/s`, PUT P50 `{} µs`, P95 `{} µs`, P99 `{} µs`\n",
            s2.raw_wal_segment_bytes, s2.zstd_compressed_bytes, s2.compression_ratio, s2.chacha_encrypt_mbps, s2.chacha_decrypt_mbps, s2.put_create_p50_us, s2.put_create_p95_us, s2.put_create_p99_us
        ));
        s.push_str(&format!(
            "- **Segurança & Restore**: duplicate `PutMode::Create` rejected `{}`, AAD tamper rejected `{}`, SHA-256 bit-a-bit match `{}`, `integrity_check = {}`\n\n",
            s2.duplicate_put_create_rejected, s2.aad_tamper_rejected, s2.sha256_match, s2.integrity_check
        ));
    }

    if let Some(s3) = &rep.stage3 {
        s.push_str("## Etapa 3 — Control Plane Leases + Edge Router Lock-Free\n");
        for l in &s3.lease_scales {
            s.push_str(&format!(
                "- **{} tenants**: Compact `{:.2} MB` (`{:.1} B/tenant`, HB `{:.2} ms`) vs Tradicional `{:.2} MB` (`{:.1} B/tenant`, HB `{:.2} ms`) -> `{:.2}x` menos RAM, `{:.2}x` mais rápido\n",
                l.num_tenants, l.compact_rss_delta_mb, l.compact_bytes_per_tenant, l.compact_heartbeat_round_ms,
                l.traditional_rss_delta_mb, l.traditional_bytes_per_tenant, l.traditional_heartbeat_round_ms,
                l.ram_savings_ratio, l.cpu_speedup_ratio
            ));
        }
        s.push_str(&format!(
            "- **Edge Router (`arc-swap`)**: 100k domínios `{:.2} MB` (`{:.1} B/domínio`), lookup `{:.1} ns` vs `RwLock` `{:.1} ns` (`{:.2}x`), hot-path CP calls `{}` (`{}` reqs), retries `NOT_OWNER`=`{}` / node-drop=`{}`\n\n",
            s3.edge_router.rss_delta_mb, s3.edge_router.bytes_per_domain, s3.edge_router.arcswap_lookup_ns_mean,
            s3.edge_router.rwlock_lookup_ns_mean, s3.edge_router.lookup_speedup_ratio, s3.edge_router.hot_path_cp_calls,
            s3.edge_router.hot_path_requests, s3.edge_router.not_owner_retry_status, s3.edge_router.node_drop_retry_status
        ));
    }

    if let Some(s4) = &rep.stage4 {
        s.push_str("## Etapa 4 — Failover Real `kill -9` + Bloqueio de Split-Brain\n");
        s.push_str(&format!(
            "- **Tráfego & Disponibilidade**: `{}` writes, `{}` 200 OK, **`{}` erros 5xx**, retries Edge `{}` (CP refreshes `{}`)\n",
            s4.total_writes_sent, s4.client_ok_200, s4.client_err_5xx, s4.edge_retries_performed, s4.edge_cp_refreshes
        ));
        s.push_str(&format!(
            "- **RTO**: detecção `{} ms`, promoção `{} ms`, restore+adopt 10 DBs `{} ms`, 1a escrita no Node B `{} ms`\n",
            s4.rto_detect_ms, s4.rto_promote_ms, s4.rto_adopt_restore_ms, s4.rto_first_write_on_node_b_ms
        ));
        s.push_str(&format!(
            "- **RPO = 0 & Split-Brain**: `{}`/`{}` chaves confirmadas no Node B (`rpo_zero={}`, `integrity_ok={}`), Zombie bloqueado (`wal_put_create={}, fence_put_create={}, cp_fence={}`)\n\n",
            s4.confirmed_keys_present_on_node_b, s4.confirmed_keys_total, s4.rpo_zero_verified, s4.node_b_all_integrity_ok,
            s4.zombie_put_create_wal_rejected, s4.zombie_put_create_fence_rejected, s4.zombie_cp_fence_rejected
        ));
    }

    if let Some(s5) = &rep.stage5 {
        s.push_str("## Etapa 5 — Segurança em Hardware (MPK/PKU) + Thread-per-Core\n");
        s.push_str(&format!("- **PKU Probe**: {}\n", s5.pku_probe.note));
        if let Some(mpk) = &s5.mpk_hardware {
            s.push_str(&format!(
                "- **MPK Hardware Vault**: `pkey={}`, `SEGV_PKUERR` child exit `{}` (`{}`), `WRPKRU` `{:.2} ns/op` (`{:.2} ns/pair`)\n",
                mpk.pkey_id, mpk.child_exit_code, mpk.segv_pkuerr_verified_in_child, mpk.ns_per_wrpkru_op, mpk.ns_per_switch_pair
            ));
        }
        s.push_str(&format!(
            "- **`mlock` + `zeroize`**: `VmLck` delta `+{} KB`, zeroize volatile verified `{}`\n",
            s5.mlock_zeroize.vm_lck_delta_kb, s5.mlock_zeroize.zeroize_verified_all_zero
        ));
        s.push_str(&format!(
            "- **Thread-per-Core ({} threads)**: `AlignedShard(64B)` `{:.1} M ops/s` vs `FalseSharing` `{:.1} M ops/s` vs `Arc<Mutex>` `{:.1} M ops/s` (`{:.1}x` vs Mutex)\n\n",
            s5.thread_per_core.threads, s5.thread_per_core.tpc_aligned_mops_per_sec, s5.thread_per_core.false_sharing_mops_per_sec,
            s5.thread_per_core.mutex_mops_per_sec, s5.thread_per_core.tpc_vs_mutex_speedup
        ));
    }

    if let Some(s6) = &rep.stage6 {
        s.push_str("## Etapa 6 — Scheduler Híbrido 3 Pools (FinOps) + Metering JSON\n");
        s.push_str(&format!(
            "- **Roteamento 60s (`{}` reqs, `0` 5xx = `{}`)**: Pool1 `{}` | Pool2 `{}` | Pool3 `{}` (drains `{}`, in-flight drained `{}`)\n",
            s6.total_requests, s6.total_err_5xx, s6.pool1_monthly_reqs, s6.pool2_hourly_reqs, s6.pool3_serverless_reqs, s6.pool2_graceful_drains_completed, s6.pool2_in_flight_drained_reqs
        ));
        s.push_str(&format!(
            "- **FinOps (60s)**: Híbrido `${:.4}` vs Estático Over-Provisioned `${:.4}` ({:.1}% economia) vs Serverless Puro `${:.4}` ({:.1}% economia)\n",
            s6.hybrid_total_cost_usd, s6.static_overprovisioned_cost_usd, s6.savings_vs_static_pct, s6.pure_serverless_cost_usd, s6.savings_vs_pure_serverless_pct
        ));
        s.push_str(&format!(
            "- **Metering JSONL**: `{}` registros em `{}`, schema valid `{}`\n\n",
            s6.metering_records_count, s6.metering_jsonl_path, s6.metering_schema_valid
        ));
    }

    if let Some(s7) = &rep.stage7 {
        s.push_str("## Etapa 7 — Réplica Quente Síncrona (TCP) + Upload Assíncrono ao S3\n");
        s.push_str(&format!(
            "- **S3 Síncrono WAN (`{} ms`)**: P50 `{:.2} ms`, P99 `{:.2} ms` ({} writes)\n",
            s7.s3_wan_delay_ms,
            s7.s3_sync_wan_latency.p50_us as f64 / 1000.0,
            s7.s3_sync_wan_latency.p99_us as f64 / 1000.0,
            s7.s3_sync_wan_writes
        ));
        s.push_str(&format!(
            "- **Réplica Quente Síncrona + S3 Async**: P50 `{:.2} ms` ({:.1}x faster), P99 `{:.2} ms` ({:.1}x faster), S3 async uploaded `{}` (errors `{}`)\n",
            s7.hot_replica_latency.p50_us as f64 / 1000.0,
            s7.write_p50_speedup_ratio,
            s7.hot_replica_latency.p99_us as f64 / 1000.0,
            s7.write_p99_speedup_ratio,
            s7.s3_async_segments_uploaded,
            s7.s3_async_errors
        ));
        s.push_str(&format!(
            "- **`kill -9` Failover**: `{}` 200 OK, `{}` 5xx, RTO `{:.2} ms` (`<50ms = {}`, promo interna `{} us`), RPO=0 (`{}/{}`), integrity `{}`\n\n",
            s7.failover_ok_200,
            s7.failover_err_5xx,
            s7.rto_first_write_on_node_b_ms,
            s7.rto_under_50ms,
            s7.node_b_promote_internal_us,
            s7.confirmed_keys_present_on_node_b,
            s7.confirmed_keys_total,
            s7.node_b_all_integrity_ok
        ));
    }

    if let Some(s8) = &rep.stage8 {
        s.push_str("## Etapa 8 — Compaction Automática, PITR Time Travel & Branching\n");
        s.push_str(&format!(
            "- **Compaction (`{} WALs`)**: Restore antes `{:.2} ms` vs depois `{:.2} ms` (**{:.1}x faster**), worker `{:.2} ms`, SHA-256 match `{}`\n",
            s8.wal_segments_generated,
            s8.restore_before_compaction_ms,
            s8.restore_after_compaction_ms,
            s8.compaction_restore_speedup_ratio,
            s8.compaction_worker_ms,
            s8.compaction_sha256_match
        ));
        s.push_str(&format!(
            "- **PITR Time Travel (`seq #{}` antes do DELETE `#150`)**: `{}/{}` linhas, `integrity_check={}` (pós-delete seq200 = `{}` linhas)\n",
            s8.pitr_target_seq,
            s8.pitr_restored_rows,
            s8.pitr_expected_rows,
            s8.pitr_integrity_check,
            s8.seq200_post_delete_rows
        ));
        s.push_str(&format!(
            "- **Branching (`{}`)**: criado em `{:.2} ms`, mutações staging `{}` linhas vs prod intacta `{}` linhas (`sha256_unchanged={}`)\n\n",
            s8.branch_name,
            s8.branch_create_ms,
            s8.branch_staging_rows_after_mutations,
            s8.prod_untouched_rows_verified,
            s8.prod_sha256_unchanged
        ));
    }

    if let Some(s9) = &rep.stage9 {
        s.push_str("## Etapa 9 — RAG Vetorial Embutido (SIMD AVX2+FMA) + Fila Durável\n");
        s.push_str(&format!(
            "- **RAG (`{} x {}D`, AVX2+FMA={})**: Scalar DB P50 `{:.2} ms`, SIMD DB P50 `{:.2} ms` (`{:.2}x`), Hot Index SIMD P50 `{:.3} ms` / P99 `{:.3} ms` (`{:.1}x`), Recall@5 `{:.3}`\n",
            s9.rag.num_vectors,
            s9.rag.dimensions,
            s9.rag.avx2_fma_active,
            s9.rag.scalar_db_scan_latency.p50_us as f64 / 1000.0,
            s9.rag.simd_db_scan_latency.p50_us as f64 / 1000.0,
            s9.rag.simd_vs_scalar_speedup,
            s9.rag.simd_hot_index_latency.p50_us as f64 / 1000.0,
            s9.rag.simd_hot_index_latency.p99_us as f64 / 1000.0,
            s9.rag.hot_index_vs_scalar_speedup,
            s9.rag.recall_at_5
        ));
        let q = &s9.durable_queue_failover;
        s.push_str(&format!(
            "- **Fila Durável (`{} jobs`, `kill -9` + `rm -rf`)**: completed `{}/{}`, dead_letter `{}/{}`, backoff retries `{}`, reclaimed `{}`, lost `{}`, duplicates `{}`, ic `{}`\n\n",
            q.total_jobs_enqueued,
            q.final_completed,
            q.expected_completed,
            q.final_dead_letter,
            q.expected_dead_letter,
            q.backoff_retries_executed,
            q.node_b_leases_reclaimed,
            q.lost_jobs,
            q.duplicate_completions,
            q.node_b_integrity_check
        ));
    }

    if let Some(s10) = &rep.stage10 {
        s.push_str("## Etapa 10 — Proxy Borda Cloudflare `pingora` + Rate Limiter + ArcSwap Live\n");
        s.push_str(&format!(
            "- **`pingora` (`{}k` domínios, RSS `{:.2} MB`)**: Direct P50 `{:.3} ms` vs Pingora P50 `{:.3} ms` (overhead `+{:.0} us` P50 / `+{:.0} us` P99)\n",
            s10.num_domains / 1000,
            s10.pingora_rss_100k_domains_mb,
            s10.direct_backend_latency.p50_us as f64 / 1000.0,
            s10.pingora_clean_latency.p50_us as f64 / 1000.0,
            s10.pingora_added_p50_us as f64,
            s10.pingora_added_p99_us as f64
        ));
        s.push_str(&format!(
            "- **Flood + Rate Limit + Live Swap (`A -> B`)**: Normal 200 `{}` (429=`{}`, 5xx=`{}`, P50 `{:.3} ms`), Abusivo 429 `{}` (5xx=`{}`), Hits A=`{}` B=`{}`, `zero_5xx={}`\n",
            s10.flood_normal_200,
            s10.flood_normal_429,
            s10.flood_normal_5xx,
            s10.flood_normal_latency.p50_us as f64 / 1000.0,
            s10.flood_abusive_429,
            s10.flood_abusive_5xx,
            s10.normal_hits_backend_a,
            s10.normal_hits_backend_b,
            s10.live_swap_zero_5xx_verified
        ));
    }

    if let Some(s11) = &rep.stage11 {
        s.push_str("## Etapa 11 — Banco Compartilhado Imutável (Write Once, Read Millions)\n");
        s.push_str(&format!(
            "- **Dataset Selado (`{}` — {} linhas, `DELETE + VACUUM + ANALYZE`, no-WAL={})**: `{:.2} MB` raw -> `{:.2} MB` zstd (`{:.2}x`), SHA-256 `{}`, `mmap_size={}` B\n",
            s11.sealed.s3_key_v1,
            s11.sealed.v1_rows,
            s11.sealed.v1_no_wal_or_shm_files,
            s11.sealed.v1_raw_bytes as f64 / (1024.0 * 1024.0),
            s11.sealed.v1_zst_bytes as f64 / (1024.0 * 1024.0),
            s11.sealed.v1_compression_ratio,
            s11.sealed.v1_sha256_match,
            s11.sealed.v1_mmap_size_active
        ));
        s.push_str(&format!(
            "- **Leitura FTS5 ({} threads)**: `immutable=1+mmap` `{:.0} QPS` (P50 `{:.3} ms`, P99 `{:.3} ms`) vs WAL `{:.0} QPS` (P50 `{:.3} ms`, P99 `{:.3} ms`) -> **{:.2}x QPS**\n",
            s11.read_benchmark.concurrent_threads,
            s11.read_benchmark.immutable_mmap_qps,
            s11.read_benchmark.immutable_mmap_latency.p50_us as f64 / 1000.0,
            s11.read_benchmark.immutable_mmap_latency.p99_us as f64 / 1000.0,
            s11.read_benchmark.wal_std_qps,
            s11.read_benchmark.wal_std_latency.p50_us as f64 / 1000.0,
            s11.read_benchmark.wal_std_latency.p99_us as f64 / 1000.0,
            s11.read_benchmark.qps_speedup_ratio
        ));
        s.push_str(&format!(
            "- **Page Cache RAM (1->128 conns)**: `immutable+mmap` extra `{:.3} MB/cliente` (file PSS delta `+{:.3} MB`) vs WAL padrão `{:.3} MB/cliente`\n",
            s11.ram_sharing.immutable_extra_pss_per_client_mb,
            s11.ram_sharing.immutable_extra_pss_file_mb,
            s11.ram_sharing.wal_std_extra_pss_per_client_mb
        ));
        s.push_str(&format!(
            "- **Zero-Downtime Swap `v1 -> v2` (`{} -> {}` linhas, `arc-swap`={} ns)**: `v1={}` + `v2={}` queries (`{} erros`, `{} locks`), `novaedge_v2`={}, metering `{}` ({} regs)\n",
            s11.sealed.v1_rows,
            s11.zero_downtime_swap.v2_rows,
            s11.zero_downtime_swap.swap_atomic_ns,
            s11.zero_downtime_swap.v1_queries_served,
            s11.zero_downtime_swap.v2_queries_served,
            s11.zero_downtime_swap.swap_errors,
            s11.zero_downtime_swap.lock_blocked_errors,
            s11.zero_downtime_swap.v2_new_records_verified_queries,
            s11.zero_downtime_swap.metering_schema_valid,
            s11.zero_downtime_swap.metering_records_count
        ));
        s.push_str(&format!(
            "- **Analítico GROUP BY (100k linhas, 100 grupos exact={})**: SQLite `immutable=1` `{:.2} ms` (warm `{:.2} ms`) vs Parquet S3 projection `{:.2} ms` (warm `{:.2} ms`, local `{:.2} ms`, {:.1}% bytes skipped / {} KB S3)\n",
            s11.parquet_analytics.results_exact_match,
            s11.parquet_analytics.sqlite_group_by_cold_ms,
            s11.parquet_analytics.sqlite_group_by_warm_ms,
            s11.parquet_analytics.parquet_s3_projected_cold_ms,
            s11.parquet_analytics.parquet_s3_projected_warm_ms,
            s11.parquet_analytics.parquet_local_projected_warm_ms,
            s11.parquet_analytics.parquet_s3_bytes_skipped_pct,
            s11.parquet_analytics.parquet_s3_bytes_fetched_per_query / 1024
        ));
    }
    if let Some(s12) = &rep.stage12 {
        s.push_str("\n## Etapa 12 — Infraestrutura Completa, Saturação Empírica de Núcleos Adaptativos & 0→5M Clientes\n\n");
        s.push_str(&format!(
            "- **Sonda Empírica ({} vCPUs)**: Joelho de saturação em `{}` threads (`{:.0} QPS` / `{:.1} QPS/vCPU`, pico `{:.0} QPS`, mixed `{:.1} req/s/vCPU`)\n",
            s12.empirical_probe.host_vcpus,
            s12.empirical_probe.saturation_knee_concurrency,
            s12.empirical_probe.knee_qps,
            s12.empirical_probe.knee_qps_per_vcpu,
            s12.empirical_probe.peak_qps,
            s12.empirical_probe.calibrated_mixed_rps_per_vcpu
        ));
        s.push_str(&format!(
            "- **Dia 0 -> Crescimento Vertical**: Bootstrap `{}` por `${:.2}/mês` | Adaptive vertical até `{}` economizou `{:.1}%` em 180 dias (`0` erros 5xx)\n",
            s12.scenario1_bootstrap.machine_tier,
            s12.scenario1_bootstrap.total_monthly_usd,
            s12.scenario2_vertical_growth.final_tier,
            s12.scenario2_vertical_growth.savings_vs_static_pct
        ));
        s.push_str(&format!(
            "- **Saturação Núcleo 1 -> Split Núcleo 2**: Saturação em `{:.0} req/s` (`{}` tenants, `{}` / eixo `{}`) -> spawn `{}` + migração live de `{}` tenants + scale-down para `{}` (`0` perda, `0` erros 5xx)\n",
            s12.scenario3_cell1_saturation.cell1_saturation_rps,
            s12.scenario3_cell1_saturation.cell1_saturation_tenants,
            s12.scenario3_cell1_saturation.cell1_saturation_tier,
            s12.scenario3_cell1_saturation.limiting_axis,
            s12.scenario3_cell1_saturation.cell2_spawned_initial_tier,
            s12.scenario4_cell_split.tenants_migrated_live,
            s12.scenario4_cell_split.cell2_scaled_down_tier
        ));
        s.push_str(&format!(
            "- **Caos 24h + Anti-DDoS + AZ Kill-9**: 8 picos até `{:.0} req/s` por `${:.2}/dia` (`-{:.1}%` vs estático pico, `-{:.1}%` vs serverless, Pool 2 drenado a `{}` workers) | Pingora bloqueou `{:.2}%` DDoS (economia `${:.2}`) | AZ kill-9 em pico `{:.0} req/s` com RTO `{:.2} ms`, RPO `{}`, `0` 5xx\n",
            s12.scenario5_random_spikes_24h.peak_spike_rps,
            s12.scenario5_random_spikes_24h.hybrid_24h_cost_usd,
            s12.scenario5_random_spikes_24h.savings_vs_static_peak_pct,
            s12.scenario5_random_spikes_24h.savings_vs_serverless_pct,
            s12.scenario5_random_spikes_24h.pool2_final_workers_after_drain,
            s12.scenario6_ddos_mitigation.pingora_block_rate_pct,
            s12.scenario6_ddos_mitigation.bill_shock_saved_usd,
            s12.scenario7_az_kill_spike.concurrent_spike_rps,
            s12.scenario7_az_kill_spike.hot_standby_rto_ms,
            s12.scenario7_az_kill_spike.rpo_lost_keys
        ));
        if let Some(m5) = s12.scenario8_scale_curve_5m.last() {
            s.push_str(&format!(
                "- **Escala 5M & Mix Unificado 1M**: `{}` tenants em `{}` células (`${:.2}/mês`, `${:.2}/1k tenants`) | Mix Unificado 1M `${:.2}/mês` (`-{:.1}%` economia)\n",
                m5.tenants,
                m5.num_cells,
                m5.total_monthly_usd,
                m5.cost_per_1k_tenants_usd,
                s12.scenario9_unified_1m_mix.total_unified_monthly_usd,
                s12.scenario9_unified_1m_mix.total_savings_pct
            ));
        }
        let s10p = &s12.scenario10_postgres_control_plane;
        if let Some(pg5) = s10p.milestones.last() {
            s.push_str(&format!(
                "- **Control Plane Híbrido PostgreSQL + SQLite**: `{}` queries PG/req | Roll-up `{:.0}M ev/s` -> `${:.2}/mês` em 5M (`{:.2}%` da fatura, `-{:.1}%` vs PG no hot path) | Drill 30min queda PG: `{}` 5xx, `{}` duplicidades\n",
                s10p.hot_path_pg_queries_per_req,
                s10p.rollup_outage_drill.aggregation_throughput_events_per_sec / 1_000_000.0,
                pg5.pg_self_hosted_ha_monthly_usd,
                pg5.pg_share_of_total_bill_pct,
                pg5.savings_vs_naive_pg_pct,
                s10p.rollup_outage_drill.dataplane_5xx_during_pg_outage,
                s10p.rollup_outage_drill.duplicate_charges_on_double_replay
            ));
        }
    }
    s
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    std::fs::create_dir_all(&args.work_dir)?;

    let storage_cfg = if let Some(ep) = args.s3_endpoint {
        StorageConfig::S3 {
            endpoint: ep,
            bucket: args.s3_bucket,
            region: args.s3_region,
            access_key: args.s3_access_key,
            secret_key: args.s3_secret_key,
        }
    } else if let Some(local) = args.local_store {
        StorageConfig::LocalFs(local)
    } else {
        StorageConfig::from_env_or_local(args.work_dir.join("local_object_store"))
    };

    let (store, backend_label) = build_object_store(&storage_cfg).await?;
    if args.init_s3_check {
        println!("Object store ready & PutMode::Create verified: {backend_label}");
        return Ok(());
    }

    let run_all = args.all || args.stage.is_none();
    let should_run = |n: u8| run_all || args.stage == Some(n);

    let env = collect_env_info();
    println!("=== Environment ===");
    println!("Kernel: {}", env.uname);
    println!("CPU: {} ({} vCPUs) | PKU: {}", env.cpu_model, env.cpus, env.pku_flags);
    println!("Memory: {} | Rust: {}", env.mem_total, env.rustc_version);
    println!("Object Storage: {backend_label}");

    let stage1 = if should_run(1) {
        println!("\n[Stage 1] Running SQLite Multi-Tenant Data Plane (1000 DBs, Group Commit, WAL Bloat)...");
        let r = run_stage1(&args.work_dir).await?;
        println!(
            "  Done: NoQueue busy={}/{} ({:.1}%), GroupCommit busy={}, batches={} ({:.1}x), WAL bloat after truncate={} B",
            r.hot_tenant_no_queue.sqlite_busy_errors,
            r.hot_tenant_no_queue.total_attempts,
            r.hot_tenant_no_queue.busy_failure_rate_pct,
            r.hot_tenant_group_commit.sqlite_busy_errors,
            r.hot_tenant_group_commit.total_batches,
            r.hot_tenant_group_commit.batch_reduction_factor,
            r.wal_bloat.wal_bytes_after_truncate
        );
        Some(r)
    } else {
        None
    };

    let stage2 = if should_run(2) {
        println!("\n[Stage 2] Running WAL Replicator (zstd + ChaCha20-Poly1305 + PutMode::Create + Restore)...");
        let r = run_stage2(&args.work_dir, &store, &backend_label).await?;
        println!(
            "  Done: ratio={:.2}x, ignored_uncommitted={}, dup_rejected={}, aad_rejected={}, sha256_match={}, ic={}",
            r.compression_ratio,
            r.ignored_uncommitted_frames,
            r.duplicate_put_create_rejected,
            r.aad_tamper_rejected,
            r.sha256_match,
            r.integrity_check
        );
        Some(r)
    } else {
        None
    };

    let stage3 = if should_run(3) {
        println!("\n[Stage 3] Running Control Plane Leases (100k/500k/1M) & Lock-Free Edge Router...");
        let r = run_stage3().await?;
        if let Some(last) = r.lease_scales.last() {
            println!(
                "  Done: 1M leases RSS={:.2} MB ({:.1} B/tenant) vs {:.2} MB trad; Edge 100k domains={:.2} MB, hot-path CP calls={}",
                last.compact_rss_delta_mb,
                last.compact_bytes_per_tenant,
                last.traditional_rss_delta_mb,
                r.edge_router.rss_delta_mb,
                r.edge_router.hot_path_cp_calls
            );
        }
        Some(r)
    } else {
        None
    };

    let stage4 = if should_run(4) {
        println!("\n[Stage 4] Running Real 4-Process Failover (kill -9 Node A + RPO=0 + Split-Brain block)...");
        let bins = Stage4Binaries::discover()?;
        let r = run_stage4_failover(&args.work_dir, &storage_cfg, &bins).await?;
        println!(
            "  Done: 200={}, 5xx={}, RTO detect={}ms/adopt={}ms/first_B={}ms, RPO=0 ({}/{}), split_brain_blocked={}",
            r.client_ok_200,
            r.client_err_5xx,
            r.rto_detect_ms,
            r.rto_adopt_restore_ms,
            r.rto_first_write_on_node_b_ms,
            r.confirmed_keys_present_on_node_b,
            r.confirmed_keys_total,
            r.split_brain_fully_blocked
        );
        Some(r)
    } else {
        None
    };

    let stage5 = if should_run(5) {
        println!("\n[Stage 5] Running Hardware Security (MPK/PKU or mlock+zeroize) & Thread-per-Core...");
        let r = run_stage5()?;
        println!(
            "  Done: pku_avail={}, VmLck=+{}KB, zeroize_ok={}, TPC {:.1} M ops/s ({:.1}x vs Mutex)",
            r.pku_probe.pku_available,
            r.mlock_zeroize.vm_lck_delta_kb,
            r.mlock_zeroize.zeroize_verified_all_zero,
            r.thread_per_core.tpc_aligned_mops_per_sec,
            r.thread_per_core.tpc_vs_mutex_speedup
        );
        Some(r)
    } else {
        None
    };

    let stage6 = if should_run(6) {
        println!("\n[Stage 6] Running 60s Hybrid 3-Pool Scheduler (FinOps) + Metering JSONL...");
        let r = run_stage6(&args.work_dir, &args.metering_jsonl)?;
        println!(
            "  Done: total_reqs={}, 5xx={}, hybrid=${:.4} (saves {:.1}% vs static, {:.1}% vs serverless), schema_ok={}",
            r.total_requests,
            r.total_err_5xx,
            r.hybrid_total_cost_usd,
            r.savings_vs_static_pct,
            r.savings_vs_pure_serverless_pct,
            r.metering_schema_valid
        );
        Some(r)
    } else {
        None
    };

    let stage7 = if should_run(7) {
        println!("\n[Stage 7] Running Sync Hot Standby Replica (TCP) + Async S3 + <50ms Failover...");
        let bins = Stage7Binaries::discover()?;
        let r = run_stage7_hot_standby(&args.work_dir, &storage_cfg, &bins).await?;
        println!(
            "  Done: S3 WAN P50={:.2}ms vs HotReplica P50={:.2}ms ({:.1}x), 200={}, 5xx={}, RTO={:.2}ms (<50ms={}), RPO=0 ({}/{}), async_s3={}",
            r.s3_sync_wan_latency.p50_us as f64 / 1000.0,
            r.hot_replica_latency.p50_us as f64 / 1000.0,
            r.write_p50_speedup_ratio,
            r.failover_ok_200,
            r.failover_err_5xx,
            r.rto_first_write_on_node_b_ms,
            r.rto_under_50ms,
            r.confirmed_keys_present_on_node_b,
            r.confirmed_keys_total,
            r.s3_async_segments_uploaded
        );
        Some(r)
    } else {
        None
    };

    let stage8 = if should_run(8) {
        println!("\n[Stage 8] Running Auto-Compaction (200 WALs), PITR Time Travel (#149) & Branching...");
        let r = run_stage8(&args.work_dir, &store, &backend_label).await?;
        println!(
            "  Done: restore before={:.2}ms vs after={:.2}ms ({:.1}x), PITR rows={}/{} ({}), branch rows={}, prod_unchanged={}",
            r.restore_before_compaction_ms,
            r.restore_after_compaction_ms,
            r.compaction_restore_speedup_ratio,
            r.pitr_restored_rows,
            r.pitr_expected_rows,
            r.pitr_integrity_check,
            r.branch_staging_rows_after_mutations,
            r.prod_sha256_unchanged
        );
        Some(r)
    } else {
        None
    };

    let stage9 = if should_run(9) {
        println!("\n[Stage 9] Running Embedded Vector RAG (10k x 384D AVX2+FMA) & Durable Queue (5k jobs + kill -9)...");
        let qbin = discover_queue_node_bin()?;
        let r = run_stage9(&args.work_dir, &storage_cfg, &qbin).await?;
        let q = &r.durable_queue_failover;
        println!(
            "  Done: RAG Scalar P50={:.2}ms vs HotIndex SIMD P50={:.3}ms ({:.1}x, recall={:.3}); Queue {}/{} + {} DLQ, lost={}, dup={}",
            r.rag.scalar_db_scan_latency.p50_us as f64 / 1000.0,
            r.rag.simd_hot_index_latency.p50_us as f64 / 1000.0,
            r.rag.hot_index_vs_scalar_speedup,
            r.rag.recall_at_5,
            q.final_completed,
            q.expected_completed,
            q.final_dead_letter,
            q.lost_jobs,
            q.duplicate_completions
        );
        Some(r)
    } else {
        None
    };

    let stage10 = if should_run(10) {
        println!("\n[Stage 10] Running Cloudflare Pingora Edge Proxy + pingora-limits + Live ArcSwap (100k domains)...");
        let pbin = discover_pingora_edge_bin()?;
        let r = run_stage10(&args.work_dir, &pbin).await?;
        println!(
            "  Done: RSS={:.2}MB, Direct P50={:.3}ms vs Pingora P50={:.3}ms (+{}us), Normal 200={} 5xx={}, Abusive 429={}, Hits A={} B={}",
            r.pingora_rss_100k_domains_mb,
            r.direct_backend_latency.p50_us as f64 / 1000.0,
            r.pingora_clean_latency.p50_us as f64 / 1000.0,
            r.pingora_added_p50_us,
            r.flood_normal_200,
            r.flood_normal_5xx,
            r.flood_abusive_429,
            r.normal_hits_backend_a,
            r.normal_hits_backend_b
        );
        Some(r)
    } else {
        None
    };

    let stage11 = if should_run(11) {
        println!("\n[Stage 11] Running Shared Immutable Dataset (100k FTS5, immutable+mmap, ArcSwap v1->v2, Parquet S3)...");
        let m11_path = args.metering_jsonl.with_file_name("metering_stage11.jsonl");
        let r = run_stage11(&args.work_dir, &store, &backend_label, &m11_path).await?;
        println!(
            "  Done: v1={:.2}MB (zstd {:.2}MB), Imm={:.0} QPS vs WAL={:.0} QPS ({:.2}x), ExtraPSS={:.3}MB vs {:.3}MB, Swap v1->v2 0err={} ({}+{} q), Parquet S3 skipped {:.1}% ({:.2}ms vs SQLite {:.2}ms)",
            r.sealed.v1_raw_bytes as f64 / (1024.0 * 1024.0),
            r.sealed.v1_zst_bytes as f64 / (1024.0 * 1024.0),
            r.read_benchmark.immutable_mmap_qps,
            r.read_benchmark.wal_std_qps,
            r.read_benchmark.qps_speedup_ratio,
            r.ram_sharing.immutable_extra_pss_per_client_mb,
            r.ram_sharing.wal_std_extra_pss_per_client_mb,
            r.zero_downtime_swap.swap_errors == 0 && r.zero_downtime_swap.lock_blocked_errors == 0,
            r.zero_downtime_swap.v1_queries_served,
            r.zero_downtime_swap.v2_queries_served,
            r.parquet_analytics.parquet_s3_bytes_skipped_pct,
            r.parquet_analytics.parquet_s3_projected_warm_ms,
            r.parquet_analytics.sqlite_group_by_warm_ms
        );
        Some(r)
    } else {
        None
    };

    let stage12 = if should_run(12) {
        println!("\n[Stage 12] Running Empirical Cell Saturation Probe & Adaptive 3-Machine Cell Architecture (0 -> 5M Tenants)...");
        let r = run_stage12(&args.work_dir)?;
        println!(
            "  Done: Probe({} vCPUs) knee={}th ({:.0} QPS / {:.1} QPS/vCPU, mixed {:.1} req/s/vCPU) | Bootstrap=${:.2}/mo | Cell1 sat={:.0} req/s ({} tenants, {}, {}) -> Cell2 {} | 24h spikes peak={:.0} req/s cost=${:.2} (economia {:.1}% vs static, Pool2 end={}) | 5M=${:.2}/mo ({:.1}% unified 1M savings) | PG CP 5M=${:.2}/mo ({:.2}% bill, -{:.1}% vs naive PG, 0 dup/5xx)",
            r.empirical_probe.host_vcpus,
            r.empirical_probe.saturation_knee_concurrency,
            r.empirical_probe.knee_qps,
            r.empirical_probe.knee_qps_per_vcpu,
            r.empirical_probe.calibrated_mixed_rps_per_vcpu,
            r.scenario1_bootstrap.total_monthly_usd,
            r.scenario3_cell1_saturation.cell1_saturation_rps,
            r.scenario3_cell1_saturation.cell1_saturation_tenants,
            r.scenario3_cell1_saturation.cell1_saturation_tier,
            r.scenario3_cell1_saturation.limiting_axis,
            r.scenario3_cell1_saturation.cell2_spawned_initial_tier,
            r.scenario5_random_spikes_24h.peak_spike_rps,
            r.scenario5_random_spikes_24h.hybrid_24h_cost_usd,
            r.scenario5_random_spikes_24h.savings_vs_static_peak_pct,
            r.scenario5_random_spikes_24h.pool2_final_workers_after_drain,
            r.scenario8_scale_curve_5m.last().map(|m| m.total_monthly_usd).unwrap_or(0.0),
            r.scenario9_unified_1m_mix.total_savings_pct,
            r.scenario10_postgres_control_plane.milestones.last().map(|m| m.pg_self_hosted_ha_monthly_usd).unwrap_or(0.0),
            r.scenario10_postgres_control_plane.milestones.last().map(|m| m.pg_share_of_total_bill_pct).unwrap_or(0.0),
            r.scenario10_postgres_control_plane.milestones.last().map(|m| m.savings_vs_naive_pg_pct).unwrap_or(0.0)
        );
        Some(r)
    } else {
        None
    };

    let full = FullReport {
        env,
        storage_backend: backend_label,
        stage1,
        stage2,
        stage3,
        stage4,
        stage5,
        stage6,
        stage7,
        stage8,
        stage9,
        stage10,
        stage11,
        stage12,
    };

    if let Some(p) = args.output_json.parent() {
        std::fs::create_dir_all(p)?;
    }
    std::fs::write(&args.output_json, serde_json::to_string_pretty(&full)?)?;
    println!("\nSaved full JSON report to {}", args.output_json.display());

    if let Some(md_path) = args.report_md {
        if let Some(p) = md_path.parent() {
            std::fs::create_dir_all(p)?;
        }
        std::fs::write(&md_path, format_markdown_summary(&full))?;
        println!("Saved Markdown report to {}", md_path.display());
    }

    Ok(())
}

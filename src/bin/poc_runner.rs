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
use sqlite_edge_dataplane_poc::storage::{build_object_store, StorageConfig};
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "poc_runner", about = "SQLite Edge Data Plane 6-Stage PoC Runner")]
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
            "- **Metering JSONL**: `{}` registros em `{}`, schema valid `{}`\n",
            s6.metering_records_count, s6.metering_jsonl_path, s6.metering_schema_valid
        ));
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

    let full = FullReport {
        env,
        storage_backend: backend_label,
        stage1,
        stage2,
        stage3,
        stage4,
        stage5,
        stage6,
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

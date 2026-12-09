use crate::stage1_dataplane::{checkpoint_truncate, open_tenant_db};
use crate::stage2_wal_rep::{
    decrypt_envelope, deserialize_wal_segment_payload, encrypt_envelope, pack_and_upload_snapshot,
    pack_and_upload_wal_segment, parse_wal_frames, sha256_file, snapshot_object_path,
    SegmentKind, TenantKeyManager, WalFrame,
};
use anyhow::{bail, Context, Result};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, PutMode, PutPayload};
use rusqlite::{params, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BranchManifest {
    pub branch_name: String,
    pub parent_tenant_id: u32,
    pub base_seq: u64,
    pub generation_id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stage8Report {
    pub storage_backend: String,
    pub tenant_id: u32,
    pub wal_segments_generated: usize,
    pub total_wal_objects_bytes: u64,
    pub restore_before_compaction_ms: f64,
    pub compaction_worker_ms: f64,
    pub compacted_snapshot_bytes: usize,
    pub restore_after_compaction_ms: f64,
    pub compaction_restore_speedup_ratio: f64,
    pub compaction_sha256_match: bool,
    pub pitr_target_seq: u64,
    pub pitr_restored_rows: i64,
    pub pitr_expected_rows: i64,
    pub pitr_amount_sum: i64,
    pub pitr_integrity_check: String,
    pub seq200_post_delete_rows: i64,
    pub branch_name: String,
    pub branch_create_ms: f64,
    pub branch_staging_rows_after_mutations: i64,
    pub prod_untouched_rows_verified: i64,
    pub prod_sha256_unchanged: bool,
}

pub fn compacted_snapshot_path(prefix: &str, tenant_id: u32, seq: u64) -> ObjPath {
    if prefix.is_empty() {
        ObjPath::from(format!(
            "tenants/{tenant_id:06}/compacted-snap-seq-{seq:010}.db.zst.enc"
        ))
    } else {
        ObjPath::from(format!(
            "{prefix}/tenants/{tenant_id:06}/compacted-snap-seq-{seq:010}.db.zst.enc"
        ))
    }
}

pub async fn restore_database_at_seq(
    store: &Arc<dyn ObjectStore>,
    keys: &TenantKeyManager,
    prefix: &str,
    tenant_id: u32,
    dest_db_path: &Path,
    max_seq: Option<u64>,
    use_compacted: bool,
) -> Result<(usize, u64)> {
    if let Some(p) = dest_db_path.parent() {
        std::fs::create_dir_all(p)?;
    }
    for suffix in ["-wal", "-shm"] {
        let aux = Path::new(&format!("{}{}", dest_db_path.display(), suffix)).to_path_buf();
        if aux.exists() {
            let _ = std::fs::remove_file(aux);
        }
    }

    let list_prefix = if prefix.is_empty() {
        ObjPath::from(format!("tenants/{tenant_id:06}/"))
    } else {
        ObjPath::from(format!("{prefix}/tenants/{tenant_id:06}/"))
    };
    let objs: Vec<_> = store.list(Some(&list_prefix)).try_collect().await?;

    let mut compacted: Option<(u64, ObjPath)> = None;
    let mut wal_entries: Vec<(u64, ObjPath)> = Vec::new();
    for meta in objs {
        let loc_str = meta.location.to_string();
        if let Some(fname) = loc_str.rsplit('/').next() {
            if let Some(rest) = fname.strip_prefix("wal-") {
                if let Some(num_str) = rest.strip_suffix(".wal.zst.enc") {
                    if let Ok(seq) = num_str.parse::<u64>() {
                        if max_seq.map_or(true, |m| seq <= m) {
                            wal_entries.push((seq, meta.location));
                        }
                    }
                }
            } else if use_compacted {
                if let Some(rest) = fname.strip_prefix("compacted-snap-seq-") {
                    if let Some(num_str) = rest.strip_suffix(".db.zst.enc") {
                        if let Ok(cseq) = num_str.parse::<u64>() {
                            if max_seq.map_or(true, |m| cseq <= m)
                                && compacted.as_ref().map_or(true, |(cur, _)| cseq > *cur)
                            {
                                compacted = Some((cseq, meta.location));
                            }
                        }
                    }
                }
            }
        }
    }
    wal_entries.sort_by_key(|(seq, _)| *seq);

    let (base_bytes, start_after_seq) = if let Some((cseq, cpath)) = compacted {
        let enc = store.get(&cpath).await?.bytes().await?;
        let env = decrypt_envelope(keys, &enc, tenant_id, None, Some(cseq))?;
        let raw = zstd::bulk::decompress(&env.compressed_payload, 256 * 1024 * 1024)?;
        (raw, cseq)
    } else {
        let snap_path = snapshot_object_path(prefix, tenant_id);
        let enc = store.get(&snap_path).await?.bytes().await?;
        let env = decrypt_envelope(keys, &enc, tenant_id, None, Some(0))?;
        let raw = zstd::bulk::decompress(&env.compressed_payload, 256 * 1024 * 1024)?;
        (raw, 0u64)
    };

    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(dest_db_path)?;
    file.write_all(&base_bytes)?;

    let mut applied_segments = 0usize;
    let mut highest_seq = start_after_seq;
    let mut final_page_size = 0u32;
    let mut final_db_size = 0u32;

    for (seq, path) in wal_entries {
        if seq <= start_after_seq {
            continue;
        }
        highest_seq = highest_seq.max(seq);
        let enc = store.get(&path).await?.bytes().await?;
        let env = decrypt_envelope(keys, &enc, tenant_id, None, Some(seq))?;
        let raw = zstd::bulk::decompress(&env.compressed_payload, 256 * 1024 * 1024)?;
        let (page_size, seg_db_size, frames) = deserialize_wal_segment_payload(&raw)?;
        if frames.is_empty() {
            continue;
        }
        final_page_size = page_size;
        if seg_db_size > 0 {
            final_db_size = seg_db_size;
        }
        for (pgno, _dsz, page_bytes) in frames {
            file.seek(SeekFrom::Start((pgno as u64 - 1) * page_size as u64))?;
            file.write_all(&page_bytes)?;
        }
        applied_segments += 1;
    }

    if final_page_size > 0 && final_db_size > 0 {
        file.set_len(final_db_size as u64 * final_page_size as u64)?;
    }
    file.sync_all()?;
    drop(file);

    Ok((applied_segments, highest_seq))
}

pub async fn run_stage8(
    work_dir: &Path,
    store: &Arc<dyn ObjectStore>,
    storage_backend: &str,
) -> Result<Stage8Report> {
    let stage_dir = work_dir.join("stage8");
    if stage_dir.exists() {
        std::fs::remove_dir_all(&stage_dir)?;
    }
    std::fs::create_dir_all(&stage_dir)?;

    let run_prefix = format!(
        "stage8-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
    );
    let keys = TenantKeyManager::from_seed("stage8-pitr-branch-kek");
    let tenant_id = 42u32;
    let gen_id = 1u32;

    let src_db = stage_dir.join("prod_42.db");
    let wal_path = Path::new(&format!("{}-wal", src_db.display())).to_path_buf();

    // 1. Seed initial schema + upload base snapshot
    let conn = open_tenant_db(&src_db)?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS orders (
            id INTEGER PRIMARY KEY,
            customer TEXT NOT NULL,
            amount INTEGER NOT NULL,
            tag TEXT NOT NULL
        );",
    )?;
    let _ = checkpoint_truncate(&conn)?;
    let snap_bytes = std::fs::read(&src_db)?;
    pack_and_upload_snapshot(store, &keys, &run_prefix, tenant_id, gen_id, &snap_bytes).await?;

    let mut wal_cursor = 0usize;
    let mut prev_cksum: Option<(u32, u32)> = None;
    let mut total_wal_objects_bytes = 0u64;

    // 2. Generate 200 real WAL segments in MinIO:
    //    - #1..=#149: 149 valid orders
    //    - #150: human error -> DELETE FROM orders;
    //    - #151..=#200: 50 post-incident orders
    for seq in 1..=200u64 {
        if seq <= 149 {
            conn.execute(
                "INSERT INTO orders (id, customer, amount, tag) VALUES (?1, ?2, ?3, 'prod')",
                params![seq as i64, format!("cust-{seq:04}"), (seq * 100) as i64],
            )?;
        } else if seq == 150 {
            conn.execute("DELETE FROM orders;", [])?;
        } else {
            conn.execute(
                "INSERT INTO orders (id, customer, amount, tag) VALUES (?1, ?2, ?3, 'post-incident')",
                params![seq as i64, format!("cust-{seq:04}"), (seq * 100) as i64],
            )?;
        }

        let wal_bytes = std::fs::read(&wal_path)?;
        let parsed = parse_wal_frames(&wal_bytes, wal_cursor, prev_cksum)?;
        if parsed.committed_txs.is_empty() {
            bail!("expected committed tx at seq {seq}");
        }
        let final_db_size = parsed
            .committed_txs
            .last()
            .map(|t| t.commit_db_size)
            .unwrap_or(0);
        let frame_refs: Vec<&WalFrame> = parsed
            .committed_txs
            .iter()
            .flat_map(|t| t.frames.iter())
            .collect();

        let stats = pack_and_upload_wal_segment(
            store,
            &keys,
            &run_prefix,
            tenant_id,
            gen_id,
            seq,
            parsed.header.page_size,
            final_db_size,
            &frame_refs,
        )
        .await?;
        total_wal_objects_bytes += stats.compressed_bytes as u64;
        wal_cursor = parsed.next_committed_frame;
        prev_cksum = Some(parsed.last_committed_cksum);
    }

    let _ = checkpoint_truncate(&conn)?;
    drop(conn);
    let prod_seq200_sha256 = sha256_file(&src_db)?;

    // 3. Measure restore_database BEFORE compaction (snapshot + 200 WAL segments)
    let before_comp_db = stage_dir.join("restored_before_comp.db");
    let t0_before = Instant::now();
    let (segs_before, _) = restore_database_at_seq(
        store,
        &keys,
        &run_prefix,
        tenant_id,
        &before_comp_db,
        None,
        false,
    )
    .await?;
    let restore_before_compaction_ms = t0_before.elapsed().as_secs_f64() * 1000.0;
    if segs_before != 200 {
        bail!("expected 200 WAL segments applied before compaction, got {segs_before}");
    }
    let before_sha = sha256_file(&before_comp_db)?;
    if before_sha != prod_seq200_sha256 {
        bail!("pre-compaction restore SHA-256 mismatch");
    }

    // 4. Run Compaction worker: consolidate snapshot + 200 WALs into compacted base snapshot
    let t0_comp = Instant::now();
    let comp_work_db = stage_dir.join("comp_worker.db");
    let _ = restore_database_at_seq(
        store,
        &keys,
        &run_prefix,
        tenant_id,
        &comp_work_db,
        None,
        false,
    )
    .await?;
    {
        let c = Connection::open_with_flags(&comp_work_db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let ic: String = c.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
        if ic != "ok" {
            bail!("compaction worker integrity_check failed: {ic}");
        }
    }
    let comp_raw = std::fs::read(&comp_work_db)?;
    let comp_zst = zstd::bulk::compress(&comp_raw, 3)?;
    let (comp_enc, _) = encrypt_envelope(
        &keys,
        tenant_id,
        gen_id,
        200,
        SegmentKind::Snapshot,
        &comp_zst,
    )?;
    let compacted_snapshot_bytes = comp_enc.len();
    let comp_path = compacted_snapshot_path(&run_prefix, tenant_id, 200);
    store
        .put_opts(
            &comp_path,
            PutPayload::from_bytes(Bytes::from(comp_enc)),
            PutMode::Create.into(),
        )
        .await
        .context("upload compacted snapshot")?;
    let compaction_worker_ms = t0_comp.elapsed().as_secs_f64() * 1000.0;

    // 5. Measure restore_database AFTER compaction (single S3 object download)
    let after_comp_db = stage_dir.join("restored_after_comp.db");
    let t0_after = Instant::now();
    let (segs_after, _) = restore_database_at_seq(
        store,
        &keys,
        &run_prefix,
        tenant_id,
        &after_comp_db,
        None,
        true,
    )
    .await?;
    let restore_after_compaction_ms = t0_after.elapsed().as_secs_f64() * 1000.0;
    if segs_after != 0 {
        bail!("expected 0 WAL segments after compaction to seq 200, got {segs_after}");
    }
    let after_sha = sha256_file(&after_comp_db)?;
    let compaction_sha256_match = after_sha == prod_seq200_sha256;
    if !compaction_sha256_match {
        bail!("post-compaction restore SHA-256 mismatch");
    }

    let seq200_post_delete_rows: i64 = {
        let c = Connection::open_with_flags(&after_comp_db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        c.query_row("SELECT COUNT(*) FROM orders", [], |r| r.get(0))?
    };

    // 6. Time Travel (PITR) to segment #149 (just before human DELETE at #150!)
    let pitr_db = stage_dir.join("pitr_149.db");
    let (pitr_segs, _) = restore_database_at_seq(
        store,
        &keys,
        &run_prefix,
        tenant_id,
        &pitr_db,
        Some(149),
        false,
    )
    .await?;
    if pitr_segs != 149 {
        bail!("expected 149 segments for PITR, got {pitr_segs}");
    }
    let (pitr_integrity_check, pitr_restored_rows, pitr_amount_sum): (String, i64, i64) = {
        let c = Connection::open_with_flags(&pitr_db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let ic: String = c.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
        let cnt: i64 = c.query_row("SELECT COUNT(*) FROM orders", [], |r| r.get(0))?;
        let sum: i64 = c.query_row("SELECT COALESCE(SUM(amount), 0) FROM orders", [], |r| r.get(0))?;
        (ic, cnt, sum)
    };
    if pitr_integrity_check != "ok" || pitr_restored_rows != 149 {
        bail!("PITR validation failed: ic={pitr_integrity_check}, rows={pitr_restored_rows}");
    }

    // 7. Instant Branching: create zero-copy branch `tenant_42_branch_staging` from seq #149
    let branch_name = "tenant_42_branch_staging".to_string();
    let t0_br = Instant::now();
    let manifest = BranchManifest {
        branch_name: branch_name.clone(),
        parent_tenant_id: tenant_id,
        base_seq: 149,
        generation_id: 1,
    };
    let manifest_path = ObjPath::from(format!("{run_prefix}/branches/{branch_name}/manifest.json"));
    store
        .put_opts(
            &manifest_path,
            PutPayload::from_bytes(Bytes::from(serde_json::to_vec(&manifest)?)),
            PutMode::Create.into(),
        )
        .await?;
    let branch_create_ms = t0_br.elapsed().as_secs_f64() * 1000.0;

    // Materialize branch from PITR #149, run isolated staging mutations, upload branch WAL
    let branch_db = stage_dir.join("branch_staging.db");
    let _ = restore_database_at_seq(
        store,
        &keys,
        &run_prefix,
        tenant_id,
        &branch_db,
        Some(149),
        false,
    )
    .await?;
    let branch_wal = Path::new(&format!("{}-wal", branch_db.display())).to_path_buf();
    let b_conn = open_tenant_db(&branch_db)?;
    for idx in 1..=25i64 {
        b_conn.execute(
            "INSERT INTO orders (id, customer, amount, tag) VALUES (?1, ?2, ?3, 'staging')",
            params![1000 + idx, format!("stg-{idx:03}"), 500],
        )?;
    }
    b_conn.execute("DELETE FROM orders WHERE id = 1", [])?;
    let b_wal_bytes = std::fs::read(&branch_wal)?;
    let b_parsed = parse_wal_frames(&b_wal_bytes, 0, None)?;
    let b_frames: Vec<&WalFrame> = b_parsed
        .committed_txs
        .iter()
        .flat_map(|t| t.frames.iter())
        .collect();
    let b_db_sz = b_parsed
        .committed_txs
        .last()
        .map(|t| t.commit_db_size)
        .unwrap_or(0);
    let b_raw = crate::stage2_wal_rep::serialize_wal_segment_payload(
        b_parsed.header.page_size,
        b_db_sz,
        &b_frames,
    );
    let b_zst = zstd::bulk::compress(&b_raw, 3)?;
    let (b_enc, _) = encrypt_envelope(
        &keys,
        9042,
        1,
        1,
        SegmentKind::WalSegment,
        &b_zst,
    )?;
    store
        .put_opts(
            &ObjPath::from(format!("{run_prefix}/branches/{branch_name}/wal-0000000001.wal.zst.enc")),
            PutPayload::from_bytes(Bytes::from(b_enc)),
            PutMode::Create.into(),
        )
        .await?;
    let branch_staging_rows_after_mutations: i64 =
        b_conn.query_row("SELECT COUNT(*) FROM orders", [], |r| r.get(0))?;
    drop(b_conn);

    // Re-verify production tenant 42 is completely untouched
    let prod_recheck_db = stage_dir.join("prod_recheck.db");
    let _ = restore_database_at_seq(
        store,
        &keys,
        &run_prefix,
        tenant_id,
        &prod_recheck_db,
        None,
        true,
    )
    .await?;
    let prod_untouched_rows_verified: i64 = {
        let c = Connection::open_with_flags(&prod_recheck_db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        c.query_row("SELECT COUNT(*) FROM orders", [], |r| r.get(0))?
    };
    let prod_sha256_unchanged = sha256_file(&prod_recheck_db)? == prod_seq200_sha256;

    Ok(Stage8Report {
        storage_backend: storage_backend.to_string(),
        tenant_id,
        wal_segments_generated: 200,
        total_wal_objects_bytes,
        restore_before_compaction_ms,
        compaction_worker_ms,
        compacted_snapshot_bytes,
        restore_after_compaction_ms,
        compaction_restore_speedup_ratio: restore_before_compaction_ms
            / restore_after_compaction_ms.max(0.01),
        compaction_sha256_match,
        pitr_target_seq: 149,
        pitr_restored_rows,
        pitr_expected_rows: 149,
        pitr_amount_sum,
        pitr_integrity_check,
        seq200_post_delete_rows,
        branch_name,
        branch_create_ms,
        branch_staging_rows_after_mutations,
        prod_untouched_rows_verified,
        prod_sha256_unchanged,
    })
}

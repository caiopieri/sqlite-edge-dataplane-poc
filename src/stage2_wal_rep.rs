use crate::metrics::LatencyRecorder;
use crate::stage1_dataplane::{checkpoint_truncate, open_tenant_db};
use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use futures::TryStreamExt;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, PutMode, PutPayload};
use rand::RngCore;
use rusqlite::{params, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::Instant;
use zeroize::{Zeroize, Zeroizing};

pub const WAL_MAGIC_LE: u32 = 0x377F_0682;
pub const WAL_MAGIC_BE: u32 = 0x377F_0683;
pub const WAL_FORMAT_VERSION: u32 = 3007000;
pub const WAL_HEADER_SIZE: usize = 32;
pub const WAL_FRAME_HEADER_SIZE: usize = 24;
const ENVELOPE_MAGIC: &[u8; 8] = b"WALENC01";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalHeader {
    pub magic: u32,
    pub big_endian_cksum: bool,
    pub format_version: u32,
    pub page_size: u32,
    pub checkpoint_seq: u32,
    pub salt1: u32,
    pub salt2: u32,
    pub cksum1: u32,
    pub cksum2: u32,
}

#[derive(Debug, Clone)]
pub struct WalFrame {
    pub frame_index: usize,
    pub pgno: u32,
    pub db_size: u32,
    pub salt1: u32,
    pub salt2: u32,
    pub cksum1: u32,
    pub cksum2: u32,
    pub page_data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct CommittedTx {
    pub commit_db_size: u32,
    pub frames: Vec<WalFrame>,
    pub end_frame_index: usize,
    pub end_cksum: (u32, u32),
}

#[derive(Debug, Clone)]
pub struct WalParseOutput {
    pub header: WalHeader,
    pub committed_txs: Vec<CommittedTx>,
    pub ignored_uncommitted_frames: usize,
    pub next_committed_frame: usize,
    pub last_committed_cksum: (u32, u32),
}

pub fn wal_checksum_bytes(big_endian: bool, data: &[u8], init: (u32, u32)) -> (u32, u32) {
    assert_eq!(data.len() % 8, 0, "WAL checksum data must be 8-byte aligned");
    let (mut s0, mut s1) = init;
    for chunk in data.chunks_exact(8) {
        let x0 = if big_endian {
            u32::from_be_bytes(chunk[0..4].try_into().unwrap())
        } else {
            u32::from_le_bytes(chunk[0..4].try_into().unwrap())
        };
        let x1 = if big_endian {
            u32::from_be_bytes(chunk[4..8].try_into().unwrap())
        } else {
            u32::from_le_bytes(chunk[4..8].try_into().unwrap())
        };
        s0 = s0.wrapping_add(x0).wrapping_add(s1);
        s1 = s1.wrapping_add(x1).wrapping_add(s0);
    }
    (s0, s1)
}

pub fn parse_wal_header(bytes: &[u8]) -> Result<WalHeader> {
    if bytes.len() < WAL_HEADER_SIZE {
        bail!("WAL shorter than 32 bytes ({})", bytes.len());
    }
    let magic = u32::from_be_bytes(bytes[0..4].try_into().unwrap());
    let big_endian_cksum = match magic {
        WAL_MAGIC_LE => false,
        WAL_MAGIC_BE => true,
        _ => bail!("invalid WAL magic: 0x{magic:08x}"),
    };
    let format_version = u32::from_be_bytes(bytes[4..8].try_into().unwrap());
    if format_version != WAL_FORMAT_VERSION {
        bail!("unsupported WAL format version {format_version}");
    }
    let page_size = u32::from_be_bytes(bytes[8..12].try_into().unwrap());
    if page_size < 512 || !page_size.is_power_of_two() {
        bail!("invalid WAL page size {page_size}");
    }
    let checkpoint_seq = u32::from_be_bytes(bytes[12..16].try_into().unwrap());
    let salt1 = u32::from_be_bytes(bytes[16..20].try_into().unwrap());
    let salt2 = u32::from_be_bytes(bytes[20..24].try_into().unwrap());
    let cksum1 = u32::from_be_bytes(bytes[24..28].try_into().unwrap());
    let cksum2 = u32::from_be_bytes(bytes[28..32].try_into().unwrap());

    let computed = wal_checksum_bytes(big_endian_cksum, &bytes[0..24], (0, 0));
    if computed != (cksum1, cksum2) {
        bail!(
            "WAL header checksum mismatch: got ({computed:?}) expected ({cksum1}, {cksum2})"
        );
    }

    Ok(WalHeader {
        magic,
        big_endian_cksum,
        format_version,
        page_size,
        checkpoint_seq,
        salt1,
        salt2,
        cksum1,
        cksum2,
    })
}

pub fn parse_wal_frames(
    bytes: &[u8],
    start_frame: usize,
    prev_cksum: Option<(u32, u32)>,
) -> Result<WalParseOutput> {
    let header = parse_wal_header(bytes)?;
    let frame_stride = WAL_FRAME_HEADER_SIZE + header.page_size as usize;
    let mut cksum = prev_cksum.unwrap_or((header.cksum1, header.cksum2));

    let mut committed_txs = Vec::new();
    let mut pending: Vec<WalFrame> = Vec::new();
    let mut next_committed_frame = start_frame;
    let mut last_committed_cksum = cksum;

    let mut frame_idx = start_frame;
    loop {
        let offset = WAL_HEADER_SIZE + frame_idx * frame_stride;
        if offset + frame_stride > bytes.len() {
            break;
        }
        let frame_slice = &bytes[offset..offset + frame_stride];
        let fh = &frame_slice[0..WAL_FRAME_HEADER_SIZE];
        let page = &frame_slice[WAL_FRAME_HEADER_SIZE..];

        let pgno = u32::from_be_bytes(fh[0..4].try_into().unwrap());
        let db_size = u32::from_be_bytes(fh[4..8].try_into().unwrap());
        let salt1 = u32::from_be_bytes(fh[8..12].try_into().unwrap());
        let salt2 = u32::from_be_bytes(fh[12..16].try_into().unwrap());
        let f_cksum1 = u32::from_be_bytes(fh[16..20].try_into().unwrap());
        let f_cksum2 = u32::from_be_bytes(fh[20..24].try_into().unwrap());

        if salt1 != header.salt1 || salt2 != header.salt2 {
            break;
        }

        let c1 = wal_checksum_bytes(header.big_endian_cksum, &fh[0..8], cksum);
        let c2 = wal_checksum_bytes(header.big_endian_cksum, page, c1);
        if c2 != (f_cksum1, f_cksum2) {
            break;
        }
        cksum = c2;

        pending.push(WalFrame {
            frame_index: frame_idx,
            pgno,
            db_size,
            salt1,
            salt2,
            cksum1: f_cksum1,
            cksum2: f_cksum2,
            page_data: page.to_vec(),
        });

        if db_size > 0 {
            let frames = std::mem::take(&mut pending);
            next_committed_frame = frame_idx + 1;
            last_committed_cksum = cksum;
            committed_txs.push(CommittedTx {
                commit_db_size: db_size,
                frames,
                end_frame_index: next_committed_frame,
                end_cksum: cksum,
            });
        }

        frame_idx += 1;
    }

    Ok(WalParseOutput {
        header,
        committed_txs,
        ignored_uncommitted_frames: pending.len(),
        next_committed_frame,
        last_committed_cksum,
    })
}

pub struct TenantKeyManager {
    master_kek: Zeroizing<[u8; 32]>,
    deks: RwLock<HashMap<u32, Zeroizing<[u8; 32]>>>,
}

impl TenantKeyManager {
    pub fn new(master_kek: [u8; 32]) -> Self {
        Self {
            master_kek: Zeroizing::new(master_kek),
            deks: RwLock::new(HashMap::new()),
        }
    }

    pub fn from_seed(seed: &str) -> Self {
        let digest = Sha256::digest(seed.as_bytes());
        let mut kek = [0u8; 32];
        kek.copy_from_slice(&digest);
        Self::new(kek)
    }

    pub fn get_or_create_dek(&self, tenant_id: u32) -> Zeroizing<[u8; 32]> {
        if let Some(dek) = self.deks.read().unwrap().get(&tenant_id) {
            return dek.clone();
        }
        let mut guard = self.deks.write().unwrap();
        if let Some(dek) = guard.get(&tenant_id) {
            return dek.clone();
        }
        // Deterministic per-tenant DEK derived from KEK + tenant_id so any node holding KEK
        // or unwrapping the envelope wrapped_dek can decrypt after failover.
        let mut hasher = Sha256::new();
        hasher.update(self.master_kek.as_slice());
        hasher.update(b"tenant-dek-v1:");
        hasher.update(tenant_id.to_le_bytes());
        let out = hasher.finalize();
        let mut raw = [0u8; 32];
        raw.copy_from_slice(&out);
        let dek = Zeroizing::new(raw);
        guard.insert(tenant_id, dek.clone());
        dek
    }

    pub fn unwrap_dek(&self, tenant_id: u32, nonce: &[u8; 12], wrapped: &[u8]) -> Result<Zeroizing<[u8; 32]>> {
        let cipher = ChaCha20Poly1305::new(Key::from_slice(self.master_kek.as_slice()));
        let aad = format!("wrap:{tenant_id}");
        let mut pt = cipher
            .decrypt(
                Nonce::from_slice(nonce),
                Payload {
                    msg: wrapped,
                    aad: aad.as_bytes(),
                },
            )
            .map_err(|_| anyhow!("DEK unwrap failed for tenant {tenant_id}"))?;
        if pt.len() != 32 {
            pt.zeroize();
            bail!("invalid unwrapped DEK length {}", pt.len());
        }
        let mut raw = [0u8; 32];
        raw.copy_from_slice(&pt);
        pt.zeroize();
        Ok(Zeroizing::new(raw))
    }

    pub fn wrap_dek(&self, tenant_id: u32, dek: &[u8; 32]) -> Result<([u8; 12], Vec<u8>)> {
        let cipher = ChaCha20Poly1305::new(Key::from_slice(self.master_kek.as_slice()));
        let mut nonce = [0u8; 12];
        rand::thread_rng().fill_bytes(&mut nonce);
        let aad = format!("wrap:{tenant_id}");
        let wrapped = cipher
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: dek,
                    aad: aad.as_bytes(),
                },
            )
            .map_err(|_| anyhow!("DEK wrap failed"))?;
        Ok((nonce, wrapped))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SegmentKind {
    Snapshot = 1,
    WalSegment = 2,
    FenceMarker = 3,
}

impl SegmentKind {
    fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(Self::Snapshot),
            2 => Ok(Self::WalSegment),
            3 => Ok(Self::FenceMarker),
            _ => bail!("unknown segment kind {v}"),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Snapshot => "snapshot",
            Self::WalSegment => "wal",
            Self::FenceMarker => "fence",
        }
    }
}

pub fn build_segment_aad(
    tenant_id: u32,
    generation_id: u32,
    segment_seq: u64,
    kind: SegmentKind,
) -> Vec<u8> {
    format!(
        "tenant={tenant_id}|gen={generation_id}|seq={segment_seq}|kind={}",
        kind.as_str()
    )
    .into_bytes()
}

pub fn encrypt_envelope(
    keys: &TenantKeyManager,
    tenant_id: u32,
    generation_id: u32,
    segment_seq: u64,
    kind: SegmentKind,
    compressed_payload: &[u8],
) -> Result<(Vec<u8>, f64)> {
    let t0 = Instant::now();
    let dek = keys.get_or_create_dek(tenant_id);
    let (dek_nonce, wrapped_dek) = keys.wrap_dek(tenant_id, &dek)?;
    let cipher = ChaCha20Poly1305::new(Key::from_slice(dek.as_slice()));
    let mut payload_nonce = [0u8; 12];
    rand::thread_rng().fill_bytes(&mut payload_nonce);
    let aad = build_segment_aad(tenant_id, generation_id, segment_seq, kind);
    let ciphertext = cipher
        .encrypt(
            Nonce::from_slice(&payload_nonce),
            Payload {
                msg: compressed_payload,
                aad: &aad,
            },
        )
        .map_err(|_| anyhow!("ChaCha20-Poly1305 encrypt failed"))?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let mut out = Vec::with_capacity(8 + 4 + 4 + 8 + 1 + 12 + 2 + wrapped_dek.len() + 12 + ciphertext.len());
    out.extend_from_slice(ENVELOPE_MAGIC);
    out.extend_from_slice(&tenant_id.to_le_bytes());
    out.extend_from_slice(&generation_id.to_le_bytes());
    out.extend_from_slice(&segment_seq.to_le_bytes());
    out.push(kind as u8);
    out.extend_from_slice(&dek_nonce);
    out.extend_from_slice(&(wrapped_dek.len() as u16).to_le_bytes());
    out.extend_from_slice(&wrapped_dek);
    out.extend_from_slice(&payload_nonce);
    out.extend_from_slice(&ciphertext);
    Ok((out, elapsed_ms))
}

#[derive(Debug)]
pub struct DecryptedEnvelope {
    pub tenant_id: u32,
    pub generation_id: u32,
    pub segment_seq: u64,
    pub kind: SegmentKind,
    pub compressed_payload: Vec<u8>,
    pub decrypt_ms: f64,
}

pub fn decrypt_envelope(
    keys: &TenantKeyManager,
    raw: &[u8],
    expected_tenant_id: u32,
    expected_gen_override: Option<u32>,
    expected_seq_override: Option<u64>,
) -> Result<DecryptedEnvelope> {
    if raw.len() < 8 + 4 + 4 + 8 + 1 + 12 + 2 + 12 {
        bail!("envelope too short ({} bytes)", raw.len());
    }
    if &raw[0..8] != ENVELOPE_MAGIC {
        bail!("invalid envelope magic");
    }
    let tenant_id = u32::from_le_bytes(raw[8..12].try_into().unwrap());
    let generation_id = u32::from_le_bytes(raw[12..16].try_into().unwrap());
    let segment_seq = u64::from_le_bytes(raw[16..24].try_into().unwrap());
    let kind = SegmentKind::from_u8(raw[24])?;
    let mut dek_nonce = [0u8; 12];
    dek_nonce.copy_from_slice(&raw[25..37]);
    let wrapped_len = u16::from_le_bytes(raw[37..39].try_into().unwrap()) as usize;
    let w_end = 39 + wrapped_len;
    if raw.len() < w_end + 12 {
        bail!("truncated envelope wrapped DEK");
    }
    let wrapped_dek = &raw[39..w_end];
    let mut payload_nonce = [0u8; 12];
    payload_nonce.copy_from_slice(&raw[w_end..w_end + 12]);
    let ciphertext = &raw[w_end + 12..];

    if tenant_id != expected_tenant_id {
        bail!("envelope tenant_id mismatch: got {tenant_id}, expected {expected_tenant_id}");
    }
    let aad_gen = expected_gen_override.unwrap_or(generation_id);
    let aad_seq = expected_seq_override.unwrap_or(segment_seq);
    let aad = build_segment_aad(expected_tenant_id, aad_gen, aad_seq, kind);

    let t0 = Instant::now();
    let dek = keys.unwrap_dek(tenant_id, &dek_nonce, wrapped_dek)?;
    let cipher = ChaCha20Poly1305::new(Key::from_slice(dek.as_slice()));
    let compressed_payload = cipher
        .decrypt(
            Nonce::from_slice(&payload_nonce),
            Payload {
                msg: ciphertext,
                aad: &aad,
            },
        )
        .map_err(|_| anyhow!("ChaCha20-Poly1305 AAD/tag verification failed"))?;
    let decrypt_ms = t0.elapsed().as_secs_f64() * 1000.0;

    Ok(DecryptedEnvelope {
        tenant_id,
        generation_id,
        segment_seq,
        kind,
        compressed_payload,
        decrypt_ms,
    })
}

pub fn serialize_wal_segment_payload(
    page_size: u32,
    final_db_size: u32,
    frames: &[&WalFrame],
) -> Vec<u8> {
    let cap = 12 + frames.len() * (8 + page_size as usize);
    let mut buf = Vec::with_capacity(cap);
    buf.extend_from_slice(&page_size.to_le_bytes());
    buf.extend_from_slice(&final_db_size.to_le_bytes());
    buf.extend_from_slice(&(frames.len() as u32).to_le_bytes());
    for f in frames {
        buf.extend_from_slice(&f.pgno.to_le_bytes());
        buf.extend_from_slice(&f.db_size.to_le_bytes());
        buf.extend_from_slice(&f.page_data);
    }
    buf
}

pub fn deserialize_wal_segment_payload(raw: &[u8]) -> Result<(u32, u32, Vec<(u32, u32, Vec<u8>)>)> {
    if raw.len() < 12 {
        bail!("WAL segment payload too short");
    }
    let page_size = u32::from_le_bytes(raw[0..4].try_into().unwrap());
    let final_db_size = u32::from_le_bytes(raw[4..8].try_into().unwrap());
    let frame_count = u32::from_le_bytes(raw[8..12].try_into().unwrap()) as usize;
    let mut pos = 12;
    let mut frames = Vec::with_capacity(frame_count);
    for _ in 0..frame_count {
        if pos + 8 + page_size as usize > raw.len() {
            bail!("truncated WAL segment frame");
        }
        let pgno = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap());
        let db_size = u32::from_le_bytes(raw[pos + 4..pos + 8].try_into().unwrap());
        let page = raw[pos + 8..pos + 8 + page_size as usize].to_vec();
        pos += 8 + page_size as usize;
        frames.push((pgno, db_size, page));
    }
    Ok((page_size, final_db_size, frames))
}

pub fn snapshot_object_path(prefix: &str, tenant_id: u32) -> ObjPath {
    if prefix.is_empty() {
        ObjPath::from(format!("tenants/{tenant_id:06}/snapshot.db.zst.enc"))
    } else {
        ObjPath::from(format!("{prefix}/tenants/{tenant_id:06}/snapshot.db.zst.enc"))
    }
}

pub fn wal_object_path(prefix: &str, tenant_id: u32, seq: u64) -> ObjPath {
    if prefix.is_empty() {
        ObjPath::from(format!("tenants/{tenant_id:06}/wal-{seq:010}.wal.zst.enc"))
    } else {
        ObjPath::from(format!(
            "{prefix}/tenants/{tenant_id:06}/wal-{seq:010}.wal.zst.enc"
        ))
    }
}

pub fn fence_object_path(prefix: &str, tenant_id: u32, gen_id: u32) -> ObjPath {
    if prefix.is_empty() {
        ObjPath::from(format!("tenants/{tenant_id:06}/fence-gen-{gen_id:010}.marker"))
    } else {
        ObjPath::from(format!(
            "{prefix}/tenants/{tenant_id:06}/fence-gen-{gen_id:010}.marker"
        ))
    }
}

pub async fn pack_and_upload_snapshot(
    store: &Arc<dyn ObjectStore>,
    keys: &TenantKeyManager,
    prefix: &str,
    tenant_id: u32,
    gen_id: u32,
    db_bytes: &[u8],
) -> Result<(usize, usize, f64, f64, u64)> {
    let z0 = Instant::now();
    let compressed = zstd::bulk::compress(db_bytes, 3).context("zstd compress snapshot")?;
    let zstd_ms = z0.elapsed().as_secs_f64() * 1000.0;

    let (envelope, enc_ms) =
        encrypt_envelope(keys, tenant_id, gen_id, 0, SegmentKind::Snapshot, &compressed)?;

    let path = snapshot_object_path(prefix, tenant_id);
    let p0 = Instant::now();
    store
        .put_opts(&path, PutPayload::from_bytes(Bytes::from(envelope)), PutMode::Create.into())
        .await
        .with_context(|| format!("PutMode::Create failed for snapshot {path}"))?;
    let put_us = p0.elapsed().as_micros() as u64;

    Ok((db_bytes.len(), compressed.len(), zstd_ms, enc_ms, put_us))
}

#[derive(Debug, Clone)]
pub struct SegmentUploadStats {
    pub raw_bytes: usize,
    pub compressed_bytes: usize,
    pub zstd_ms: f64,
    pub encrypt_ms: f64,
    pub put_us: u64,
}

pub async fn pack_and_upload_wal_segment(
    store: &Arc<dyn ObjectStore>,
    keys: &TenantKeyManager,
    prefix: &str,
    tenant_id: u32,
    gen_id: u32,
    seq: u64,
    page_size: u32,
    final_db_size: u32,
    frames: &[&WalFrame],
) -> Result<SegmentUploadStats> {
    let raw = serialize_wal_segment_payload(page_size, final_db_size, frames);
    let raw_bytes = raw.len();
    let z0 = Instant::now();
    let compressed = zstd::bulk::compress(&raw, 3).context("zstd compress WAL segment")?;
    let zstd_ms = z0.elapsed().as_secs_f64() * 1000.0;
    let compressed_bytes = compressed.len();

    let (envelope, encrypt_ms) = encrypt_envelope(
        keys,
        tenant_id,
        gen_id,
        seq,
        SegmentKind::WalSegment,
        &compressed,
    )?;

    let path = wal_object_path(prefix, tenant_id, seq);
    let p0 = Instant::now();
    store
        .put_opts(
            &path,
            PutPayload::from_bytes(Bytes::from(envelope)),
            PutMode::Create.into(),
        )
        .await
        .map_err(|e| anyhow!("PutMode::Create rejected for {path}: {e}"))?;
    let put_us = p0.elapsed().as_micros() as u64;

    Ok(SegmentUploadStats {
        raw_bytes,
        compressed_bytes,
        zstd_ms,
        encrypt_ms,
        put_us,
    })
}

#[derive(Debug, Clone)]
pub struct RestoreStats {
    pub wal_segments_applied: usize,
    pub wal_frames_applied: usize,
    pub highest_seq: u64,
    pub highest_generation_id: u32,
    pub total_decrypt_ms: f64,
    pub decrypted_bytes: usize,
}

pub async fn restore_database(
    store: &Arc<dyn ObjectStore>,
    keys: &TenantKeyManager,
    prefix: &str,
    tenant_id: u32,
    dest_db_path: &Path,
) -> Result<RestoreStats> {
    if let Some(parent) = dest_db_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    for suffix in ["-wal", "-shm"] {
        let aux = Path::new(&format!("{}{}", dest_db_path.display(), suffix)).to_path_buf();
        if aux.exists() {
            let _ = std::fs::remove_file(aux);
        }
    }

    let snap_path = snapshot_object_path(prefix, tenant_id);
    let snap_bytes = store
        .get(&snap_path)
        .await
        .with_context(|| format!("failed to fetch snapshot {snap_path}"))?
        .bytes()
        .await?;
    let snap_env = decrypt_envelope(keys, &snap_bytes, tenant_id, None, Some(0))?;
    let mut total_decrypt_ms = snap_env.decrypt_ms;
    let mut decrypted_bytes = snap_env.compressed_payload.len();
    let mut highest_generation_id = snap_env.generation_id;

    let snap_raw = zstd::bulk::decompress(&snap_env.compressed_payload, 256 * 1024 * 1024)
        .context("zstd decompress snapshot")?;

    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(dest_db_path)
        .with_context(|| format!("open dest db {:?}", dest_db_path))?;
    file.write_all(&snap_raw)?;

    let list_prefix = if prefix.is_empty() {
        ObjPath::from(format!("tenants/{tenant_id:06}/"))
    } else {
        ObjPath::from(format!("{prefix}/tenants/{tenant_id:06}/"))
    };

    let objs: Vec<_> = store.list(Some(&list_prefix)).try_collect().await?;
    let mut wal_entries: Vec<(u64, ObjPath)> = Vec::new();
    for meta in objs {
        let loc_str = meta.location.to_string();
        if let Some(fname) = loc_str.rsplit('/').next() {
            if let Some(rest) = fname.strip_prefix("wal-") {
                if let Some(num_str) = rest.strip_suffix(".wal.zst.enc") {
                    if let Ok(seq) = num_str.parse::<u64>() {
                        wal_entries.push((seq, meta.location));
                    }
                }
            }
        }
    }
    wal_entries.sort_by_key(|(seq, _)| *seq);

    let mut wal_segments_applied = 0usize;
    let mut wal_frames_applied = 0usize;
    let mut highest_seq = 0u64;
    let mut final_page_size = 0u32;
    let mut final_db_size = 0u32;

    for (seq, path) in wal_entries {
        highest_seq = highest_seq.max(seq);
        let seg_bytes = store.get(&path).await?.bytes().await?;
        let env = decrypt_envelope(keys, &seg_bytes, tenant_id, None, Some(seq))?;
        total_decrypt_ms += env.decrypt_ms;
        decrypted_bytes += env.compressed_payload.len();
        highest_generation_id = highest_generation_id.max(env.generation_id);

        let raw = zstd::bulk::decompress(&env.compressed_payload, 256 * 1024 * 1024)
            .with_context(|| format!("zstd decompress WAL seq {seq}"))?;
        let (page_size, seg_db_size, frames) = deserialize_wal_segment_payload(&raw)?;
        if frames.is_empty() {
            continue;
        }
        final_page_size = page_size;
        if seg_db_size > 0 {
            final_db_size = seg_db_size;
        }
        for (pgno, _db_sz, page_bytes) in frames {
            let offset = (pgno as u64 - 1) * page_size as u64;
            file.seek(SeekFrom::Start(offset))?;
            file.write_all(&page_bytes)?;
            wal_frames_applied += 1;
        }
        wal_segments_applied += 1;
    }

    if final_page_size > 0 && final_db_size > 0 {
        file.set_len(final_db_size as u64 * final_page_size as u64)?;
    }
    file.sync_all()?;
    drop(file);

    Ok(RestoreStats {
        wal_segments_applied,
        wal_frames_applied,
        highest_seq,
        highest_generation_id,
        total_decrypt_ms,
        decrypted_bytes,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stage2Report {
    pub storage_backend: String,
    pub wal_magic_hex: String,
    pub page_size: u32,
    pub committed_txs_parsed: usize,
    pub committed_frames_replicated: usize,
    pub ignored_uncommitted_frames: usize,
    pub raw_wal_segment_bytes: usize,
    pub zstd_compressed_bytes: usize,
    pub compression_ratio: f64,
    pub zstd_compress_ms: f64,
    pub chacha_encrypt_ms: f64,
    pub chacha_encrypt_mbps: f64,
    pub chacha_decrypt_ms: f64,
    pub chacha_decrypt_mbps: f64,
    pub put_create_p50_us: u64,
    pub put_create_p95_us: u64,
    pub put_create_p99_us: u64,
    pub duplicate_put_create_rejected: bool,
    pub aad_tamper_rejected: bool,
    pub source_sha256: String,
    pub restored_sha256: String,
    pub sha256_match: bool,
    pub integrity_check: String,
    pub restored_committed_rows: usize,
    pub restored_uncommitted_rows: usize,
}

pub fn sha256_file(path: &Path) -> Result<String> {
    let bytes = std::fs::read(path)?;
    Ok(hex::encode(Sha256::digest(&bytes)))
}

pub async fn run_stage2(
    work_dir: &Path,
    store: &Arc<dyn ObjectStore>,
    storage_backend: &str,
) -> Result<Stage2Report> {
    let stage_dir = work_dir.join("stage2");
    if stage_dir.exists() {
        std::fs::remove_dir_all(&stage_dir)?;
    }
    std::fs::create_dir_all(&stage_dir)?;

    let run_prefix = format!(
        "stage2-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
    );
    let keys = TenantKeyManager::from_seed("stage2-master-kek-secret");
    let tenant_id = 42u32;
    let gen_id = 1u32;

    let src_db = stage_dir.join("source.db");
    let wal_path = Path::new(&format!("{}-wal", src_db.display())).to_path_buf();

    // 1. Seed base database and upload snapshot
    let conn = open_tenant_db(&src_db)?;
    conn.execute("INSERT INTO kv (k, v) VALUES ('base-0', X'DEADBEEF')", [])?;
    let _ = checkpoint_truncate(&conn)?;
    let snap_bytes = std::fs::read(&src_db)?;
    let _snap_res =
        pack_and_upload_snapshot(store, &keys, &run_prefix, tenant_id, gen_id, &snap_bytes).await?;

    // 2. Run 20 committed transactions in 3 batches -> parse & replicate segments
    let mut seq = 1u64;
    let mut wal_cursor = 0usize;
    let mut prev_cksum: Option<(u32, u32)> = None;
    let mut total_raw = 0usize;
    let mut total_comp = 0usize;
    let mut total_zstd_ms = 0.0f64;
    let mut total_enc_ms = 0.0f64;
    let mut total_committed_txs = 0usize;
    let mut total_committed_frames = 0usize;
    let mut put_rec = LatencyRecorder::new();
    let mut last_magic = 0u32;
    let mut last_page_size = 4096u32;

    for batch in 0..4usize {
        let tx_conn = &conn;
        for j in 0..15usize {
            let idx = batch * 15 + j;
            let val = format!("committed-payload-{idx:04}-{}", "A".repeat(512)).into_bytes();
            tx_conn.execute(
                "INSERT OR REPLACE INTO kv (k, v) VALUES (?1, ?2)",
                params![format!("c-{idx:04}"), val],
            )?;
        }
        let wal_bytes = std::fs::read(&wal_path)?;
        let parsed = parse_wal_frames(&wal_bytes, wal_cursor, prev_cksum)?;
        last_magic = parsed.header.magic;
        last_page_size = parsed.header.page_size;

        if !parsed.committed_txs.is_empty() {
            let final_db_sz = parsed
                .committed_txs
                .last()
                .map(|t| t.commit_db_size)
                .unwrap_or(0);
            let frame_refs: Vec<&WalFrame> = parsed
                .committed_txs
                .iter()
                .flat_map(|t| t.frames.iter())
                .collect();
            total_committed_txs += parsed.committed_txs.len();
            total_committed_frames += frame_refs.len();

            let up = pack_and_upload_wal_segment(
                store,
                &keys,
                &run_prefix,
                tenant_id,
                gen_id,
                seq,
                parsed.header.page_size,
                final_db_sz,
                &frame_refs,
            )
            .await?;
            total_raw += up.raw_bytes;
            total_comp += up.compressed_bytes;
            total_zstd_ms += up.zstd_ms;
            total_enc_ms += up.encrypt_ms;
            put_rec.record_us(up.put_us);

            wal_cursor = parsed.next_committed_frame;
            prev_cksum = Some(parsed.last_committed_cksum);
            seq += 1;
        }
    }

    // 3. Open an UNCOMMITTED transaction that spills pages to -wal (db_size == 0)
    //    Prove parse_wal_frames ignores uncommitted frames and uploads ZERO of them!
    let uncomm_conn = Connection::open_with_flags(
        &src_db,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    uncomm_conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA wal_autocheckpoint=0;
         PRAGMA synchronous=NORMAL;
         PRAGMA cache_size=4;",
    )?;
    uncomm_conn.execute_batch("BEGIN IMMEDIATE;")?;
    let uncomm_payload = vec![0xEEu8; 4096];
    for u in 0..24usize {
        uncomm_conn.execute(
            "INSERT OR REPLACE INTO kv (k, v) VALUES (?1, ?2)",
            params![format!("uncommitted-{u:04}"), &uncomm_payload],
        )?;
    }

    let wal_with_uncommitted = std::fs::read(&wal_path)?;
    let parsed_uncomm = parse_wal_frames(&wal_with_uncommitted, wal_cursor, prev_cksum)?;
    if parsed_uncomm.ignored_uncommitted_frames == 0 {
        bail!("expected spilled uncommitted WAL frames (db_size == 0) to be present and ignored");
    }
    if !parsed_uncomm.committed_txs.is_empty() {
        bail!("expected 0 committed txs from uncommitted spill");
    }

    // Roll back the uncommitted tx, checkpoint & close source DB to compute canonical SHA-256
    uncomm_conn.execute_batch("ROLLBACK;")?;
    drop(uncomm_conn);
    let _ = checkpoint_truncate(&conn)?;
    drop(conn);
    let source_sha256 = sha256_file(&src_db)?;

    // 4. Prove PutMode::Create immutability on existing seq=1
    let dup_probe = pack_and_upload_wal_segment(
        store,
        &keys,
        &run_prefix,
        tenant_id,
        gen_id,
        1,
        last_page_size,
        1,
        &[],
    )
    .await;
    let duplicate_put_create_rejected = dup_probe.is_err();
    if !duplicate_put_create_rejected {
        bail!("PutMode::Create allowed overwriting existing WAL segment seq=1");
    }

    // 5. Prove AAD tamper detection (wrong generation_id)
    let seg1_bytes = store
        .get(&wal_object_path(&run_prefix, tenant_id, 1))
        .await?
        .bytes()
        .await?;
    let aad_tamper_rejected =
        decrypt_envelope(&keys, &seg1_bytes, tenant_id, Some(gen_id + 99), Some(1)).is_err();
    if !aad_tamper_rejected {
        bail!("ChaCha20-Poly1305 failed to reject tampered generation_id AAD");
    }

    // 6. Run restore_database() into a fresh path and verify bit-for-bit SHA-256 & integrity_check
    let restored_db = stage_dir.join("restored.db");
    let r_stats = restore_database(store, &keys, &run_prefix, tenant_id, &restored_db).await?;
    let restored_sha256 = sha256_file(&restored_db)?;
    let sha256_match = source_sha256 == restored_sha256;

    let r_conn = Connection::open_with_flags(&restored_db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let integrity_check: String =
        r_conn.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
    let restored_committed_rows: usize = r_conn.query_row(
        "SELECT COUNT(*) FROM kv WHERE k LIKE 'c-%'",
        [],
        |r| r.get::<_, i64>(0).map(|v| v as usize),
    )?;
    let restored_uncommitted_rows: usize = r_conn.query_row(
        "SELECT COUNT(*) FROM kv WHERE k LIKE 'uncommitted-%'",
        [],
        |r| r.get::<_, i64>(0).map(|v| v as usize),
    )?;

    let put_stats = put_rec.finish();
    let enc_mbps = if total_enc_ms > 0.0 {
        (total_comp as f64 / (1024.0 * 1024.0)) / (total_enc_ms / 1000.0)
    } else {
        0.0
    };
    let dec_mbps = if r_stats.total_decrypt_ms > 0.0 {
        (r_stats.decrypted_bytes as f64 / (1024.0 * 1024.0)) / (r_stats.total_decrypt_ms / 1000.0)
    } else {
        0.0
    };

    Ok(Stage2Report {
        storage_backend: storage_backend.to_string(),
        wal_magic_hex: format!("0x{last_magic:08x}"),
        page_size: last_page_size,
        committed_txs_parsed: total_committed_txs,
        committed_frames_replicated: total_committed_frames,
        ignored_uncommitted_frames: parsed_uncomm.ignored_uncommitted_frames,
        raw_wal_segment_bytes: total_raw,
        zstd_compressed_bytes: total_comp,
        compression_ratio: total_raw as f64 / total_comp.max(1) as f64,
        zstd_compress_ms: total_zstd_ms,
        chacha_encrypt_ms: total_enc_ms,
        chacha_encrypt_mbps: enc_mbps,
        chacha_decrypt_ms: r_stats.total_decrypt_ms,
        chacha_decrypt_mbps: dec_mbps,
        put_create_p50_us: put_stats.p50_us,
        put_create_p95_us: put_stats.p95_us,
        put_create_p99_us: put_stats.p99_us,
        duplicate_put_create_rejected,
        aad_tamper_rejected,
        source_sha256,
        restored_sha256,
        sha256_match,
        integrity_check,
        restored_committed_rows,
        restored_uncommitted_rows,
    })
}

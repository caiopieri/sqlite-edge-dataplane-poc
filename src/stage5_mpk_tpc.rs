use crate::metrics::ProcMemStats;
use anyhow::{anyhow, bail, Result};
use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use zeroize::Zeroize;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PkuProbeResult {
    pub cpu_has_pku_flag: bool,
    pub cpu_has_ospke_flag: bool,
    pub syscall_pkey_alloc_ok: bool,
    pub pku_available: bool,
    pub note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MpkHardwareReport {
    pub pkey_id: i32,
    pub encrypt_decrypt_roundtrip_ok: bool,
    pub segv_pkuerr_verified_in_child: bool,
    pub child_exit_code: i32,
    pub wrpkru_switches: usize,
    pub ns_per_switch_pair: f64,
    pub ns_per_wrpkru_op: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MlockZeroizeReport {
    pub page_size_bytes: usize,
    pub vm_lck_before_kb: u64,
    pub vm_lck_after_mlock_kb: u64,
    pub vm_lck_delta_kb: u64,
    pub chacha_roundtrip_ok: bool,
    pub zeroized_volatile_nonzero_bytes: usize,
    pub zeroize_verified_all_zero: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConcurrencyBenchReport {
    pub threads: usize,
    pub ops_per_thread: usize,
    pub total_ops: usize,
    pub mutex_elapsed_ms: f64,
    pub mutex_mops_per_sec: f64,
    pub mutex_ns_per_op: f64,
    pub false_sharing_elapsed_ms: f64,
    pub false_sharing_mops_per_sec: f64,
    pub false_sharing_ns_per_op: f64,
    pub tpc_aligned_elapsed_ms: f64,
    pub tpc_aligned_mops_per_sec: f64,
    pub tpc_aligned_ns_per_op: f64,
    pub tpc_vs_mutex_speedup: f64,
    pub tpc_vs_false_sharing_speedup: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stage5Report {
    pub pku_probe: PkuProbeResult,
    pub mpk_hardware: Option<MpkHardwareReport>,
    pub mlock_zeroize: MlockZeroizeReport,
    pub thread_per_core: ConcurrencyBenchReport,
}

#[repr(align(64))]
pub struct AlignedShard {
    pub counter: u64,
    pub state_hash: u64,
    _pad: [u8; 48],
}

const _: () = assert!(std::mem::size_of::<AlignedShard>() == 64);
const _: () = assert!(std::mem::align_of::<AlignedShard>() == 64);

pub fn detect_pku_support() -> PkuProbeResult {
    let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    let flags_line = cpuinfo
        .lines()
        .find(|l| l.starts_with("flags"))
        .unwrap_or_default();
    let mut cpu_has_pku_flag = false;
    let mut cpu_has_ospke_flag = false;
    for f in flags_line.split_whitespace() {
        if f == "pku" {
            cpu_has_pku_flag = true;
        } else if f == "ospke" {
            cpu_has_ospke_flag = true;
        }
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    let syscall_pkey_alloc_ok = unsafe {
        let pkey = libc::syscall(libc::SYS_pkey_alloc, 0usize, 0usize) as i32;
        if pkey >= 0 {
            let _ = libc::syscall(libc::SYS_pkey_free, pkey);
            true
        } else {
            false
        }
    };
    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    let syscall_pkey_alloc_ok = false;

    let pku_available = cpu_has_pku_flag && cpu_has_ospke_flag && syscall_pkey_alloc_ok;
    let note = if pku_available {
        "Intel MPK/PKU hardware (pku + ospke + SYS_pkey_alloc) active and verified.".to_string()
    } else {
        format!(
            "CPU/hypervisor does not expose pku/ospke (pku={cpu_has_pku_flag}, ospke={cpu_has_ospke_flag}, sys_pkey_alloc={syscall_pkey_alloc_ok}); using mlock + zeroize + Thread-per-Core fallback."
        )
    };

    PkuProbeResult {
        cpu_has_pku_flag,
        cpu_has_ospke_flag,
        syscall_pkey_alloc_ok,
        pku_available,
        note,
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
unsafe fn rdpkru() -> u32 {
    let eax: u32;
    std::arch::asm!(
        "xor ecx, ecx",
        "rdpkru",
        out("eax") eax,
        out("edx") _,
        out("ecx") _,
        options(nomem, nostack, preserves_flags)
    );
    eax
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
unsafe fn wrpkru(val: u32) {
    std::arch::asm!(
        "xor ecx, ecx",
        "xor edx, edx",
        "wrpkru",
        in("eax") val,
        out("ecx") _,
        out("edx") _,
        options(nomem, nostack, preserves_flags)
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
static mut CHILD_FAULT_PTR: *const u8 = std::ptr::null();

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
extern "C" fn segv_pkuerr_handler(
    _sig: libc::c_int,
    info: *mut libc::siginfo_t,
    _uctx: *mut libc::c_void,
) {
    // On Linux x86_64, SEGV_PKUERR = 4
    const SEGV_PKUERR: libc::c_int = 4;
    let code = unsafe { (*info).si_code };
    if code == SEGV_PKUERR {
        unsafe { libc::_exit(42) };
    } else {
        unsafe { libc::_exit(99) };
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn run_mpk_hardware_vault() -> Result<MpkHardwareReport> {
    unsafe {
        let page_size = 4096usize;
        let ptr = libc::mmap(
            std::ptr::null_mut(),
            page_size,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        );
        if ptr == libc::MAP_FAILED {
            bail!("mmap failed for MPK vault");
        }
        if libc::mlock(ptr, page_size) != 0 {
            let _ = libc::munmap(ptr, page_size);
            bail!("mlock failed for MPK vault");
        }
        let pkey = libc::syscall(libc::SYS_pkey_alloc, 0usize, 0usize) as i32;
        if pkey < 0 {
            let _ = libc::munlock(ptr, page_size);
            let _ = libc::munmap(ptr, page_size);
            bail!("SYS_pkey_alloc failed");
        }
        if libc::syscall(
            libc::SYS_pkey_mprotect,
            ptr,
            page_size,
            libc::PROT_READ | libc::PROT_WRITE,
            pkey,
        ) != 0
        {
            let _ = libc::syscall(libc::SYS_pkey_free, pkey);
            let _ = libc::munlock(ptr, page_size);
            let _ = libc::munmap(ptr, page_size);
            bail!("SYS_pkey_mprotect failed");
        }

        // Write 32-byte ChaCha20-Poly1305 DEK into the protected page
        let dek_slice = std::slice::from_raw_parts_mut(ptr as *mut u8, 32);
        for (i, b) in dek_slice.iter_mut().enumerate() {
            *b = (0xA5u8).wrapping_add(i as u8);
        }

        let mask = 0b11u32 << (2 * (pkey as u32));
        let base_pkru = rdpkru();
        let locked_pkru = base_pkru | mask;
        let unlocked_pkru = base_pkru & !mask;

        // Lock DEK page (AD | WD)
        wrpkru(locked_pkru);

        // Unlock temporarily, run ChaCha20-Poly1305 roundtrip, re-lock
        wrpkru(unlocked_pkru);
        let cipher = ChaCha20Poly1305::new(Key::from_slice(std::slice::from_raw_parts(
            ptr as *const u8,
            32,
        )));
        wrpkru(locked_pkru);

        let nonce = Nonce::from_slice(b"mpk-nonce-12");
        let ct = cipher
            .encrypt(nonce, b"secret-dek-vault-check".as_ref())
            .map_err(|_| anyhow!("mpk chacha encrypt failed"))?;
        let pt = cipher
            .decrypt(nonce, ct.as_slice())
            .map_err(|_| anyhow!("mpk chacha decrypt failed"))?;
        let encrypt_decrypt_roundtrip_ok = pt == b"secret-dek-vault-check";

        // Fork child to prove hardware SEGV_PKUERR fault on locked page read
        CHILD_FAULT_PTR = ptr as *const u8;
        let pid = libc::fork();
        if pid < 0 {
            bail!("fork failed for SEGV_PKUERR test");
        }
        if pid == 0 {
            let mut sa: libc::sigaction = std::mem::zeroed();
            sa.sa_sigaction = segv_pkuerr_handler as *const () as usize;
            sa.sa_flags = libc::SA_SIGINFO;
            libc::sigemptyset(&mut sa.sa_mask);
            libc::sigaction(libc::SIGSEGV, &sa, std::ptr::null_mut());
            // Ensure locked in child too
            wrpkru(locked_pkru);
            let _val = std::ptr::read_volatile(CHILD_FAULT_PTR);
            libc::_exit(0);
        }

        let mut status: libc::c_int = 0;
        libc::waitpid(pid, &mut status, 0);
        let child_exit_code = if libc::WIFEXITED(status) {
            libc::WEXITSTATUS(status)
        } else {
            -1
        };
        let segv_pkuerr_verified_in_child = child_exit_code == 42;

        // Benchmark 1,000,000 WRPKRU domain switch pairs (unlock + lock)
        let wrpkru_switches = 1_000_000usize;
        let t0 = Instant::now();
        for _ in 0..wrpkru_switches {
            wrpkru(unlocked_pkru);
            std::hint::black_box(ptr);
            wrpkru(locked_pkru);
        }
        let elapsed_ns = t0.elapsed().as_nanos() as f64;
        let ns_per_switch_pair = elapsed_ns / wrpkru_switches as f64;
        let ns_per_wrpkru_op = ns_per_switch_pair / 2.0;

        // Clean up page
        wrpkru(unlocked_pkru);
        dek_slice.zeroize();
        let _ = libc::syscall(libc::SYS_pkey_free, pkey);
        let _ = libc::munlock(ptr, page_size);
        let _ = libc::munmap(ptr, page_size);

        Ok(MpkHardwareReport {
            pkey_id: pkey,
            encrypt_decrypt_roundtrip_ok,
            segv_pkuerr_verified_in_child,
            child_exit_code,
            wrpkru_switches,
            ns_per_switch_pair,
            ns_per_wrpkru_op,
        })
    }
}

#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
fn run_mpk_hardware_vault() -> Result<MpkHardwareReport> {
    bail!("MPK only supported on Linux x86_64")
}

pub fn run_mlock_zeroize_validation() -> Result<MlockZeroizeReport> {
    let page_size = 4096usize;
    let mem_before = ProcMemStats::read();

    unsafe {
        let ptr = libc::mmap(
            std::ptr::null_mut(),
            page_size,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        );
        if ptr == libc::MAP_FAILED {
            bail!("mmap failed for mlock vault");
        }
        if libc::mlock(ptr, page_size) != 0 {
            let err = std::io::Error::last_os_error();
            let _ = libc::munmap(ptr, page_size);
            bail!("mlock failed: {err}");
        }
        // Fault page in and inspect /proc/self/status VmLck
        let dek = std::slice::from_raw_parts_mut(ptr as *mut u8, 32);
        for (i, b) in dek.iter_mut().enumerate() {
            *b = (0x5Au8).wrapping_add((i as u8).wrapping_mul(7));
        }
        let mem_after_mlock = ProcMemStats::read();

        let cipher = ChaCha20Poly1305::new(Key::from_slice(dek));
        let nonce = Nonce::from_slice(b"mlock-key-12");
        let ct = cipher
            .encrypt(nonce, b"mlock-zeroize-vault-payload".as_ref())
            .map_err(|_| anyhow!("chacha encrypt failed"))?;
        let pt = cipher
            .decrypt(nonce, ct.as_slice())
            .map_err(|_| anyhow!("chacha decrypt failed"))?;
        let chacha_roundtrip_ok = pt == b"mlock-zeroize-vault-payload";

        // Zeroize in place and read back via volatile reads BEFORE munlock/munmap
        dek.zeroize();
        let mut nonzero = 0usize;
        for i in 0..32usize {
            let b = std::ptr::read_volatile((ptr as *const u8).add(i));
            if b != 0 {
                nonzero += 1;
            }
        }

        let _ = libc::munlock(ptr, page_size);
        let _ = libc::munmap(ptr, page_size);

        let delta_kb = mem_after_mlock
            .vm_lck_kb
            .saturating_sub(mem_before.vm_lck_kb);
        Ok(MlockZeroizeReport {
            page_size_bytes: page_size,
            vm_lck_before_kb: mem_before.vm_lck_kb,
            vm_lck_after_mlock_kb: mem_after_mlock.vm_lck_kb,
            vm_lck_delta_kb: delta_kb,
            chacha_roundtrip_ok,
            zeroized_volatile_nonzero_bytes: nonzero,
            zeroize_verified_all_zero: nonzero == 0,
        })
    }
}

fn pin_current_thread_to_core(core_id: usize) {
    #[cfg(target_os = "linux")]
    unsafe {
        let mut cpuset: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut cpuset);
        libc::CPU_SET(core_id, &mut cpuset);
        let _ = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &cpuset);
    }
}

pub fn run_thread_per_core_bench() -> Result<ConcurrencyBenchReport> {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2);
    let threads = cpus.max(2);
    let ops_per_thread = 2_000_000usize;
    let total_ops = threads * ops_per_thread;

    // 1. Traditional Arc<Mutex<SharedState>>
    struct MutexState {
        counter: u64,
        state_hash: u64,
    }
    let shared_mutex = Arc::new(Mutex::new(MutexState {
        counter: 0,
        state_hash: 0x9e37_79b9_7f4a_7c15,
    }));
    let barrier = Arc::new(std::sync::Barrier::new(threads));
    let t0_m = Instant::now();
    let mut m_handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let sm = Arc::clone(&shared_mutex);
        let b = Arc::clone(&barrier);
        m_handles.push(std::thread::spawn(move || {
            b.wait();
            for i in 0..ops_per_thread {
                let mut g = sm.lock().unwrap();
                g.counter = g.counter.wrapping_add(1);
                g.state_hash = g.state_hash.rotate_left(7) ^ ((tid as u64) << 32) ^ (i as u64);
            }
        }));
    }
    for h in m_handles {
        h.join().map_err(|_| anyhow!("mutex thread panicked"))?;
    }
    let mutex_elapsed_ms = t0_m.elapsed().as_secs_f64() * 1000.0;
    let mutex_mops_per_sec = (total_ops as f64 / 1_000_000.0) / (mutex_elapsed_ms / 1000.0);
    let mutex_ns_per_op = (mutex_elapsed_ms * 1_000_000.0) / total_ops as f64;
    let _ = shared_mutex.lock().unwrap().counter;

    // 2. Unaligned False-Sharing AtomicU64 array (8-byte stride on same 64B cache line)
    let false_slots = Arc::new((0..threads).map(|_| AtomicU64::new(0)).collect::<Vec<_>>());
    let b_fs = Arc::new(std::sync::Barrier::new(threads));
    let t0_fs = Instant::now();
    let mut fs_handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let slots = Arc::clone(&false_slots);
        let b = Arc::clone(&b_fs);
        fs_handles.push(std::thread::spawn(move || {
            pin_current_thread_to_core(tid % cpus);
            b.wait();
            for i in 0..ops_per_thread {
                slots[tid].fetch_add((i as u64) & 1 | 1, Ordering::Relaxed);
            }
        }));
    }
    for h in fs_handles {
        h.join().map_err(|_| anyhow!("false-sharing thread panicked"))?;
    }
    let false_sharing_elapsed_ms = t0_fs.elapsed().as_secs_f64() * 1000.0;
    let false_sharing_mops_per_sec =
        (total_ops as f64 / 1_000_000.0) / (false_sharing_elapsed_ms / 1000.0);
    let false_sharing_ns_per_op = (false_sharing_elapsed_ms * 1_000_000.0) / total_ops as f64;

    // 3. Thread-per-Core 64-byte Cache-Line Aligned Shards in shared contiguous memory (lock-free, CPU-pinned)
    #[repr(align(64))]
    struct ShardSlot(std::cell::UnsafeCell<AlignedShard>);
    unsafe impl Sync for ShardSlot {}

    let shared_shards: Arc<Vec<ShardSlot>> = Arc::new(
        (0..threads)
            .map(|_| {
                ShardSlot(std::cell::UnsafeCell::new(AlignedShard {
                    counter: 0,
                    state_hash: 0x9e37_79b9_7f4a_7c15,
                    _pad: [0u8; 48],
                }))
            })
            .collect(),
    );
    let b_tpc = Arc::new(std::sync::Barrier::new(threads));
    let t0_tpc = Instant::now();
    let mut tpc_handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let b = Arc::clone(&b_tpc);
        let shards = Arc::clone(&shared_shards);
        tpc_handles.push(std::thread::spawn(move || {
            pin_current_thread_to_core(tid % cpus);
            // SAFETY: each thread tid exclusively mutates only index tid
            let shard = unsafe { &mut *shards[tid].0.get() };
            b.wait();
            for i in 0..ops_per_thread {
                shard.counter = shard.counter.wrapping_add(1);
                shard.state_hash =
                    shard.state_hash.rotate_left(7) ^ ((tid as u64) << 32) ^ (i as u64);
                std::hint::black_box(shard.counter);
            }
            (shard.counter, shard.state_hash)
        }));
    }
    let mut sum_tpc = 0u64;
    for h in tpc_handles {
        let (c, _) = h.join().map_err(|_| anyhow!("tpc thread panicked"))?;
        sum_tpc += c;
    }
    assert_eq!(sum_tpc, total_ops as u64);
    let tpc_aligned_elapsed_ms = t0_tpc.elapsed().as_secs_f64() * 1000.0;
    let tpc_aligned_mops_per_sec =
        (total_ops as f64 / 1_000_000.0) / (tpc_aligned_elapsed_ms / 1000.0);
    let tpc_aligned_ns_per_op = (tpc_aligned_elapsed_ms * 1_000_000.0) / total_ops as f64;

    Ok(ConcurrencyBenchReport {
        threads,
        ops_per_thread,
        total_ops,
        mutex_elapsed_ms,
        mutex_mops_per_sec,
        mutex_ns_per_op,
        false_sharing_elapsed_ms,
        false_sharing_mops_per_sec,
        false_sharing_ns_per_op,
        tpc_aligned_elapsed_ms,
        tpc_aligned_mops_per_sec,
        tpc_aligned_ns_per_op,
        tpc_vs_mutex_speedup: tpc_aligned_mops_per_sec / mutex_mops_per_sec.max(0.001),
        tpc_vs_false_sharing_speedup: tpc_aligned_mops_per_sec
            / false_sharing_mops_per_sec.max(0.001),
    })
}

pub fn run_stage5() -> Result<Stage5Report> {
    let pku_probe = detect_pku_support();
    let mpk_hardware = if pku_probe.pku_available {
        Some(run_mpk_hardware_vault()?)
    } else {
        None
    };
    let mlock_zeroize = run_mlock_zeroize_validation()?;
    let thread_per_core = run_thread_per_core_bench()?;

    Ok(Stage5Report {
        pku_probe,
        mpk_hardware,
        mlock_zeroize,
        thread_per_core,
    })
}

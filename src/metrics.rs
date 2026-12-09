use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};
use std::fs;
use std::process::Command;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ProcMemStats {
    pub vm_rss_kb: u64,
    pub vm_hwm_kb: u64,
    pub vm_lck_kb: u64,
    pub open_fds: usize,
}

impl ProcMemStats {
    pub fn read() -> Self {
        let mut stats = Self::default();
        if let Ok(status) = fs::read_to_string("/proc/self/status") {
            for line in status.lines() {
                if let Some(rest) = line.strip_prefix("VmRSS:") {
                    stats.vm_rss_kb = parse_kb(rest);
                } else if let Some(rest) = line.strip_prefix("VmHWM:") {
                    stats.vm_hwm_kb = parse_kb(rest);
                } else if let Some(rest) = line.strip_prefix("VmLck:") {
                    stats.vm_lck_kb = parse_kb(rest);
                }
            }
        }
        if let Ok(entries) = fs::read_dir("/proc/self/fd") {
            stats.open_fds = entries.count();
        }
        stats
    }

    pub fn rss_mb(&self) -> f64 {
        self.vm_rss_kb as f64 / 1024.0
    }

    pub fn hwm_mb(&self) -> f64 {
        self.vm_hwm_kb as f64 / 1024.0
    }
}

fn parse_kb(s: &str) -> u64 {
    s.split_whitespace()
        .next()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0)
}

pub fn trim_allocator() {
    #[cfg(target_os = "linux")]
    unsafe {
        libc::malloc_trim(0);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SmapsRollup {
    pub rss_kb: u64,
    pub pss_kb: u64,
    pub pss_anon_kb: u64,
    pub pss_file_kb: u64,
    pub private_dirty_kb: u64,
    pub shared_clean_kb: u64,
}

impl SmapsRollup {
    pub fn read() -> Self {
        let mut s = Self::default();
        if let Ok(text) = fs::read_to_string("/proc/self/smaps_rollup") {
            for line in text.lines() {
                if let Some(rest) = line.strip_prefix("Rss:") {
                    s.rss_kb = parse_kb(rest);
                } else if let Some(rest) = line.strip_prefix("Pss:") {
                    s.pss_kb = parse_kb(rest);
                } else if let Some(rest) = line.strip_prefix("Pss_Anon:") {
                    s.pss_anon_kb = parse_kb(rest);
                } else if let Some(rest) = line.strip_prefix("Pss_File:") {
                    s.pss_file_kb = parse_kb(rest);
                } else if let Some(rest) = line.strip_prefix("Private_Dirty:") {
                    s.private_dirty_kb = parse_kb(rest);
                } else if let Some(rest) = line.strip_prefix("Shared_Clean:") {
                    s.shared_clean_kb = parse_kb(rest);
                }
            }
            return s;
        }
        let fallback = ProcMemStats::read();
        s.rss_kb = fallback.vm_rss_kb;
        s.pss_kb = fallback.vm_rss_kb;
        s
    }

    pub fn rss_mb(&self) -> f64 {
        self.rss_kb as f64 / 1024.0
    }

    pub fn pss_mb(&self) -> f64 {
        self.pss_kb as f64 / 1024.0
    }

    pub fn pss_file_mb(&self) -> f64 {
        self.pss_file_kb as f64 / 1024.0
    }

    pub fn pss_anon_mb(&self) -> f64 {
        self.pss_anon_kb as f64 / 1024.0
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LatencyStats {
    pub count: u64,
    pub min_us: u64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
    pub mean_us: f64,
}

pub struct LatencyRecorder {
    hist: Histogram<u64>,
}

impl LatencyRecorder {
    pub fn new() -> Self {
        Self {
            hist: Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)
                .expect("valid histogram bounds"),
        }
    }

    pub fn record_us(&mut self, us: u64) {
        let clamped = us.clamp(1, 60_000_000);
        let _ = self.hist.record(clamped);
    }

    pub fn merge(&mut self, other: &LatencyRecorder) {
        let _ = self.hist.add(&other.hist);
    }

    pub fn finish(&self) -> LatencyStats {
        if self.hist.is_empty() {
            return LatencyStats::default();
        }
        LatencyStats {
            count: self.hist.len(),
            min_us: self.hist.min(),
            p50_us: self.hist.value_at_quantile(0.50),
            p95_us: self.hist.value_at_quantile(0.95),
            p99_us: self.hist.value_at_quantile(0.99),
            max_us: self.hist.max(),
            mean_us: self.hist.mean(),
        }
    }
}

impl Default for LatencyRecorder {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnvInfo {
    pub uname: String,
    pub cpus: usize,
    pub cpu_model: String,
    pub mem_total: String,
    pub rustc_version: String,
    pub pku_flags: String,
    pub ulimit_nofile: String,
    pub ulimit_memlock: String,
}

pub fn collect_env_info() -> EnvInfo {
    let uname = run_cmd("uname", &["-a"]).unwrap_or_else(|| "unknown".into());
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let cpuinfo = fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    let cpu_model = cpuinfo
        .lines()
        .find(|l| l.starts_with("model name"))
        .and_then(|l| l.split(':').nth(1))
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|| "unknown".into());
    let flags_line = cpuinfo
        .lines()
        .find(|l| l.starts_with("flags"))
        .unwrap_or_default();
    let mut found_pku = Vec::new();
    for flag in flags_line.split_whitespace() {
        if flag == "pku" || flag == "ospke" {
            found_pku.push(flag);
        }
    }
    let pku_flags = if found_pku.is_empty() {
        "none (not exposed by CPU/hypervisor)".to_string()
    } else {
        found_pku.join(", ")
    };

    let meminfo = fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let mem_total = meminfo
        .lines()
        .find(|l| l.starts_with("MemTotal:"))
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|| "unknown".into());

    let rustc_version = run_cmd("rustc", &["--version"]).unwrap_or_else(|| "unknown".into());

    let (ulimit_nofile, ulimit_memlock) = get_rlimits();

    EnvInfo {
        uname,
        cpus,
        cpu_model,
        mem_total,
        rustc_version,
        pku_flags,
        ulimit_nofile,
        ulimit_memlock,
    }
}

fn run_cmd(bin: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(bin).args(args).output().ok()?;
    if out.status.success() {
        Some(String::from_utf8_lossy(&out.stdout).trim().to_string())
    } else {
        None
    }
}

#[cfg(target_os = "linux")]
fn get_rlimits() -> (String, String) {
    let mut r_nofile = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    let mut r_memlock = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    unsafe {
        libc::getrlimit(libc::RLIMIT_NOFILE, &mut r_nofile);
        libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut r_memlock);
    }
    (
        format!("soft={} hard={}", r_nofile.rlim_cur, r_nofile.rlim_max),
        format!("soft={} hard={}", r_memlock.rlim_cur, r_memlock.rlim_max),
    )
}

#[cfg(not(target_os = "linux"))]
fn get_rlimits() -> (String, String) {
    ("unknown".into(), "unknown".into())
}

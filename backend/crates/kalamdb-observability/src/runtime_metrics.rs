use std::{
    sync::{Mutex, OnceLock},
    time::Instant,
};

use sysinfo::{MemoryRefreshKind, ProcessRefreshKind, ProcessesToUpdate, RefreshKind, System};

use crate::allocator_metrics::{collect_allocator_metrics, AllocatorMetrics};

/// Reusable System instance to avoid repeated allocation/deallocation.
/// sysinfo docs explicitly recommend reusing the same System instance.
/// Creating System::new_all() every 30s causes severe heap fragmentation
/// that jemalloc retains across arenas (~600MB+ over hours).
pub static SHARED_SYSTEM: Mutex<Option<System>> = Mutex::new(None);

/// Snapshot of runtime/system metrics gathered from sysinfo.
#[derive(Debug, Clone)]
pub struct RuntimeMetrics {
    pub uptime_seconds: u64,
    pub uptime_human: String,
    pub memory_bytes: Option<u64>,
    pub memory_mb: Option<u64>,
    pub memory_usage_source: &'static str,
    pub memory_rss_bytes: Option<u64>,
    pub memory_rss_mb: Option<u64>,
    pub memory_virtual_bytes: Option<u64>,
    pub memory_virtual_mb: Option<u64>,
    pub memory_rss_gap_bytes: Option<u64>,
    pub memory_rss_gap_mb: Option<u64>,
    pub memory_physical_footprint_bytes: Option<u64>,
    pub memory_physical_footprint_mb: Option<u64>,
    pub memory_linux_rollup_rss_bytes: Option<u64>,
    pub memory_linux_rollup_rss_mb: Option<u64>,
    pub memory_linux_pss_bytes: Option<u64>,
    pub memory_linux_pss_mb: Option<u64>,
    pub memory_linux_anonymous_bytes: Option<u64>,
    pub memory_linux_anonymous_mb: Option<u64>,
    pub memory_linux_private_clean_bytes: Option<u64>,
    pub memory_linux_private_clean_mb: Option<u64>,
    pub memory_linux_private_dirty_bytes: Option<u64>,
    pub memory_linux_private_dirty_mb: Option<u64>,
    pub memory_linux_shared_clean_bytes: Option<u64>,
    pub memory_linux_shared_clean_mb: Option<u64>,
    pub memory_linux_shared_dirty_bytes: Option<u64>,
    pub memory_linux_shared_dirty_mb: Option<u64>,
    pub cpu_usage_percent: Option<f32>,
    pub system_total_memory_mb: u64,
    pub system_used_memory_mb: u64,
    pub thread_count: Option<usize>,
    pub pid: Option<u32>,
    pub allocator_metrics: Option<AllocatorMetrics>,
}

impl RuntimeMetrics {
    /// Render as key/value pairs for system.stats.
    pub fn as_pairs(&self) -> Vec<(String, String)> {
        let mut pairs = Vec::new();

        pairs.push(("server_uptime_seconds".to_string(), self.uptime_seconds.to_string()));
        pairs.push(("server_uptime_human".to_string(), self.uptime_human.clone()));

        if let Some(bytes) = self.memory_bytes {
            pairs.push(("memory_usage_bytes".to_string(), bytes.to_string()));
        }
        if let Some(mb) = self.memory_mb {
            pairs.push(("memory_usage_mb".to_string(), mb.to_string()));
        }
        pairs.push(("memory_usage_source".to_string(), self.memory_usage_source.to_string()));
        if let Some(bytes) = self.memory_rss_bytes {
            pairs.push(("memory_rss_bytes".to_string(), bytes.to_string()));
        }
        if let Some(mb) = self.memory_rss_mb {
            pairs.push(("memory_rss_mb".to_string(), mb.to_string()));
        }
        if let Some(bytes) = self.memory_virtual_bytes {
            pairs.push(("memory_virtual_bytes".to_string(), bytes.to_string()));
        }
        if let Some(mb) = self.memory_virtual_mb {
            pairs.push(("memory_virtual_mb".to_string(), mb.to_string()));
        }
        if let Some(bytes) = self.memory_rss_gap_bytes {
            pairs.push(("memory_rss_gap_bytes".to_string(), bytes.to_string()));
        }
        if let Some(mb) = self.memory_rss_gap_mb {
            pairs.push(("memory_rss_gap_mb".to_string(), mb.to_string()));
        }
        if let Some(bytes) = self.memory_physical_footprint_bytes {
            pairs.push(("memory_physical_footprint_bytes".to_string(), bytes.to_string()));
        }
        if let Some(mb) = self.memory_physical_footprint_mb {
            pairs.push(("memory_physical_footprint_mb".to_string(), mb.to_string()));
        }
        push_optional_pair(
            &mut pairs,
            "memory_linux_rollup_rss_bytes",
            self.memory_linux_rollup_rss_bytes,
        );
        push_optional_pair(
            &mut pairs,
            "memory_linux_rollup_rss_mb",
            self.memory_linux_rollup_rss_mb,
        );
        push_optional_pair(&mut pairs, "memory_linux_pss_bytes", self.memory_linux_pss_bytes);
        push_optional_pair(&mut pairs, "memory_linux_pss_mb", self.memory_linux_pss_mb);
        push_optional_pair(
            &mut pairs,
            "memory_linux_anonymous_bytes",
            self.memory_linux_anonymous_bytes,
        );
        push_optional_pair(&mut pairs, "memory_linux_anonymous_mb", self.memory_linux_anonymous_mb);
        push_optional_pair(
            &mut pairs,
            "memory_linux_private_clean_bytes",
            self.memory_linux_private_clean_bytes,
        );
        push_optional_pair(
            &mut pairs,
            "memory_linux_private_clean_mb",
            self.memory_linux_private_clean_mb,
        );
        push_optional_pair(
            &mut pairs,
            "memory_linux_private_dirty_bytes",
            self.memory_linux_private_dirty_bytes,
        );
        push_optional_pair(
            &mut pairs,
            "memory_linux_private_dirty_mb",
            self.memory_linux_private_dirty_mb,
        );
        push_optional_pair(
            &mut pairs,
            "memory_linux_shared_clean_bytes",
            self.memory_linux_shared_clean_bytes,
        );
        push_optional_pair(
            &mut pairs,
            "memory_linux_shared_clean_mb",
            self.memory_linux_shared_clean_mb,
        );
        push_optional_pair(
            &mut pairs,
            "memory_linux_shared_dirty_bytes",
            self.memory_linux_shared_dirty_bytes,
        );
        push_optional_pair(
            &mut pairs,
            "memory_linux_shared_dirty_mb",
            self.memory_linux_shared_dirty_mb,
        );
        if let Some(cpu) = self.cpu_usage_percent {
            pairs.push(("cpu_usage_percent".to_string(), format!("{:.2}", cpu)));
        }

        pairs.push(("system_total_memory_mb".to_string(), self.system_total_memory_mb.to_string()));
        pairs.push(("system_used_memory_mb".to_string(), self.system_used_memory_mb.to_string()));

        if let Some(t) = self.thread_count {
            pairs.push(("thread_count".to_string(), t.to_string()));
        }

        if let Some(pid) = self.pid {
            pairs.push(("pid".to_string(), pid.to_string()));
        }

        if let Some(allocator_metrics) = &self.allocator_metrics {
            pairs.extend(allocator_metrics.as_pairs());
        }

        pairs
    }

    /// Render a concise log line for the console.
    pub fn to_log_string(&self) -> String {
        format!(
            "uptime={} mem={}MB source={} rss={}MB gap={}MB used={}MB cpu={} pid={} threads={} \
             sys_mem={}MB/{}MB",
            self.uptime_human,
            self.memory_mb.unwrap_or(0),
            self.memory_usage_source,
            self.memory_rss_mb.unwrap_or(0),
            self.memory_rss_gap_mb.unwrap_or(0),
            self.system_used_memory_mb,
            self.cpu_usage_percent
                .map(|v| format!("{:.2}%", v))
                .unwrap_or_else(|| "N/A".to_string()),
            self.pid.map(|p| p.to_string()).unwrap_or_else(|| "N/A".to_string()),
            self.thread_count.map(|t| t.to_string()).unwrap_or_else(|| "N/A".to_string()),
            self.system_used_memory_mb,
            self.system_total_memory_mb,
        )
    }
}

/// Collect runtime metrics from sysinfo using the server start time for uptime.
///
/// Reuses a shared System instance to avoid heap fragmentation from repeated
/// System::new_all() calls. Only refreshes the current process and memory info.
pub fn collect_runtime_metrics(start_time: Instant) -> RuntimeMetrics {
    let uptime_seconds = start_time.elapsed().as_secs();
    let days = uptime_seconds / 86400;
    let hours = (uptime_seconds % 86400) / 3600;
    let minutes = (uptime_seconds % 3600) / 60;
    let uptime_human = if days > 0 {
        format!("{}d {}h {}m", days, hours, minutes)
    } else if hours > 0 {
        format!("{}h {}m", hours, minutes)
    } else {
        format!("{}m", minutes)
    };

    let mut guard = SHARED_SYSTEM.lock().unwrap_or_else(|e| e.into_inner());
    if guard.is_none() {
        *guard = System::new_with_specifics(
            RefreshKind::nothing().with_memory(MemoryRefreshKind::everything()),
        )
        .ok();
    }
    let Some(sys) = guard.as_mut() else {
        return RuntimeMetrics {
            uptime_seconds,
            uptime_human,
            memory_bytes: None,
            memory_mb: None,
            memory_usage_source: "rss",
            memory_rss_bytes: None,
            memory_rss_mb: None,
            memory_virtual_bytes: None,
            memory_virtual_mb: None,
            memory_rss_gap_bytes: None,
            memory_rss_gap_mb: None,
            memory_physical_footprint_bytes: None,
            memory_physical_footprint_mb: None,
            memory_linux_rollup_rss_bytes: None,
            memory_linux_rollup_rss_mb: None,
            memory_linux_pss_bytes: None,
            memory_linux_pss_mb: None,
            memory_linux_anonymous_bytes: None,
            memory_linux_anonymous_mb: None,
            memory_linux_private_clean_bytes: None,
            memory_linux_private_clean_mb: None,
            memory_linux_private_dirty_bytes: None,
            memory_linux_private_dirty_mb: None,
            memory_linux_shared_clean_bytes: None,
            memory_linux_shared_clean_mb: None,
            memory_linux_shared_dirty_bytes: None,
            memory_linux_shared_dirty_mb: None,
            cpu_usage_percent: None,
            system_total_memory_mb: 0,
            system_used_memory_mb: 0,
            thread_count: None,
            pid: None,
            allocator_metrics: collect_allocator_metrics(),
        };
    };

    // Only refresh this process's memory and CPU. `ProcessRefreshKind::nothing()`
    // still walks `/proc/<pid>/task` because sysinfo treats tasks as processes.
    // Thread count is read separately below, and leaving tasks on retains a
    // task-id set on the reused `System` and allocates a path per thread every scrape.
    let process_refresh = ProcessRefreshKind::nothing().with_memory().with_cpu().without_tasks();
    if let Ok(pid) = sysinfo::get_current_pid() {
        sys.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), false, process_refresh);
    }
    sys.refresh_memory_specifics(MemoryRefreshKind::everything());

    let mut memory_bytes = None;
    let mut memory_mb = None;
    let mut memory_rss_bytes = None;
    let mut memory_rss_mb = None;
    let mut memory_virtual_bytes = None;
    let mut memory_virtual_mb = None;
    let mut memory_rss_gap_bytes = None;
    let mut memory_rss_gap_mb = None;
    #[cfg_attr(not(target_os = "macos"), allow(unused_mut))]
    let mut memory_physical_footprint_bytes = None;
    #[cfg_attr(not(target_os = "macos"), allow(unused_mut))]
    let mut memory_physical_footprint_mb = None;
    let mut linux_memory_breakdown = None;
    let mut memory_usage_source = "rss";
    let mut cpu_usage_percent = None;
    #[allow(unused_mut)]
    let mut thread_count = None;
    let mut pid_num = None;

    if let Ok(pid) = sysinfo::get_current_pid() {
        if let Some(proc) = sys.process(pid) {
            pid_num = Some(proc.pid().as_u32());
            let rss_bytes = proc.memory();
            let virtual_bytes = proc.virtual_memory();
            memory_rss_bytes = Some(rss_bytes);
            memory_rss_mb = Some(rss_bytes / 1024 / 1024);
            memory_virtual_bytes = Some(virtual_bytes);
            memory_virtual_mb = Some(virtual_bytes / 1024 / 1024);

            #[cfg(target_os = "macos")]
            {
                memory_physical_footprint_bytes = current_process_physical_footprint_bytes(pid_num);
                memory_physical_footprint_mb =
                    memory_physical_footprint_bytes.map(|bytes| bytes / 1024 / 1024);
            }

            linux_memory_breakdown = current_linux_memory_breakdown_bytes();

            if let Some(footprint_bytes) = memory_physical_footprint_bytes {
                memory_usage_source = "physical_footprint";
                memory_bytes = Some(footprint_bytes);
                memory_mb = Some(footprint_bytes / 1024 / 1024);
            } else {
                memory_bytes = Some(rss_bytes);
                memory_mb = Some(rss_bytes / 1024 / 1024);
            }

            if let (Some(primary_bytes), Some(rss_bytes)) = (memory_bytes, memory_rss_bytes) {
                let gap_bytes = rss_bytes.saturating_sub(primary_bytes);
                memory_rss_gap_bytes = Some(gap_bytes);
                memory_rss_gap_mb = Some(gap_bytes / 1024 / 1024);
            }

            cpu_usage_percent = Some(proc.cpu_usage());
            #[cfg(unix)]
            {
                if let Ok(entries) = std::fs::read_dir("/proc/self/task") {
                    thread_count = Some(entries.count());
                }
            }
        }
    }

    let system_total_memory_mb = sys.total_memory() / 1024 / 1024;
    let system_used_memory_mb = sys.used_memory() / 1024 / 1024;

    let memory_linux_rollup_rss_bytes = linux_memory_breakdown.as_ref().and_then(|b| b.rss_bytes);
    let memory_linux_pss_bytes = linux_memory_breakdown.as_ref().and_then(|b| b.pss_bytes);
    let memory_linux_anonymous_bytes =
        linux_memory_breakdown.as_ref().and_then(|b| b.anonymous_bytes);
    let memory_linux_private_clean_bytes =
        linux_memory_breakdown.as_ref().and_then(|b| b.private_clean_bytes);
    let memory_linux_private_dirty_bytes =
        linux_memory_breakdown.as_ref().and_then(|b| b.private_dirty_bytes);
    let memory_linux_shared_clean_bytes =
        linux_memory_breakdown.as_ref().and_then(|b| b.shared_clean_bytes);
    let memory_linux_shared_dirty_bytes =
        linux_memory_breakdown.as_ref().and_then(|b| b.shared_dirty_bytes);

    RuntimeMetrics {
        uptime_seconds,
        uptime_human,
        memory_bytes,
        memory_mb,
        memory_usage_source,
        memory_rss_bytes,
        memory_rss_mb,
        memory_virtual_bytes,
        memory_virtual_mb,
        memory_rss_gap_bytes,
        memory_rss_gap_mb,
        memory_physical_footprint_bytes,
        memory_physical_footprint_mb,
        memory_linux_rollup_rss_bytes,
        memory_linux_rollup_rss_mb: memory_linux_rollup_rss_bytes.map(bytes_to_mb),
        memory_linux_pss_bytes,
        memory_linux_pss_mb: memory_linux_pss_bytes.map(bytes_to_mb),
        memory_linux_anonymous_bytes,
        memory_linux_anonymous_mb: memory_linux_anonymous_bytes.map(bytes_to_mb),
        memory_linux_private_clean_bytes,
        memory_linux_private_clean_mb: memory_linux_private_clean_bytes.map(bytes_to_mb),
        memory_linux_private_dirty_bytes,
        memory_linux_private_dirty_mb: memory_linux_private_dirty_bytes.map(bytes_to_mb),
        memory_linux_shared_clean_bytes,
        memory_linux_shared_clean_mb: memory_linux_shared_clean_bytes.map(bytes_to_mb),
        memory_linux_shared_dirty_bytes,
        memory_linux_shared_dirty_mb: memory_linux_shared_dirty_bytes.map(bytes_to_mb),
        cpu_usage_percent,
        system_total_memory_mb,
        system_used_memory_mb,
        thread_count,
        pid: pid_num,
        allocator_metrics: collect_allocator_metrics(),
    }
}

fn push_optional_pair(pairs: &mut Vec<(String, String)>, name: &str, value: Option<u64>) {
    if let Some(value) = value {
        pairs.push((name.to_string(), value.to_string()));
    }
}

fn bytes_to_mb(bytes: u64) -> u64 {
    bytes / 1024 / 1024
}

#[derive(Debug, Default)]
struct LinuxMemoryBreakdown {
    rss_bytes: Option<u64>,
    pss_bytes: Option<u64>,
    anonymous_bytes: Option<u64>,
    private_clean_bytes: Option<u64>,
    private_dirty_bytes: Option<u64>,
    shared_clean_bytes: Option<u64>,
    shared_dirty_bytes: Option<u64>,
}

#[cfg(target_os = "linux")]
fn current_linux_memory_breakdown_bytes() -> Option<LinuxMemoryBreakdown> {
    let contents = std::fs::read_to_string("/proc/self/smaps_rollup").ok()?;
    let mut breakdown = LinuxMemoryBreakdown::default();

    for line in contents.lines() {
        if breakdown.rss_bytes.is_none() {
            breakdown.rss_bytes = parse_smaps_kb_line(line, "Rss:");
        }
        if breakdown.pss_bytes.is_none() {
            breakdown.pss_bytes = parse_smaps_kb_line(line, "Pss:");
        }
        if breakdown.anonymous_bytes.is_none() {
            breakdown.anonymous_bytes = parse_smaps_kb_line(line, "Anonymous:");
        }
        if breakdown.private_clean_bytes.is_none() {
            breakdown.private_clean_bytes = parse_smaps_kb_line(line, "Private_Clean:");
        }
        if breakdown.private_dirty_bytes.is_none() {
            breakdown.private_dirty_bytes = parse_smaps_kb_line(line, "Private_Dirty:");
        }
        if breakdown.shared_clean_bytes.is_none() {
            breakdown.shared_clean_bytes = parse_smaps_kb_line(line, "Shared_Clean:");
        }
        if breakdown.shared_dirty_bytes.is_none() {
            breakdown.shared_dirty_bytes = parse_smaps_kb_line(line, "Shared_Dirty:");
        }
    }

    Some(breakdown)
}

#[cfg(not(target_os = "linux"))]
fn current_linux_memory_breakdown_bytes() -> Option<LinuxMemoryBreakdown> {
    None
}

#[cfg(target_os = "linux")]
fn parse_smaps_kb_line(line: &str, key: &str) -> Option<u64> {
    let value = line.strip_prefix(key)?.trim();
    let kilobytes = value.strip_suffix("kB")?.trim().parse::<u64>().ok()?;
    Some(kilobytes * 1024)
}

#[cfg(target_os = "macos")]
pub(crate) fn current_process_physical_footprint_bytes(pid: Option<u32>) -> Option<u64> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage_info_v4>::zeroed();
    let pid = i32::try_from(pid?).ok()?;

    let result = unsafe {
        libc::proc_pid_rusage(
            pid,
            libc::RUSAGE_INFO_V4,
            usage.as_mut_ptr() as *mut libc::rusage_info_t,
        )
    };

    if result < 0 {
        return None;
    }

    let usage = unsafe { usage.assume_init() };
    Some(usage.ri_phys_footprint)
}

#[cfg(not(target_os = "macos"))]
#[expect(dead_code)] // macOS-only helper; stub keeps the call sites compiling elsewhere.
pub(crate) fn current_process_physical_footprint_bytes(_pid: Option<u32>) -> Option<u64> {
    None
}

// Package version is stable across commits. Commit identity is installed by the
// server binary so a new git hash does not invalidate this crate.
pub const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Clone, Copy)]
pub struct BuildStamp {
    pub date: &'static str,
    pub branch: &'static str,
    pub commit: &'static str,
}

static BUILD_STAMP: OnceLock<BuildStamp> = OnceLock::new();

pub fn install_build_stamp(stamp: BuildStamp) {
    let _ = BUILD_STAMP.set(stamp);
}

pub fn build_date() -> &'static str {
    BUILD_STAMP.get().map(|stamp| stamp.date).unwrap_or("unknown")
}

pub fn git_branch() -> &'static str {
    BUILD_STAMP.get().map(|stamp| stamp.branch).unwrap_or("unknown")
}

pub fn git_commit_hash() -> &'static str {
    BUILD_STAMP.get().map(|stamp| stamp.commit).unwrap_or("unknown")
}

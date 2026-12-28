use sysinfo::{MemoryRefreshKind, Pid, ProcessRefreshKind, ProcessesToUpdate, RefreshKind, System};

/// Samples RSS memory of a benchmark-managed KalamDB server process identified via env vars.
pub struct ManagedServerMemoryTracker {
    pid: Pid,
    system: System,
}

impl ManagedServerMemoryTracker {
    pub fn from_env() -> Option<Self> {
        if std::env::var("KALAMDB_BENCH_MANAGED_SERVER").ok().as_deref() != Some("1") {
            return None;
        }

        let pid = std::env::var("KALAMDB_BENCH_SERVER_PID")
            .ok()
            .and_then(|value| value.parse::<u32>().ok())?;

        Some(Self {
            pid: Pid::from_u32(pid),
            system: System::new_with_specifics(
                RefreshKind::nothing().with_memory(MemoryRefreshKind::everything()),
            )
            .ok()?,
        })
    }

    pub fn sample_rss_bytes(&mut self) -> Option<u64> {
        let process_refresh = ProcessRefreshKind::nothing().with_memory();
        self.system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[self.pid]),
            false,
            process_refresh,
        );
        self.system.process(self.pid).map(|process| process.memory())
    }
}

//! Process and host readings under Micrometer's names and units.

use crate::prometheus::{labeled_header, labeled_sample};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static STARTED: OnceLock<(Instant, SystemTime)> = OnceLock::new();
static APPLICATION_STARTED: OnceLock<Duration> = OnceLock::new();
static APPLICATION_READY: OnceLock<Duration> = OnceLock::new();

/// Called first in `main`; a library embedder starts the clock on first use.
pub fn mark_process_start() {
    started();
}

fn started() -> (Instant, SystemTime) {
    *STARTED.get_or_init(|| (Instant::now(), SystemTime::now()))
}

/// State and listeners exist, but nothing is served yet.
pub(crate) fn mark_application_started() {
    let _ = APPLICATION_STARTED.set(started().0.elapsed());
}

/// Both listeners are about to accept.
pub(crate) fn mark_application_ready() {
    let _ = APPLICATION_READY.set(started().0.elapsed());
}

/// Cumulative CPU nanoseconds at one instant.
#[derive(Clone, Copy)]
struct CpuSample {
    at: Instant,
    process: u64,
    system: Option<SystemCpu>,
}

#[derive(Clone, Copy)]
struct SystemCpu {
    busy: u64,
    total: u64,
}

struct CpuLoad {
    last: CpuSample,
    process: f64,
    system: Option<f64>,
}

static CPU: Mutex<Option<CpuLoad>> = Mutex::new(None);
/// Two scrapers close together share one reading instead of a noisy delta.
const MINIMUM_CPU_WINDOW: Duration = Duration::from_millis(100);

fn fraction(part: f64, whole: f64) -> f64 {
    if whole > 0.0 {
        (part / whole).clamp(0.0, 1.0)
    } else {
        0.0
    }
}

/// Load since the previous scrape. The first one covers the process lifetime.
fn cpu_load(now: CpuSample, cpus: f64) -> (f64, Option<f64>) {
    let mut state = CPU.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(load) = &*state
        && now.at.duration_since(load.last.at) < MINIMUM_CPU_WINDOW
    {
        return (load.process, load.system);
    }
    let (since, process, system) = match &*state {
        Some(load) => (load.last.at, load.last.process, load.last.system),
        None => (started().0, 0, None),
    };
    let wall = now.at.duration_since(since).as_nanos() as f64;
    let process = fraction(now.process.saturating_sub(process) as f64, wall * cpus);
    let system = now.system.map(|current| {
        let previous = system.unwrap_or(SystemCpu { busy: 0, total: 0 });
        fraction(
            current.busy.saturating_sub(previous.busy) as f64,
            current.total.saturating_sub(previous.total) as f64,
        )
    });
    *state = Some(CpuLoad {
        last: now,
        process,
        system,
    });
    (process, system)
}

#[cfg(unix)]
mod os {
    use super::{SystemCpu, started};

    pub(super) fn process_cpu_nanos() -> Option<u64> {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
        // SAFETY: the pointer is valid for one `rusage`, which the call fills.
        let usage = unsafe {
            if libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) != 0 {
                return None;
            }
            usage.assume_init()
        };
        let nanos = |time: libc::timeval| {
            u64::try_from(time.tv_sec).unwrap_or(0) * 1_000_000_000
                + u64::try_from(time.tv_usec).unwrap_or(0) * 1_000
        };
        Some(nanos(usage.ru_utime) + nanos(usage.ru_stime))
    }

    pub(super) fn max_files() -> Option<u64> {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: the pointer is valid for one `rlimit`.
        let status = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) };
        #[allow(clippy::useless_conversion)]
        (status == 0).then(|| u64::from(limit.rlim_cur))
    }

    pub(super) fn open_files() -> Option<usize> {
        let directory = if cfg!(target_os = "linux") {
            "/proc/self/fd"
        } else {
            "/dev/fd"
        };
        // Reading the directory holds one descriptor of its own.
        Some(std::fs::read_dir(directory).ok()?.count().saturating_sub(1))
    }

    pub(super) fn load_average() -> Option<f64> {
        let mut average = [0.0f64];
        // SAFETY: the buffer holds the one sample requested.
        (unsafe { libc::getloadavg(average.as_mut_ptr(), 1) } == 1).then_some(average[0])
    }

    /// Total and usable bytes of the file system holding the working directory.
    pub(super) fn disk() -> Option<(u64, u64)> {
        let mut stat = std::mem::MaybeUninit::<libc::statvfs>::zeroed();
        // SAFETY: the path is NUL-terminated and the pointer valid for one `statvfs`.
        let stat = unsafe {
            if libc::statvfs(c".".as_ptr(), stat.as_mut_ptr()) != 0 {
                return None;
            }
            stat.assume_init()
        };
        #[allow(clippy::useless_conversion, clippy::unnecessary_cast)]
        Some((
            stat.f_blocks as u64 * stat.f_frsize as u64,
            stat.f_bavail as u64 * stat.f_frsize as u64,
        ))
    }

    #[cfg(target_os = "linux")]
    fn affinity() -> f64 {
        // SAFETY: `set` is a plain bit set filled by the call for this thread.
        let count = unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            let size = std::mem::size_of::<libc::cpu_set_t>();
            if libc::sched_getaffinity(0, size, &mut set) == 0 {
                libc::CPU_COUNT(&set)
            } else {
                0
            }
        };
        f64::from(count.max(1))
    }

    /// `cpu.max` is "QUOTA PERIOD", or "max PERIOD" without a limit.
    #[cfg(any(test, target_os = "linux"))]
    pub(super) fn parse_quota(text: &str) -> Option<f64> {
        let (quota, period) = text.trim().split_once(' ')?;
        let (quota, period) = (quota.parse::<f64>().ok()?, period.parse::<f64>().ok()?);
        (quota > 0.0 && period > 0.0).then_some(quota / period)
    }

    // ponytail: cgroup v2 only. A v1 quota reads as the unrestricted CPU set.
    #[cfg(target_os = "linux")]
    fn quota() -> Option<f64> {
        parse_quota(&std::fs::read_to_string("/sys/fs/cgroup/cpu.max").ok()?)
    }

    /// CPUs this process may use, fractional under a container quota.
    pub(super) fn cpus() -> f64 {
        #[cfg(target_os = "linux")]
        return quota().map_or_else(affinity, |quota| quota.min(affinity()));
        #[cfg(not(target_os = "linux"))]
        std::thread::available_parallelism().map_or(1.0, |count| count.get() as f64)
    }

    /// `/proc/stat` first line: user nice system idle iowait irq softirq steal.
    #[cfg(any(test, target_os = "linux"))]
    pub(super) fn parse_host_cpu(text: &str) -> Option<SystemCpu> {
        let mut fields = text.lines().next()?.split_whitespace();
        (fields.next() == Some("cpu")).then_some(())?;
        let ticks: Vec<u64> = fields
            .take(8)
            .map_while(|field| field.parse().ok())
            .collect();
        let total = ticks.iter().sum::<u64>();
        let idle = ticks.get(3)? + ticks.get(4).unwrap_or(&0);
        Some(SystemCpu {
            busy: total - idle,
            total,
        })
    }

    /// The container's own load under a quota, like the JVM, else the host's.
    pub(super) fn system_cpu(_cpus: f64) -> Option<SystemCpu> {
        #[cfg(target_os = "linux")]
        {
            if quota().is_some()
                && let Ok(stat) = std::fs::read_to_string("/sys/fs/cgroup/cpu.stat")
                && let Some(busy) = stat
                    .lines()
                    .find_map(|line| line.strip_prefix("usage_usec ")?.parse::<u64>().ok())
            {
                return Some(SystemCpu {
                    busy,
                    total: (started().0.elapsed().as_micros() as f64 * _cpus) as u64,
                });
            }
            parse_host_cpu(&std::fs::read_to_string("/proc/stat").ok()?)
        }
        // Linux is the only deployment target; elsewhere the family is absent.
        #[cfg(not(target_os = "linux"))]
        {
            let _ = started;
            None
        }
    }
}

#[cfg(not(unix))]
mod os {
    use super::SystemCpu;
    pub(super) fn process_cpu_nanos() -> Option<u64> {
        None
    }
    pub(super) fn max_files() -> Option<u64> {
        None
    }
    pub(super) fn open_files() -> Option<usize> {
        None
    }
    pub(super) fn load_average() -> Option<f64> {
        None
    }
    pub(super) fn disk() -> Option<(u64, u64)> {
        None
    }
    pub(super) fn cpus() -> f64 {
        std::thread::available_parallelism().map_or(1.0, |count| count.get() as f64)
    }
    pub(super) fn system_cpu(_cpus: f64) -> Option<SystemCpu> {
        None
    }
}

fn single(
    output: &mut String,
    name: &str,
    help: &str,
    kind: &str,
    value: Option<impl std::fmt::Display>,
) {
    // A reading the system refuses stays absent; zero would be a false value.
    if let Some(value) = value {
        labeled_header(output, name, help, kind);
        labeled_sample(output, name, &[], value);
    }
}

pub(crate) fn render(output: &mut String) {
    let (start, start_time) = started();
    let since_epoch = start_time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let cpus = os::cpus();
    let process = os::process_cpu_nanos();
    let load = process.map(|process| {
        let sample = CpuSample {
            at: Instant::now(),
            process,
            system: os::system_cpu(cpus),
        };
        cpu_load(sample, cpus)
    });
    for (name, help, value) in [
        (
            "process_uptime_seconds",
            "Time since the process started.",
            Some(start.elapsed().as_secs_f64()),
        ),
        (
            "process_start_time_seconds",
            "Process start time since the Unix epoch.",
            Some(since_epoch.as_secs_f64()),
        ),
        (
            "process_cpu_usage",
            "Process CPU use since the last scrape, as a fraction of the CPUs available.",
            load.map(|(process, _)| process),
        ),
        (
            "system_cpu_usage",
            "CPU use of the container under a quota, otherwise of the host.",
            load.and_then(|(_, system)| system),
        ),
        (
            "system_cpu_count",
            "CPUs available to the process, rounded up.",
            Some(cpus.ceil()),
        ),
        (
            "system_load_average_1m",
            "Runnable tasks averaged over one minute.",
            os::load_average(),
        ),
    ] {
        single(output, name, help, "gauge", value);
    }
    single(
        output,
        "process_cpu_time_ns_total",
        "CPU time used by the process.",
        "counter",
        process,
    );
    single(
        output,
        "process_files_open_files",
        "Open file descriptors.",
        "gauge",
        os::open_files(),
    );
    single(
        output,
        "process_files_max_files",
        "File descriptor limit.",
        "gauge",
        os::max_files(),
    );
    if let (Some((total, free)), Ok(directory)) = (os::disk(), std::env::current_dir()) {
        let path = format!("{}/.", directory.display());
        for (name, help, value) in [
            (
                "disk_total_bytes",
                "Size of the working file system.",
                total,
            ),
            (
                "disk_free_bytes",
                "Usable space of the working file system.",
                free,
            ),
        ] {
            labeled_header(output, name, help, "gauge");
            labeled_sample(output, name, &[("path", path.as_str())], value);
        }
    }
    for (name, help, value) in [
        (
            "application_started_time_seconds",
            "Time from process start to initialized state and listeners.",
            &APPLICATION_STARTED,
        ),
        (
            "application_ready_time_seconds",
            "Time from process start to accepting requests.",
            &APPLICATION_READY,
        ),
    ] {
        if let Some(value) = value.get() {
            labeled_header(output, name, help, "gauge");
            let labels = [("main_application_class", "nanofaas_control_plane")];
            labeled_sample(output, name, &labels, value.as_secs_f64());
        }
    }
    // The family's documented value for a runtime without a usable collector.
    let name = "nanofaas_gc_metrics_source";
    labeled_header(output, name, "Where collector readings come from.", "gauge");
    labeled_sample(output, name, &[("source", "unavailable")], 1);
    let name = "logback_events_total";
    labeled_header(output, name, "Log events written, by level.", "counter");
    for (level, count) in nanofaas_core_api::log_events::counts() {
        labeled_sample(output, name, &[("level", level)], count);
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn quota_and_host_ticks_follow_their_kernel_formats() {
        assert_eq!(os::parse_quota("150000 100000\n"), Some(1.5));
        assert_eq!(os::parse_quota("max 100000\n"), None);
        assert_eq!(os::parse_quota(""), None);
        let host = os::parse_host_cpu("cpu  10 5 15 60 10 0 0 0 7 7\ncpu0 1 1\n").unwrap();
        assert_eq!((host.busy, host.total), (30, 100));
        assert!(os::parse_host_cpu("intr 5").is_none());
    }

    #[test]
    fn load_is_bounded_and_never_divides_by_zero() {
        assert_eq!(fraction(5.0, 0.0), 0.0);
        assert_eq!(fraction(5.0, 10.0), 0.5);
        assert_eq!(fraction(11.0, 10.0), 1.0);
    }
}

use std::{
    collections::BTreeSet, fs::OpenOptions, io::Read, os::unix::fs::OpenOptionsExt, path::Path,
    sync::Arc, time::Duration,
};
use tokio::sync::Semaphore;

pub(super) struct HostSnapshot {
    pub cpu_busy_seconds: f64,
    pub logical_cpus: usize,
    pub memory_total: u64,
    pub memory_available: u64,
}

#[cfg(target_os = "linux")]
impl HostSnapshot {
    pub(super) fn append(&self, body: &mut String) -> Result<(), ()> {
        use std::{
            fmt::Write,
            time::{SystemTime, UNIX_EPOCH},
        };
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| ())?
            .as_secs_f64();
        for (name, kind, help, value) in [
            (
                "cpu_busy_seconds_total",
                "counter",
                "Host user, nice, system, IRQ and softIRQ CPU seconds since kernel boot.",
                self.cpu_busy_seconds,
            ),
            (
                "logical_cpus",
                "gauge",
                "Online host logical CPU count.",
                self.logical_cpus as f64,
            ),
            (
                "snapshot_timestamp_seconds",
                "gauge",
                "Unix timestamp after successful host source reads; not a transactional snapshot.",
                timestamp,
            ),
        ] {
            let _ = writeln!(body, "# HELP dispatch_worker_host_{name} {help}\n# TYPE dispatch_worker_host_{name} {kind}\ndispatch_worker_host_{name} {value}");
        }
        body.push_str("# HELP dispatch_worker_host_memory_bytes Host MemTotal and estimated MemAvailable in bytes.\n# TYPE dispatch_worker_host_memory_bytes gauge\n");
        for (kind, bytes) in [
            ("total", self.memory_total),
            ("available", self.memory_available),
        ] {
            let _ = writeln!(
                body,
                "dispatch_worker_host_memory_bytes{{kind=\"{kind}\"}} {bytes}"
            );
        }
        Ok(())
    }
}

pub(super) async fn collect<F>(gate: Arc<Semaphore>, read: F) -> Result<HostSnapshot, ()>
where
    F: FnOnce() -> Result<HostSnapshot, ()> + Send + 'static,
{
    let permit = gate.try_acquire_owned().map_err(|_| ())?;
    // A timeout cannot cancel blocking I/O. Keep the permit in the task until
    // it exits, including after scrape cancellation, to bound queued/stuck reads.
    let task = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        read()
    });
    tokio::time::timeout(Duration::from_millis(500), task)
        .await
        .map_err(|_| ())?
        .map_err(|_| ())?
}

#[cfg(target_os = "linux")]
pub(super) fn read_live() -> Result<HostSnapshot, ()> {
    // sysconf reads a system constant and accepts no pointer or caller buffer.
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    parse(
        &read_source(Path::new("/proc/stat"), 4 * 1024 * 1024)?,
        &read_source(Path::new("/proc/meminfo"), 64 * 1024)?,
        ticks,
    )
}

fn read_source(path: &Path, limit: u64) -> Result<String, ()> {
    // Fixed procfs paths are trusted host inputs, but substituted symlinks/FIFOs
    // must not redirect or block the collector. Oversized/invalid data fails closed.
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| ())?;
    let mut body = String::new();
    file.take(limit + 1)
        .read_to_string(&mut body)
        .map_err(|_| ())?;
    if body.len() as u64 > limit {
        return Err(());
    }
    Ok(body)
}

fn parse(stat: &str, memory: &str, ticks_per_second: libc::c_long) -> Result<HostSnapshot, ()> {
    if ticks_per_second <= 0 {
        return Err(());
    }
    let mut busy = None;
    let mut cpus = BTreeSet::new();
    for line in stat.lines() {
        let mut fields = line.split_whitespace();
        let Some(name) = fields.next() else { continue };
        if !name.starts_with("cpu") {
            continue;
        }
        let mut times = [0_u64; 8];
        for time in &mut times {
            *time = fields.next().ok_or(())?.parse().map_err(|_| ())?;
        }
        if name == "cpu" {
            // Guest time is already in user/nice. Exclude idle, unreliable iowait,
            // and stolen time so the counter measures CPU execution on this host.
            // Source: https://www.kernel.org/doc/html/v6.13/filesystems/proc.html
            let value = [0, 1, 2, 5, 6]
                .into_iter()
                .map(|i| u128::from(times[i]))
                .sum::<u128>() as f64
                / ticks_per_second as f64;
            if busy.replace(value).is_some() {
                return Err(());
            }
        } else {
            let id = name.strip_prefix("cpu").ok_or(())?;
            if id.is_empty()
                || !id.bytes().all(|byte| byte.is_ascii_digit())
                || !cpus.insert(id.parse::<u32>().map_err(|_| ())?)
            {
                return Err(());
            }
        }
    }
    let mut total = None;
    let mut available = None;
    for line in memory.lines() {
        let mut fields = line.split_whitespace();
        let slot = match fields.next() {
            Some("MemTotal:") => &mut total,
            Some("MemAvailable:") => &mut available,
            _ => continue,
        };
        let bytes = fields
            .next()
            .ok_or(())?
            .parse::<u64>()
            .map_err(|_| ())?
            .checked_mul(1024)
            .ok_or(())?;
        if fields.next() != Some("kB") || fields.next().is_some() || slot.replace(bytes).is_some() {
            return Err(());
        }
    }
    let memory_total = total.ok_or(())?;
    let memory_available = available.ok_or(())?;
    if cpus.is_empty() || memory_total == 0 || memory_available > memory_total {
        return Err(());
    }
    Ok(HostSnapshot {
        cpu_busy_seconds: busy.ok_or(())?,
        logical_cpus: cpus.len(),
        memory_total,
        memory_available,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const STAT: &str = "cpu 100 20 30 400 50 6 4 80 10 2\ncpu0 50 10 15 200 25 3 2 40 5 1\ncpu3 50 10 15 200 25 3 2 40 5 1\nintr 100\n";
    const MEMORY: &str =
        "MemTotal: 8192 kB\nMemFree: 100 kB\nMemAvailable: 2048 kB\nHugePages_Total: 0\n";

    #[test]
    fn host_units_exclude_wait_steal_and_double_counted_guest_time() {
        let sample = parse(STAT, MEMORY, 100).unwrap();
        assert_eq!(sample.cpu_busy_seconds, 1.6);
        assert_eq!(sample.logical_cpus, 2);
        assert_eq!(sample.memory_total, 8_388_608);
        assert_eq!(sample.memory_available, 2_097_152);
        assert_eq!(
            parse(STAT, "MemTotal: 1 kB\nMemAvailable: 0 kB\n", 1)
                .unwrap()
                .memory_available,
            0
        );
        assert_eq!(parse(STAT, MEMORY, 250).unwrap().cpu_busy_seconds, 0.64);
        let largest = STAT.replacen(
            "100 20 30",
            &format!("{} {} {}", u64::MAX, u64::MAX, u64::MAX),
            1,
        );
        assert!(parse(&largest, MEMORY, 100)
            .unwrap()
            .cpu_busy_seconds
            .is_finite());
    }

    #[test]
    fn malformed_or_incomplete_host_samples_fail_instead_of_reporting_zero() {
        for stat in [
            "",
            "cpu 1 2\ncpu0 1 2\n",
            "cpu 1 2 3 4 5 6 7 8\n",
            &format!("{STAT}{STAT}"),
            &STAT.replace("cpu3", "cpu0"),
            &STAT.replace("cpu3", "cpu-1"),
            &STAT.replace("100 20", "-1 20"),
            &STAT.replace("cpu3 50", "cpu3 bad"),
        ] {
            assert!(parse(stat, MEMORY, 100).is_err(), "accepted {stat:?}");
        }
        for memory in [
            "",
            "MemTotal: 1 kB\n",
            "MemTotal: 0 kB\nMemAvailable: 0 kB\n",
            "MemTotal: 1 kB\nMemAvailable: 2 kB\n",
            "MemTotal: 1 MB\nMemAvailable: 0 kB\n",
            "MemTotal: 18014398509481984 kB\nMemAvailable: 0 kB\n",
            &format!("{MEMORY}MemAvailable: 2 kB\n"),
        ] {
            assert!(parse(STAT, memory, 100).is_err(), "accepted {memory:?}");
        }
        assert!(parse(STAT, MEMORY, 0).is_err());
        assert!(parse(STAT, MEMORY, -1).is_err());
    }

    #[test]
    fn source_reads_bound_bytes_and_reject_symlinks_and_invalid_utf8() {
        use std::os::unix::fs::symlink;
        let root = std::env::temp_dir().join(format!(
            "host-metrics-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&root).unwrap();
        let file = root.join("source");
        std::fs::write(&file, b"1234").unwrap();
        assert_eq!(read_source(&file, 4).unwrap(), "1234");
        assert!(read_source(&file, 3).is_err());
        std::fs::write(&file, [0xff]).unwrap();
        assert!(read_source(&file, 4).is_err());
        let link = root.join("link");
        symlink(&file, &link).unwrap();
        assert!(read_source(&link, 4).is_err());
        assert!(read_source(&root.join("missing"), 4).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn timed_out_reads_keep_the_gate_until_the_source_releases_then_recover() {
        let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let collecting = tokio::spawn(collect(gate.clone(), move || {
            let _ = started_tx.send(());
            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            parse(STAT, MEMORY, 100)
        }));
        started_rx.await.unwrap();
        assert!(collecting.await.unwrap().is_err());
        assert_eq!(gate.available_permits(), 0);
        assert!(
            collect(gate.clone(), || panic!("must not enqueue another read"))
                .await
                .is_err()
        );
        assert!(
            collect(std::sync::Arc::new(tokio::sync::Semaphore::new(1)), || {
                parse(STAT, MEMORY, 100)
            })
            .await
            .is_ok()
        );
        release_tx.send(()).unwrap();
        let permit = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            gate.clone().acquire_owned(),
        )
        .await
        .unwrap()
        .unwrap();
        drop(permit);
        assert!(collect(gate.clone(), || parse(STAT, MEMORY, 100))
            .await
            .is_ok());
        assert!(collect(gate.clone(), || panic!("source panic"))
            .await
            .is_err());
        assert!(collect(gate, || Err(())).await.is_err());
    }

    #[tokio::test]
    async fn cancelled_scrapes_cannot_enqueue_more_blocking_work() {
        let gate = Arc::new(Semaphore::new(1));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let collecting = tokio::spawn(collect(gate.clone(), move || {
            let _ = started_tx.send(());
            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            parse(STAT, MEMORY, 100)
        }));
        started_rx.await.unwrap();
        collecting.abort();
        assert!(matches!(collecting.await, Err(error) if error.is_cancelled()));
        assert_eq!(gate.available_permits(), 0);
        assert!(collect(gate.clone(), || panic!("must not enqueue"))
            .await
            .is_err());
        release_tx.send(()).unwrap();
        let permit = tokio::time::timeout(Duration::from_secs(2), gate.acquire_owned())
            .await
            .unwrap()
            .unwrap();
        drop(permit);
    }
}

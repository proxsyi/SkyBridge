//! CPU and memory use of the current process. See `docs/resource-usage.md`.

use serde::Serialize;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Serialize)]
pub struct ResourceSample {
    /// User and system CPU time since the process started.
    pub cpu_time_ms: u64,
    /// CPU use since the previous sample. 100 is one full core. Absent on the first sample.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_percent: Option<f64>,
    /// Memory charged to the process, as shown by Activity Monitor.
    pub physical_footprint_bytes: u64,
    /// Memory currently in RAM, including pages shared with other processes.
    pub resident_bytes: u64,
}

/// Samples the current process and remembers the last sample to work out CPU percent.
#[derive(Debug, Default)]
pub struct ResourceSampler {
    previous: Option<(Instant, Duration)>,
}

impl ResourceSampler {
    /// Returns `None` if the system cannot report these values. Only macOS is supported.
    pub fn sample(&mut self) -> Option<ResourceSample> {
        let now = Instant::now();
        let usage = process_usage()?;
        let cpu_percent = self.previous.and_then(|(then, cpu_then)| {
            let elapsed = now.duration_since(then).as_secs_f64();
            let used = usage.cpu.checked_sub(cpu_then)?.as_secs_f64();
            (elapsed > 0.0).then(|| (used / elapsed * 10_000.0).round() / 100.0)
        });
        self.previous = Some((now, usage.cpu));
        Some(ResourceSample {
            cpu_time_ms: usage.cpu.as_millis() as u64,
            cpu_percent,
            physical_footprint_bytes: usage.physical_footprint_bytes,
            resident_bytes: usage.resident_bytes,
        })
    }
}

struct ProcessUsage {
    cpu: Duration,
    physical_footprint_bytes: u64,
    resident_bytes: u64,
}

#[cfg(target_os = "macos")]
fn process_usage() -> Option<ProcessUsage> {
    let info = own_rusage()?;
    let (numer, denom) = mach_timebase()?;
    // These two fields are in Mach time units, which are not nanoseconds on Apple silicon.
    let ticks = u128::from(info.ri_user_time) + u128::from(info.ri_system_time);
    let nanos = ticks * u128::from(numer) / u128::from(denom);
    Some(ProcessUsage {
        cpu: Duration::from_nanos(u64::try_from(nanos).ok()?),
        physical_footprint_bytes: info.ri_phys_footprint,
        resident_bytes: info.ri_resident_size,
    })
}

#[cfg(target_os = "macos")]
fn own_rusage() -> Option<libc::rusage_info_v0> {
    let pid = libc::c_int::try_from(std::process::id()).ok()?;
    let mut info = std::mem::MaybeUninit::<libc::rusage_info_v0>::uninit();
    // SAFETY: the buffer has the type RUSAGE_INFO_V0 fills in, and is read only on success.
    unsafe {
        (libc::proc_pid_rusage(pid, libc::RUSAGE_INFO_V0, info.as_mut_ptr().cast()) == 0)
            .then(|| info.assume_init())
    }
}

#[cfg(target_os = "macos")]
#[allow(deprecated)] // libc points to another crate for this call.
fn mach_timebase() -> Option<(u32, u32)> {
    let mut info = libc::mach_timebase_info { numer: 0, denom: 0 };
    // SAFETY: `info` is a valid, writable timebase struct.
    let status = unsafe { libc::mach_timebase_info(&mut info) };
    (status == 0 && info.denom != 0).then_some((info.numer, info.denom))
}

#[cfg(not(target_os = "macos"))]
fn process_usage() -> Option<ProcessUsage> {
    None
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::*;

    /// CPU time from `getrusage`, which uses ordinary seconds and microseconds.
    fn getrusage_cpu_ms() -> f64 {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
        // SAFETY: the buffer is a valid `rusage`, and is read only on success.
        let usage = unsafe {
            assert_eq!(libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()), 0);
            usage.assume_init()
        };
        let ms = |t: libc::timeval| t.tv_sec as f64 * 1_000.0 + f64::from(t.tv_usec) / 1_000.0;
        ms(usage.ru_utime) + ms(usage.ru_stime)
    }

    #[test]
    fn sample_tracks_known_cpu_work_and_memory() {
        const MIB: u64 = 1024 * 1024;
        let mut sampler = ResourceSampler::default();
        let first = sampler.sample().unwrap();
        assert!(first.cpu_percent.is_none());

        // Work until the system says 300 ms of CPU was used, however long that takes.
        let started = Instant::now();
        let cpu_before = getrusage_cpu_ms();
        let mut memory = vec![0u8; 64 * MIB as usize];
        let mut round = 0u8;
        while getrusage_cpu_ms() - cpu_before < 300.0 {
            round = round.wrapping_add(1);
            memory.fill(round | 1);
            std::hint::black_box(&mut memory);
        }
        let expected_ms = getrusage_cpu_ms() - cpu_before;
        let second = sampler.sample().unwrap();
        let wall_ms = started.elapsed().as_secs_f64() * 1_000.0;

        // A missed timebase conversion would be wrong by about 42 times.
        let used_ms = (second.cpu_time_ms - first.cpu_time_ms) as f64;
        assert!(
            (used_ms / expected_ms - 1.0).abs() < 0.5,
            "{used_ms} vs {expected_ms}"
        );
        let percent = second.cpu_percent.unwrap();
        let expected_percent = expected_ms / wall_ms * 100.0;
        assert!(
            (percent / expected_percent - 1.0).abs() < 0.5,
            "{percent} vs {expected_percent}"
        );

        // Other tests can free memory at the same time, so only half has to show up.
        let grown = second
            .physical_footprint_bytes
            .saturating_sub(first.physical_footprint_bytes);
        assert!(
            (32 * MIB..1024 * MIB).contains(&grown),
            "grew by {grown} bytes"
        );
        assert!(second.resident_bytes > MIB);
        drop(memory);
    }
}

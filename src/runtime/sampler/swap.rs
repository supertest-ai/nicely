//! Native OS swap usage and swap I/O rate telemetry (Linux and macOS).
//!
//! Reads kernel counters directly with no subprocesses:
//! - Linux: `/proc/meminfo` (`SwapTotal`, `SwapFree` in KiB -> bytes) and `/proc/vmstat`
//!   (`pswpin`, `pswpout` in OS pages, scaled by `sysconf(_SC_PAGESIZE)`).
//! - macOS: `sysctlbyname("vm.swapusage")` (`xsw_usage.xsu_used`, bytes) and
//!   `host_statistics64(HOST_VM_INFO64)` (`vm_statistics64.swapins` / `swapouts` in OS pages,
//!   scaled by `sysconf(_SC_PAGESIZE)`).
//!
//! Telemetry only: omitted on startup, counter reset/decrease, non-positive monotonic elapsed
//! time, or unavailable counters rather than emitting fake zeros.
use std::time::Instant;

use crate::machine;

/// Sanitized optional swap telemetry emitted on a machine sample.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SwapTelemetry {
    /// Current host swap space used (bytes), when readable.
    pub used_bytes: Option<u64>,
    /// Host swap-in rate over the sample interval (bytes/s), when computable.
    pub in_bytes_per_sec: Option<f64>,
    /// Host swap-out rate over the sample interval (bytes/s), when computable.
    pub out_bytes_per_sec: Option<f64>,
}

/// Raw OS swap counters observed at one monotonic instant.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RawSwapReading {
    /// Current swap space used in bytes (`None` if unavailable/unreadable).
    pub used_bytes: Option<u64>,
    /// Cumulative OS pages swapped in (`None` if unavailable/unreadable).
    pub swap_in_pages: Option<u64>,
    /// Cumulative OS pages swapped out (`None` if unavailable/unreadable).
    pub swap_out_pages: Option<u64>,
    /// Runtime OS page size in bytes for converting page counts (`None` if unavailable/invalid).
    pub page_size_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PrevCounter {
    at: Instant,
    pages: u64,
}

/// Stateful swap sampler tracking previous monotonic timestamps and cumulative page counters.
#[derive(Default)]
pub struct SwapSampler {
    prev_in: Option<PrevCounter>,
    prev_out: Option<PrevCounter>,
}

impl SwapSampler {
    /// Creates a sampler with no prior counter baseline so the first sample omits swap I/O rates.
    pub fn new() -> Self {
        Self::default()
    }

    /// Reads swap counters at `Instant::now()` and returns telemetry for the interval.
    /// Under `NICELY_TEST_MACHINE`, uses deterministic test-machine counters instead of host OS calls.
    pub fn sample(&mut self) -> SwapTelemetry {
        let now = Instant::now();
        let reading = match machine::fixed() {
            Some(fixed) => fixed_machine_swap_reading(fixed.swap_used_bytes),
            None => read_os_swap(),
        };
        self.sample_with_reading(now, reading)
    }

    /// Pure deterministic step over an injected monotonic timestamp and raw OS counter reading.
    pub fn sample_with_reading(&mut self, now: Instant, reading: RawSwapReading) -> SwapTelemetry {
        let in_bytes_per_sec = step_counter(
            &mut self.prev_in,
            now,
            reading.swap_in_pages,
            reading.page_size_bytes,
        );
        let out_bytes_per_sec = step_counter(
            &mut self.prev_out,
            now,
            reading.swap_out_pages,
            reading.page_size_bytes,
        );
        SwapTelemetry {
            used_bytes: reading.used_bytes,
            in_bytes_per_sec,
            out_bytes_per_sec,
        }
    }
}

fn fixed_machine_swap_reading(swap_used_bytes: Option<u64>) -> RawSwapReading {
    match swap_used_bytes {
        Some(used_bytes) => RawSwapReading {
            used_bytes: Some(used_bytes),
            swap_in_pages: Some(0),
            swap_out_pages: Some(0),
            page_size_bytes: Some(4_096),
        },
        None => RawSwapReading::default(),
    }
}

fn step_counter(
    prev: &mut Option<PrevCounter>,
    now: Instant,
    cur_pages: Option<u64>,
    page_size_bytes: Option<u64>,
) -> Option<f64> {
    let Some(pages) = cur_pages else {
        *prev = None;
        return None;
    };
    let prev_sample = prev.replace(PrevCounter { at: now, pages })?;
    let page_size = page_size_bytes.filter(|&size| size > 0)?;
    let elapsed = now.checked_duration_since(prev_sample.at)?;
    if elapsed.is_zero() {
        return None;
    }
    let delta_pages = pages.checked_sub(prev_sample.pages)?;
    let delta_bytes = u128::from(delta_pages).checked_mul(u128::from(page_size))?;
    let rate = (delta_bytes as f64) / elapsed.as_secs_f64();
    (rate.is_finite() && rate >= 0.0).then_some(rate)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn os_page_size_bytes() -> Option<u64> {
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    u64::try_from(size).ok().filter(|&bytes| bytes > 0)
}

/// Parses Linux `/proc/meminfo` and returns `(SwapTotal - SwapFree) * 1024` bytes.
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub fn parse_linux_meminfo_swap_used_bytes(text: &str) -> Option<u64> {
    let mut total_kib = None;
    let mut free_kib = None;
    for line in text.lines() {
        let (slot, rest) = if let Some(rest) = line.strip_prefix("SwapTotal:") {
            (&mut total_kib, rest)
        } else if let Some(rest) = line.strip_prefix("SwapFree:") {
            (&mut free_kib, rest)
        } else {
            continue;
        };
        let mut parts = rest.split_whitespace();
        let value_kib = parts.next()?.parse::<u64>().ok()?;
        if parts.next() != Some("kB") || parts.next().is_some() {
            return None;
        }
        *slot = Some(value_kib);
    }
    total_kib?.checked_sub(free_kib?)?.checked_mul(1024)
}

/// Parses Linux `/proc/vmstat` and returns cumulative `(pswpin, pswpout)` page counts.
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub fn parse_linux_vmstat_swap_pages(text: &str) -> (Option<u64>, Option<u64>) {
    let mut pswpin = None;
    let mut pswpout = None;
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else {
            continue;
        };
        let slot = match key {
            "pswpin" => &mut pswpin,
            "pswpout" => &mut pswpout,
            _ => continue,
        };
        *slot = parts
            .next()
            .filter(|_| parts.next().is_none())
            .and_then(|value| value.parse::<u64>().ok());
    }
    (pswpin, pswpout)
}

/// Reads native OS swap counters without spawning subprocesses.
pub fn read_os_swap() -> RawSwapReading {
    #[cfg(target_os = "linux")]
    {
        let used_bytes = std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|text| parse_linux_meminfo_swap_used_bytes(&text));
        let (swap_in_pages, swap_out_pages) = std::fs::read_to_string("/proc/vmstat")
            .ok()
            .map(|text| parse_linux_vmstat_swap_pages(&text))
            .unwrap_or((None, None));
        RawSwapReading {
            used_bytes,
            swap_in_pages,
            swap_out_pages,
            page_size_bytes: os_page_size_bytes(),
        }
    }
    #[cfg(target_os = "macos")]
    {
        read_os_swap_macos()
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        RawSwapReading::default()
    }
}

#[cfg(target_os = "macos")]
#[allow(deprecated)]
fn read_os_swap_macos() -> RawSwapReading {
    let mut xsu: libc::xsw_usage = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::xsw_usage>();
    let used_bytes = (unsafe {
        libc::sysctlbyname(
            c"vm.swapusage".as_ptr(),
            (&raw mut xsu).cast(),
            &raw mut len,
            std::ptr::null_mut(),
            0,
        )
    } == 0
        && len == std::mem::size_of::<libc::xsw_usage>())
    .then_some(xsu.xsu_used);

    let mut vm: libc::vm_statistics64 = unsafe { std::mem::zeroed() };
    let mut count = libc::HOST_VM_INFO64_COUNT;
    let status = unsafe {
        libc::host_statistics64(
            libc::mach_host_self(),
            libc::HOST_VM_INFO64,
            (&raw mut vm).cast(),
            &raw mut count,
        )
    };
    let min_bytes =
        std::mem::offset_of!(libc::vm_statistics64, swapouts) + std::mem::size_of::<u64>();
    let got_bytes = (count as usize).saturating_mul(std::mem::size_of::<libc::integer_t>());
    let (swap_in_pages, swap_out_pages) = if status == libc::KERN_SUCCESS && got_bytes >= min_bytes
    {
        (Some(vm.swapins), Some(vm.swapouts))
    } else {
        (None, None)
    };

    RawSwapReading {
        used_bytes,
        swap_in_pages,
        swap_out_pages,
        page_size_bytes: os_page_size_bytes(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn linux_meminfo_parser_computes_swap_used_bytes_and_rejects_unavailable_or_corrupt() {
        let normal = "\
MemTotal:       32768000 kB
MemAvailable:   16000000 kB
SwapCached:        63968 kB
SwapTotal:       8388604 kB
SwapFree:         379696 kB
";
        assert_eq!(
            parse_linux_meminfo_swap_used_bytes(normal),
            Some((8_388_604 - 379_696) * 1024)
        );

        let zero_swap = "\
SwapTotal:             0 kB
SwapFree:              0 kB
";
        assert_eq!(parse_linux_meminfo_swap_used_bytes(zero_swap), Some(0));

        // Missing either key, inverted free > total, wrong unit, or overflow -> None (no fake 0).
        for bad in [
            "",
            "SwapTotal: 100 kB\n",
            "SwapFree: 100 kB\n",
            "SwapTotal: 100 kB\nSwapFree: 200 kB\n",
            "SwapTotal: 100 B\nSwapFree: 50 B\n",
            "SwapTotal: 100 kB extra\nSwapFree: 50 kB\n",
            "SwapTotal: nope kB\nSwapFree: 50 kB\n",
            "SwapTotal: 18446744073709551615 kB\nSwapFree: 0 kB\n",
        ] {
            assert_eq!(
                parse_linux_meminfo_swap_used_bytes(bad),
                None,
                "must treat malformed/unavailable meminfo as None: {bad:?}"
            );
        }
    }

    #[test]
    fn linux_vmstat_parser_extracts_pswpin_and_pswpout_independently() {
        let text = "\
pgpgin 1890433826
pgpgout 6808978565
pswpin 12283766
pswpout 16844232
";
        assert_eq!(
            parse_linux_vmstat_swap_pages(text),
            (Some(12_283_766), Some(16_844_232))
        );

        assert_eq!(
            parse_linux_vmstat_swap_pages("pswpin 42\n"),
            (Some(42), None)
        );
        assert_eq!(
            parse_linux_vmstat_swap_pages("pswpout 99\n"),
            (None, Some(99))
        );
        assert_eq!(
            parse_linux_vmstat_swap_pages("pswpin -1\npswpout 10 extra\n"),
            (None, None)
        );
    }

    #[test]
    fn startup_omits_rates_without_fake_zeros_then_scales_by_page_size_and_monotonic_dt() {
        let mut sampler = SwapSampler::new();
        let t0 = Instant::now();

        // First sample: gauge is reported, rates are omitted (startup, no baseline).
        let startup = sampler.sample_with_reading(
            t0,
            RawSwapReading {
                used_bytes: Some(512 * 1024 * 1024),
                swap_in_pages: Some(1_000),
                swap_out_pages: Some(2_000),
                page_size_bytes: Some(16_384),
            },
        );
        assert_eq!(startup.used_bytes, Some(512 * 1024 * 1024));
        assert_eq!(startup.in_bytes_per_sec, None);
        assert_eq!(startup.out_bytes_per_sec, None);

        // Second sample after 2.0s with 16 KiB pages (Apple Silicon / ARM64):
        // +10 pages in = 163_840 B / 2 s = 81_920 B/s; +0 pages out = true 0.0 B/s.
        let t1 = t0 + Duration::from_secs(2);
        let second = sampler.sample_with_reading(
            t1,
            RawSwapReading {
                used_bytes: Some(512 * 1024 * 1024),
                swap_in_pages: Some(1_010),
                swap_out_pages: Some(2_000),
                page_size_bytes: Some(16_384),
            },
        );
        assert_eq!(second.used_bytes, Some(512 * 1024 * 1024));
        assert_eq!(second.in_bytes_per_sec, Some(81_920.0));
        assert_eq!(second.out_bytes_per_sec, Some(0.0));

        // Third sample after 0.5s with 4 KiB pages:
        // +5 pages in = 20_480 B / 0.5 s = 40_960 B/s; +20 pages out = 81_920 B / 0.5 s = 163_840 B/s.
        let t2 = t1 + Duration::from_millis(500);
        let third = sampler.sample_with_reading(
            t2,
            RawSwapReading {
                used_bytes: Some(600 * 1024 * 1024),
                swap_in_pages: Some(1_015),
                swap_out_pages: Some(2_020),
                page_size_bytes: Some(4_096),
            },
        );
        assert_eq!(third.in_bytes_per_sec, Some(40_960.0));
        assert_eq!(third.out_bytes_per_sec, Some(163_840.0));
    }

    #[test]
    fn counter_reset_zero_elapsed_and_unavailability_omit_rates_and_recover_cleanly() {
        let mut sampler = SwapSampler::new();
        let t0 = Instant::now();
        let make_reading =
            |used_bytes, swap_in_pages, swap_out_pages, page_size_bytes| RawSwapReading {
                used_bytes,
                swap_in_pages,
                swap_out_pages,
                page_size_bytes,
            };

        // Baseline.
        let _ = sampler.sample_with_reading(
            t0,
            make_reading(Some(1024), Some(500), Some(800), Some(4096)),
        );

        // Independent counter reset on swap_in (500 -> 10), while swap_out advances normally (+4 pages / 1s).
        let t1 = t0 + Duration::from_secs(1);
        let after_reset = sampler.sample_with_reading(
            t1,
            make_reading(Some(2048), Some(10), Some(804), Some(4096)),
        );
        assert_eq!(after_reset.used_bytes, Some(2048));
        assert_eq!(
            after_reset.in_bytes_per_sec, None,
            "reset counter must omit rate"
        );
        assert_eq!(after_reset.out_bytes_per_sec, Some(4.0 * 4096.0));

        // Next sample recovers swap_in from its new baseline (10 -> 15 over 1s).
        let t2 = t1 + Duration::from_secs(1);
        let recovered_reset = sampler.sample_with_reading(
            t2,
            make_reading(Some(2048), Some(15), Some(804), Some(4096)),
        );
        assert_eq!(recovered_reset.in_bytes_per_sec, Some(5.0 * 4096.0));
        assert_eq!(recovered_reset.out_bytes_per_sec, Some(0.0));

        // Zero monotonic elapsed time must omit both rates without dividing by zero or clamping.
        let zero_elapsed = sampler.sample_with_reading(
            t2,
            make_reading(Some(2048), Some(20), Some(810), Some(4096)),
        );
        assert_eq!(zero_elapsed.in_bytes_per_sec, None);
        assert_eq!(zero_elapsed.out_bytes_per_sec, None);

        // Non-monotonic (earlier) timestamp must omit rates without underflow.
        let backward_time = sampler.sample_with_reading(
            t1,
            make_reading(Some(2048), Some(25), Some(815), Some(4096)),
        );
        assert_eq!(backward_time.in_bytes_per_sec, None);
        assert_eq!(backward_time.out_bytes_per_sec, None);

        // Transient unavailability clears baseline: recovery sample establishes fresh baseline (None),
        // then the sample after recovery produces an accurate rate.
        let t3 = t2 + Duration::from_secs(1);
        let unavailable =
            sampler.sample_with_reading(t3, make_reading(None, None, None, Some(4096)));
        assert_eq!(unavailable, SwapTelemetry::default());

        let t4 = t3 + Duration::from_secs(1);
        let rebaselined = sampler
            .sample_with_reading(t4, make_reading(Some(0), Some(100), Some(200), Some(4096)));
        assert_eq!(rebaselined.used_bytes, Some(0));
        assert_eq!(rebaselined.in_bytes_per_sec, None);
        assert_eq!(rebaselined.out_bytes_per_sec, None);

        let t5 = t4 + Duration::from_secs(1);
        let recovered = sampler
            .sample_with_reading(t5, make_reading(Some(0), Some(102), Some(203), Some(4096)));
        assert_eq!(recovered.in_bytes_per_sec, Some(2.0 * 4096.0));
        assert_eq!(recovered.out_bytes_per_sec, Some(3.0 * 4096.0));

        // Invalid page size (0 or None) omits rates while preserving used_bytes.
        let t6 = t5 + Duration::from_secs(1);
        let zero_page_size = sampler
            .sample_with_reading(t6, make_reading(Some(4096), Some(110), Some(210), Some(0)));
        assert_eq!(zero_page_size.used_bytes, Some(4096));
        assert_eq!(zero_page_size.in_bytes_per_sec, None);
        assert_eq!(zero_page_size.out_bytes_per_sec, None);

        let t7 = t6 + Duration::from_secs(1);
        let missing_page_size =
            sampler.sample_with_reading(t7, make_reading(Some(8192), Some(120), Some(220), None));
        assert_eq!(missing_page_size.used_bytes, Some(8192));
        assert_eq!(missing_page_size.in_bytes_per_sec, None);
        assert_eq!(missing_page_size.out_bytes_per_sec, None);
    }

    #[test]
    fn fixed_machine_swap_reading_is_unavailable_without_override_and_pinned_with_override() {
        assert_eq!(fixed_machine_swap_reading(None), RawSwapReading::default());
        assert_eq!(
            fixed_machine_swap_reading(Some(1_048_576)),
            RawSwapReading {
                used_bytes: Some(1_048_576),
                swap_in_pages: Some(0),
                swap_out_pages: Some(0),
                page_size_bytes: Some(4_096),
            }
        );
    }
}

/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

//! Software prefetch and CPU cache sizing.
//!
//! Kernels that probe tables larger than the caches work in stages over a
//! chunk of rows: one stage computes all the addresses and prefetches them,
//! the next stage reads them. The loads of a whole chunk are then in flight
//! together instead of one cache miss at a time.

use std::sync::OnceLock;

/// Fallback per-core L2 cache size when runtime hardware probing is unavailable (`1 MiB`).
const DEFAULT_L2_CACHE_BYTES: usize = 1 << 20;
/// Lower clamp on detected L2 size (`128 KiB`) so misreported firmware values never disable L2-sized
/// fast paths.
const MIN_L2_CACHE_BYTES: usize = 128 * 1024;
/// Upper clamp on detected L2 size (`64 MiB`).
const MAX_L2_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Returns the detected per-core L2 cache size in bytes, queried once and cached.
///
/// Probes `cpuid` (Intel leaf `0x04`, AMD leaves `0x8000_001D` and `0x8000_0006`) on x86-64,
/// `sysctlbyname("hw.perflevel0.l2cachesize")` (falling back to `"hw.l2cachesize"`) on macOS
/// AArch64, and `/sys/devices/system/cpu/cpu0/cache/` on Linux AArch64, falling back to `1 MiB`
/// when detection is unavailable.
#[inline]
pub fn l2_cache_bytes() -> usize {
    static L2_BYTES: OnceLock<usize> = OnceLock::new();
    *L2_BYTES.get_or_init(|| {
        detect_l2_cache_bytes()
            .unwrap_or(DEFAULT_L2_CACHE_BYTES)
            .clamp(MIN_L2_CACHE_BYTES, MAX_L2_CACHE_BYTES)
    })
}

#[cfg(target_arch = "x86_64")]
fn detect_l2_cache_bytes() -> Option<usize> {
    use std::arch::x86_64::{__cpuid, __cpuid_count};

    #[inline]
    fn probe_deterministic_leaf(leaf: u32) -> Option<usize> {
        for subleaf in 0u32..32 {
            // SAFETY: CPUID is baseline on x86-64 and `leaf` was checked against the max leaf.
            #[allow(unused_unsafe)]
            let res = unsafe { __cpuid_count(leaf, subleaf) };
            let cache_type = res.eax & 0x1F;
            if cache_type == 0 {
                break;
            }
            let level = (res.eax >> 5) & 0x7;
            // level 2, data (1) or unified (3)
            if level == 2 && (cache_type == 1 || cache_type == 3) {
                let line_size = ((res.ebx & 0xFFF) + 1) as usize;
                let partitions = (((res.ebx >> 12) & 0x3FF) + 1) as usize;
                let ways = (((res.ebx >> 22) & 0x3FF) + 1) as usize;
                let sets = (res.ecx as usize).saturating_add(1);
                let bytes = ways
                    .saturating_mul(partitions)
                    .saturating_mul(line_size)
                    .saturating_mul(sets);
                if bytes > 0 {
                    return Some(bytes);
                }
            }
        }
        None
    }

    // SAFETY: CPUID leaf 0 and 0x8000_0000 are always valid on x86-64.
    #[allow(unused_unsafe)]
    let max_basic = unsafe { __cpuid(0) }.eax;
    if max_basic >= 4 {
        if let Some(bytes) = probe_deterministic_leaf(4) {
            return Some(bytes);
        }
    }

    #[allow(unused_unsafe)]
    let max_ext = unsafe { __cpuid(0x8000_0000) }.eax;
    if max_ext >= 0x8000_001D {
        #[allow(unused_unsafe)]
        let ext_feat = unsafe { __cpuid(0x8000_0001) }.ecx;
        // Bit 22 of ECX (TopoExt) advertises AMD cache topology leaf 0x8000_001D.
        if (ext_feat & (1 << 22)) != 0 {
            if let Some(bytes) = probe_deterministic_leaf(0x8000_001D) {
                return Some(bytes);
            }
        }
    }
    if max_ext >= 0x8000_0006 {
        #[allow(unused_unsafe)]
        let res = unsafe { __cpuid(0x8000_0006) };
        let kb = ((res.ecx >> 16) & 0xFFFF) as usize;
        if kb > 0 {
            return Some(kb * 1024);
        }
    }
    None
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
fn query_sysctl_size(name: &[u8]) -> Option<usize> {
    let mut buf = [0u8; std::mem::size_of::<u64>()];
    let mut len = buf.len();
    // SAFETY: `name` is NUL-terminated; `buf` holds `len` writable bytes; newp is null.
    let rc = unsafe {
        libc::sysctlbyname(
            name.as_ptr().cast::<libc::c_char>(),
            buf.as_mut_ptr().cast::<libc::c_void>(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc != 0 {
        return None;
    }
    let bytes = if len == std::mem::size_of::<u32>() {
        u32::from_ne_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize
    } else if len == std::mem::size_of::<u64>() {
        usize::try_from(u64::from_ne_bytes(buf)).ok()?
    } else {
        return None;
    };
    (bytes > 0).then_some(bytes)
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
fn detect_l2_cache_bytes() -> Option<usize> {
    // On Apple Silicon, `hw.perflevel0.l2cachesize` reports the performance-core L2 (4-byte
    // CTLTYPE_INT, e.g. 16 MiB on M4 Pro), whereas `hw.l2cachesize` reports the smaller
    // efficiency-core L2 (8-byte CTLTYPE_QUAD, e.g. 4 MiB).
    query_sysctl_size(b"hw.perflevel0.l2cachesize\0")
        .or_else(|| query_sysctl_size(b"hw.l2cachesize\0"))
}

#[cfg(all(target_os = "linux", target_arch = "aarch64"))]
fn detect_l2_cache_bytes() -> Option<usize> {
    for idx in 0..8 {
        let level_path = format!("/sys/devices/system/cpu/cpu0/cache/index{idx}/level");
        let Ok(level) = std::fs::read_to_string(&level_path) else {
            continue;
        };
        if level.trim() != "2" {
            continue;
        }
        let type_path = format!("/sys/devices/system/cpu/cpu0/cache/index{idx}/type");
        if let Ok(ty) = std::fs::read_to_string(&type_path) {
            let ty = ty.trim();
            if ty != "Unified" && ty != "Data" {
                continue;
            }
        }
        let size_path = format!("/sys/devices/system/cpu/cpu0/cache/index{idx}/size");
        if let Ok(raw) = std::fs::read_to_string(&size_path) {
            if let Some(bytes) = parse_sysfs_cache_size(&raw) {
                return Some(bytes);
            }
        }
    }
    None
}

#[cfg(not(any(
    target_arch = "x86_64",
    all(target_os = "macos", target_arch = "aarch64"),
    all(target_os = "linux", target_arch = "aarch64")
)))]
fn detect_l2_cache_bytes() -> Option<usize> {
    None
}

#[cfg(any(test, all(target_os = "linux", target_arch = "aarch64")))]
fn parse_sysfs_cache_size(raw: &str) -> Option<usize> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let (digits, mult) = if let Some(rest) = s.strip_suffix(['K', 'k']) {
        (rest, 1024usize)
    } else if let Some(rest) = s.strip_suffix(['M', 'm']) {
        (rest, 1024 * 1024usize)
    } else if let Some(rest) = s.strip_suffix(['G', 'g']) {
        (rest, 1024 * 1024 * 1024usize)
    } else {
        (s, 1usize)
    };
    let n: usize = digits.trim().parse().ok()?;
    let bytes = n.checked_mul(mult)?;
    (bytes > 0).then_some(bytes)
}

/// Hints the CPU to pull the cache line holding `ptr` into L1 for reading.
///
/// A prefetch never faults, not even on an invalid or dangling address, so
/// this is safe for any pointer value; compute addresses past the end of an
/// allocation with `wrapping_add`, never `add`. Targets other than x86-64
/// and AArch64 get a no-op.
#[inline(always)]
pub fn prefetch_read<T>(ptr: *const T) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: PREFETCHT0 is a hint that cannot fault (SSE is baseline on
    // x86-64). Newer toolchains may treat the intrinsic as safe.
    #[allow(unused_unsafe)]
    unsafe {
        use std::arch::x86_64::{_mm_prefetch, _MM_HINT_T0};
        _mm_prefetch::<_MM_HINT_T0>(ptr as *const i8);
    }
    #[cfg(target_arch = "aarch64")]
    // SAFETY: PRFM is a hint that cannot fault, reads no register other than
    // the address and writes neither memory nor flags.
    unsafe {
        std::arch::asm!(
            "prfm pldl1keep, [{ptr}]",
            ptr = in(reg) ptr,
            options(nostack, preserves_flags, readonly)
        );
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    let _ = ptr;
}

/// [`prefetch_read`] of the address that `address_of` makes of each of `items`, eight at a
/// time: next to no instruction then counts items, where LLVM would leave one or two each.
#[inline(always)]
pub fn prefetch_each<T: Copy, P>(items: &[T], address_of: impl Fn(T) -> *const P) {
    let (eights, rest) = items.as_chunks::<8>();
    for items in eights {
        for &item in items {
            prefetch_read(address_of(item));
        }
    }
    for &item in rest {
        prefetch_read(address_of(item));
    }
}

#[cfg(test)]
mod tests {
    use super::{
        l2_cache_bytes, parse_sysfs_cache_size, prefetch_each, prefetch_read, MAX_L2_CACHE_BYTES,
        MIN_L2_CACHE_BYTES,
    };

    #[test]
    fn prefetch_accepts_any_address() {
        let data = [1u64; 4];
        prefetch_read(data.as_ptr());
        prefetch_read(data.as_ptr().wrapping_add(1 << 20));
        prefetch_read(std::ptr::null::<u64>());
        assert_eq!(data[0], 1);
    }

    #[test]
    fn each_item_has_its_hint() {
        use std::cell::RefCell;
        for len in [0usize, 1, 7, 8, 9, 23] {
            let items: Vec<usize> = (0..len).collect();
            let seen = RefCell::new(Vec::new());
            prefetch_each(&items, |item| {
                seen.borrow_mut().push(item);
                std::ptr::without_provenance::<u8>(item)
            });
            assert_eq!(seen.into_inner(), items);
        }
    }

    #[test]
    fn l2_cache_bytes_is_in_bounds_and_stable() {
        let first = l2_cache_bytes();
        let second = l2_cache_bytes();
        assert_eq!(first, second);
        assert!(
            (MIN_L2_CACHE_BYTES..=MAX_L2_CACHE_BYTES).contains(&first),
            "unexpected L2 size: {first}"
        );
    }

    #[test]
    fn parse_sysfs_cache_size_handles_units_and_invalid_inputs() {
        assert_eq!(parse_sysfs_cache_size("1024K\n"), Some(1024 * 1024));
        assert_eq!(parse_sysfs_cache_size("256k"), Some(256 * 1024));
        assert_eq!(parse_sysfs_cache_size("2M"), Some(2 * 1024 * 1024));
        assert_eq!(parse_sysfs_cache_size("1G"), Some(1024 * 1024 * 1024));
        assert_eq!(parse_sysfs_cache_size("524288"), Some(524_288));
        assert_eq!(parse_sysfs_cache_size("0K"), None);
        assert_eq!(parse_sysfs_cache_size(""), None);
        assert_eq!(parse_sysfs_cache_size("abcK"), None);
    }

    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    #[test]
    fn apple_silicon_perflevel0_l2_cache_size_parses_and_matches_l2_cache_bytes() {
        let perf0 = super::query_sysctl_size(b"hw.perflevel0.l2cachesize\0")
            .expect("hw.perflevel0.l2cachesize must parse on macOS AArch64");
        assert!(perf0 >= MIN_L2_CACHE_BYTES);
        assert_eq!(
            l2_cache_bytes(),
            perf0.clamp(MIN_L2_CACHE_BYTES, MAX_L2_CACHE_BYTES)
        );
    }
}

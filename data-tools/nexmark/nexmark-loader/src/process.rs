// Copyright 2026 The Drasi Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The loader's own CPU time and peak memory, to show whether it could have
//! limited the measured throughput.

fn usage() -> Option<libc::rusage> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: getrusage fills the struct it is given and reports failure by
    // its return value.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    // SAFETY: zero-initialised and filled by a successful call.
    (rc == 0).then(|| unsafe { usage.assume_init() })
}

/// User plus system CPU seconds used by this process so far.
pub fn cpu_seconds() -> f64 {
    usage().map_or(0.0, |u| {
        let seconds = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
        seconds(u.ru_utime) + seconds(u.ru_stime)
    })
}

/// Peak resident memory of this process.
pub fn max_rss_bytes() -> u64 {
    // ru_maxrss is in bytes on macOS and in kilobytes on Linux.
    let unit = if cfg!(target_os = "macos") { 1 } else { 1024 };
    usage().map_or(0, |u| u.ru_maxrss.max(0) as u64 * unit)
}

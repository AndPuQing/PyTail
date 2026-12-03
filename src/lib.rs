#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Configure the mimalloc global allocator. Call at the top of `main`, before
/// meaningful allocations.
///
/// The bundled mimalloc v3 (libmimalloc-sys 0.1.47) delays purging of freed
/// pages: `mi_option_purge_delay` (ms) multiplied by `mi_option_arena_purge_mult`
/// (default 10) gates when an arena's fully free pages are decommitted back to
/// the OS. A caching proxy churns large short-lived allocations on every
/// upstream page fetch/parse/render (e.g. PyTorch flat-index pages that exceed
/// the hot-cache per-entry cap and are served once, then dropped). With the
/// default delay that memory stays resident indefinitely and RSS drifts to
/// several hundred MB. Setting the purge delay to 0 returns freed pages
/// promptly, keeping RSS proportional to the live cache.
///
/// `MI_OPTION_PURGE_DELAY` is the position of `mi_option_purge_delay` in the
/// bundled mimalloc `mi_option_e` enum — re-verify it if libmimalloc-sys is
/// bumped to a mimalloc release with a re-ordered option list.
///
/// No-op where mimalloc is not the global allocator (`msvc`), so the symbol is
/// never referenced there.
#[cfg(not(target_env = "msvc"))]
pub fn init_mimalloc() {
    // mimalloc v3 declares `void mi_option_set(mi_option_t option, long value)`:
    // `mi_option_t` is `int`, and `long` is 32-bit on Windows and 32-bit Linux
    // but 64-bit on 64-bit Linux/macOS. `c_int`/`c_long` match it per target.
    unsafe extern "C" {
        fn mi_option_set(option: core::ffi::c_int, value: core::ffi::c_long);
    }
    const MI_OPTION_PURGE_DELAY: core::ffi::c_int = 15;
    unsafe { mi_option_set(MI_OPTION_PURGE_DELAY, 0) };
}

/// No-op: mimalloc is not the global allocator here (see the `global_allocator`
/// above), so there is nothing to configure.
#[cfg(target_env = "msvc")]
pub fn init_mimalloc() {}

pub mod cache;
pub mod config;
pub mod hot_cache;
pub mod range;
pub mod server;
pub mod simple;
pub mod upstream;

use crate::common::threads::{ThreadRole, YieldMode, current_role, yield_gil};
use std::cell::Cell;
use std::ffi::{CStr, CString};
use std::os::raw::c_int;
use std::time::{Duration, Instant};
use valkey_module::{
    Context, ContextFlags, RedisModule_GetSelectedDb, RedisModule_SelectDb, Status, ValkeyError,
    ValkeyModule_GetServerInfo, ValkeyModule_ServerInfoGetFieldSigned, ValkeyModuleCtx,
    ValkeyModuleServerInfoData, ValkeyResult, ValkeyString, raw,
};

/// Build a `ValkeyString` from raw key bytes without going through `CString`.
///
/// `Context::create_string` funnels its argument through `CString::new(..).unwrap()`, so any
/// byte string holding an interior NUL panics. Valkey key names are binary-safe, so that is not
/// a corrupt-input-only concern: `TS.CREATE "a\0b"` is a legal key, and the same bytes come back
/// out of an RDB, a `RESTORE`, a rename, or the postings index. Worse, most of those paths run
/// inside a keyspace-notification or data-type callback, which is `extern "C"` and cannot unwind
/// — the panic becomes an `abort`, taking the whole server down with it.
///
/// Every conversion of keyspace-derived or client-supplied bytes into a `ValkeyString` must go
/// through here: key names, and label names and values (a label name may hold a NUL; the
/// replicated `TS.CREATE` carries both). `create_string` stays fine for module-authored literals
/// and formatted numbers.
pub fn create_key_string(ctx: &Context, key: &[u8]) -> ValkeyString {
    ValkeyString::create_from_slice(ctx.ctx, key)
}

/// Render a binary key name for a log line or an error message.
///
/// Lossy on purpose, and only for human-readable diagnostics: a key holding a non-UTF-8 byte
/// still has to appear in a message somehow. Never build a client reply out of this — reply with
/// the raw bytes (`reply_with_slice`) so the caller gets back exactly the name it used.
pub fn key_for_display(key: &[u8]) -> std::borrow::Cow<'_, str> {
    String::from_utf8_lossy(key)
}

// Safety: RedisModule_GetSelectedDb is safe to call
pub fn get_current_db(ctx: &Context) -> i32 {
    unsafe { RedisModule_GetSelectedDb.unwrap()(ctx.ctx) }
}

pub fn set_current_db(ctx: &Context, db: i32) -> Status {
    // Safety: RedisModule_SelectDb is safe to call. It is a bug in the valkey_module
    // if the function is not available.
    unsafe {
        match RedisModule_SelectDb.unwrap()(ctx.ctx, db) {
            0 => Status::Ok,
            _ => Status::Err,
        }
    }
}

#[inline]
pub fn is_aof_client(client_id: u64) -> bool {
    client_id == u64::MAX
}

pub fn is_real_user_client(ctx: &Context) -> bool {
    let client_id = ctx.get_client_id();
    if client_id == 0 || is_aof_client(client_id) {
        return false;
    }
    if ctx.get_flags().contains(ContextFlags::REPLICATED) {
        return false;
    }
    true
}

/// Whether this server is a replica.
///
/// Server-level state, not client state: `RM_GetContextFlags` reads it from the server, so this
/// is valid from a detached/thread-safe context as well as from a command context. Used to keep
/// a cluster fanout write from being applied locally when the coordinator's cluster map is stale
/// enough to have addressed us as a primary (see `MDelFanoutCommand::get_local_response`).
#[inline]
pub fn is_replica(ctx: &Context) -> bool {
    ctx.get_flags().contains(ContextFlags::SLAVE)
}

/// Whether the current execution context forbids blocking the client — inside `MULTI`, a Lua
/// script, or a nested module call.
///
/// This must be consulted before every `RM_BlockClientOnKeys*` call. It is not a defensive check:
/// the server asserts `!deny_blocking || (islua || ismulti)` inside `moduleBlockClient` and aborts
/// the process when it fails.
#[inline]
pub fn is_blocking_denied(ctx: &Context) -> bool {
    ctx.get_flags().contains(ContextFlags::DENY_BLOCKING)
}

pub fn get_server_info(ctx: &Context, section: &str) -> *mut ValkeyModuleServerInfoData {
    let info_fn = unsafe { ValkeyModule_GetServerInfo.unwrap() };
    let context = ctx.ctx as *mut ValkeyModuleCtx;
    let section_cstr = CString::new(section).expect("Failed to convert section to CString");
    unsafe { info_fn(context, section_cstr.as_ptr()) }
}

fn get_server_info_field_signed(
    info: *mut ValkeyModuleServerInfoData,
    field: &str,
) -> ValkeyResult<i64> {
    let get_signed_field_fn = unsafe {
        ValkeyModule_ServerInfoGetFieldSigned
            .expect("Failed to get ValkeyModule_ServerInfoGetFieldSigned")
    };
    let mut ignored: c_int = 0;
    unsafe {
        let field_value = CString::new(field).expect("Failed to convert field to CString");
        let res = get_signed_field_fn(info, field_value.as_ptr(), &mut ignored);
        if ignored != 0 {
            let msg = format!("Field '{field}' not found in server info");
            return Err(ValkeyError::String(msg));
        }
        Ok(res)
    }
}

pub fn register_server_event_handler(
    ctx: &Context,
    server_event: u64,
    inner_callback: raw::RedisModuleEventCallback,
) -> Result<(), ValkeyError> {
    let res = unsafe {
        raw::RedisModule_SubscribeToServerEvent.unwrap()(
            ctx.ctx,
            raw::RedisModuleEvent {
                id: server_event,
                dataver: 1,
            },
            inner_callback,
        )
    };
    if res != raw::REDISMODULE_OK as i32 {
        return Err(ValkeyError::Str("TSDB: failed subscribing to server event"));
    }

    Ok(())
}

/// `ValkeyModule_NotifyKeyspaceEvent` for a `MODULE`-class event whose name is a
/// compile-time C string. `Context::notify_keyspace_event` takes a `&str` and allocates a
/// `CString` per call; every event this module emits is a literal, so use this instead.
#[inline]
pub fn notify_keyspace_event(ctx: &Context, event: &std::ffi::CStr, key: &ValkeyString) {
    // SAFETY: `ctx` is a live command context, `event` is NUL-terminated by construction and
    // `key` is a live module string; the API copies what it keeps.
    unsafe {
        raw::RedisModule_NotifyKeyspaceEvent.unwrap()(
            ctx.ctx,
            raw::NotifyEvent::MODULE.bits(),
            event.as_ptr(),
            key.inner,
        );
    }
}

pub fn get_available_memory(ctx: &Context) -> Option<i64> {
    // Fetch INFO MEMORY
    let info = get_server_info(ctx, "memory");

    let used_memory: i64 = get_server_info_field_signed(info, "used_memory").ok()?;
    let maxmemory: i64 = get_server_info_field_signed(info, "maxmemory").ok()?;

    // Compute available = maxmemory - used_memory (clamped to >= 0)
    if maxmemory > 0 {
        let diff = maxmemory - used_memory;
        Some(if diff > 0 { diff } else { 0 })
    } else {
        None
    }
}

/// Sent to clients whose commands are not `allow-busy` while a query holds the main thread.
const BUSY_REPLY: &CStr = c"TSDB: a time series query is in progress";

/// A main-thread hook invoked between batches of parallel work.
///
/// Exists so the loops that batch their work depend on *this*, not on [`ClientYielder`]: the
/// batching is ordinary logic worth testing, while the yield behind it is an FFI call into the
/// server's event loop that a unit test cannot make.
pub trait BatchBoundary {
    fn reached(&self);
}

impl BatchBoundary for ClientYielder<'_> {
    fn reached(&self) {
        self.maybe_yield();
    }
}

/// Offers the main thread back to the server during a long command ([`yield_gil`]), so that a
/// long filtered query is slow for one client instead of a stall for every client.
///
/// **Why this is safe despite open `SeriesGuard`s.** A [`crate::series::SeriesGuard`] is a raw
/// pointer into the keyspace, and the materialization loop holds one per matched series across
/// the yield, so anything that freed a `TimeSeries` during it would leave those dangling. On
/// the main thread nothing can. Only `allow-busy` commands may run (verified with
/// `COMMAND INFO` on Valkey 9.0): none of them deletes or writes a key, and no `TS.*` command
/// is among them, so none re-enters the postings lock either. The module's own trim and sweep
/// passes are time events, which a yield does not process. Measured on 9.0.4: a `DEL` sent
/// during a yielding `TS.MRANGE` comes back `-BUSY` with [`BUSY_REPLY`].
///
/// **Main thread only.** Elsewhere a yield may release the GIL, and a guard held across that can
/// dangle, so [`Self::from_config`] gives none to a fan-out share.
///
/// **Never inside `MULTI` or a script.** The server asserts that no client command is processed
/// while `EXEC` runs (`!server.in_exec` in `processCommand`), so a yield there aborts it as
/// soon as another client sends anything.
///
/// The argument rests on the server's `allow-busy` set, which this module cannot enforce, so
/// `ts-query-yield-interval-ms` ships at `0` (never yield), and raising it is an operator's
/// decision. The server yields only once `busy-reply-threshold` (default 5 s) has passed.
pub struct ClientYielder<'a> {
    ctx: &'a Context,
    interval: Duration,
    last: Cell<Instant>,
}

impl<'a> ClientYielder<'a> {
    /// A yielder for this command, or `None` when `ts-query-yield-interval-ms` is `0`, the
    /// caller is not on the main thread, or the command runs inside `MULTI` or a script. With `None` the caller makes no yield checks at all.
    pub fn from_config(ctx: &'a Context) -> Option<Self> {
        if current_role() != ThreadRole::Main || is_blocking_denied(ctx) {
            return None;
        }
        crate::config::query_yield_interval().map(|interval| Self {
            ctx,
            interval,
            last: Cell::new(Instant::now()),
        })
    }

    /// Yield if at least `interval` has passed since the last yield, else do nothing.
    ///
    /// Cheap enough to call between batches: one `Instant::now()` and a comparison.
    pub fn maybe_yield(&self) {
        let now = Instant::now();
        if now.duration_since(self.last.get()) < self.interval {
            return;
        }
        self.last.set(now);
        yield_gil(self.ctx, YieldMode::Clients, Some(BUSY_REPLY));
    }
}

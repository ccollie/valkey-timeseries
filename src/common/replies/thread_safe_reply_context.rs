use crate::common::logging::log_warning;
use crate::common::replies::{IntoRawCtx, ReplyContext, is_resp3_client, reply};
use crate::common::sync::lock;
use crate::common::threads::GilToken;
use crate::error_consts;
use std::borrow::Borrow;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::ops::Deref;
use std::os::raw::{c_int, c_longlong};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use valkey_module::logging::ValkeyLogLevel;
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyValue, raw};

/// The disconnect flag of every watched blocked client ([`DisconnectWatch`]), by its handle.
/// The server reports a disconnect with the handle alone, so this is how the callback finds
/// the flag; the handle's private data would do too, but the server writes that from the
/// thread that unblocks the client, which can race the callback reading it.
///
/// An entry lives from [`DisconnectWatch::new`] until [`DisconnectWatch::forget`], which runs
/// before the client is unblocked, and the server frees a handle only after that, so a handle
/// never names two clients here.
static DISCONNECTED: LazyLock<Mutex<HashMap<usize, Watched>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// What runs when a watched client disconnects: on the main thread, with the GIL held, while
/// the client is still blocked. It may unblock the client.
pub(crate) type DisconnectHook = Box<dyn FnOnce(&Context) + Send>;

struct Watched {
    flag: Arc<AtomicBool>,
    hook: Option<DisconnectHook>,
}

/// Runs on the main thread when a blocked client's connection closes (the peer went away, or
/// `CLIENT KILL`), never for a client unblocked normally or timed out.
unsafe extern "C" fn on_disconnect(
    ctx: *mut raw::RedisModuleCtx,
    bc: *mut raw::RedisModuleBlockedClient,
) {
    let hook = lock(&DISCONNECTED)
        .get_mut(&(bc as usize))
        .and_then(|watched| {
            watched.flag.store(true, Ordering::Relaxed);
            watched.hook.take()
        });
    // Outside the registry lock: a hook that unblocks the client forgets it, which takes it.
    // A panic must not unwind into the server, which would abort it. The flag is already set,
    // so the work answering the client still stops; the hook's captures drop as it unwinds.
    if let Some(hook) = hook
        && catch_unwind(AssertUnwindSafe(|| hook(&Context::new(ctx)))).is_err()
    {
        log_warning("blocked client disconnect hook panicked");
    }
}

/// Learns that a blocked client disconnected: nobody will read its reply, so the work
/// answering it can stop, and the reply need not be built.
///
/// The server still has to be told the client is done: the handle must be unblocked as usual,
/// and [`Self::forget`] called first, since the server may reuse the handle's address for
/// another blocked client once this one is unblocked.
pub(crate) struct DisconnectWatch {
    bc: usize,
    flag: Arc<AtomicBool>,
    watching: bool,
}

impl DisconnectWatch {
    /// Installs the disconnect callback on `bc`. Main thread only: the server calls that
    /// callback from the main thread, and the handle must be registered before it can run.
    pub(crate) fn new(bc: *mut raw::RedisModuleBlockedClient) -> Self {
        let flag = Arc::new(AtomicBool::new(false));
        let watching = !bc.is_null();
        if watching {
            let watched = Watched {
                flag: Arc::clone(&flag),
                hook: None,
            };
            lock(&DISCONNECTED).insert(bc as usize, watched);
            unsafe { raw::RedisModule_SetDisconnectCallback.unwrap()(bc, Some(on_disconnect)) };
        }
        Self {
            bc: bc as usize,
            flag,
            watching,
        }
    }

    /// The flag the callback sets; it stays readable after [`Self::forget`].
    pub(crate) fn flag(&self) -> &AtomicBool {
        &self.flag
    }

    /// Whether the client has disconnected.
    pub(crate) fn is_disconnected(&self) -> bool {
        self.flag.load(Ordering::Relaxed)
    }

    /// Runs `hook` should the client disconnect, in place of any hook set before. Main thread
    /// only, so it cannot race the callback; a watch already forgotten drops `hook` unrun.
    pub(crate) fn on_disconnect(&self, hook: DisconnectHook) {
        let stale = match lock(&DISCONNECTED).get_mut(&self.bc) {
            Some(watched) if self.watching => watched.hook.replace(hook),
            _ => Some(hook),
        };
        // Outside the registry lock: a hook's captures run arbitrary drops.
        drop(stale);
    }

    /// Stops watching. Must run before the client is unblocked; idempotent.
    pub(crate) fn forget(&mut self) {
        if std::mem::take(&mut self.watching) {
            let watched = lock(&DISCONNECTED).remove(&self.bc);
            // Outside the registry lock, for the same reason.
            drop(watched);
        }
    }
}

impl Drop for DisconnectWatch {
    fn drop(&mut self) {
        self.forget();
    }
}

/// A lightweight "fork" of the BlockedClient in `valkey_module` to allow raw client replies from background threads
/// without needing to lock the context. This is safe, since the Valkey modules API does not require locking for
/// `Reply` functions,
///
/// A blocked client must be answered before it is unblocked: the server delivers only what was
/// written to the client's thread-safe context, and unblocking with nothing written leaves the
/// client waiting forever (or, if it pipelines, reading the next command's reply as this one's).
/// So a handle dropped before anyone took responsibility for the reply (a job that panicked, or
/// one the executor dropped without running) answers with an error itself. After a timeout
/// the server has already answered and discards that error, as it discards any late reply.
pub struct BlockedClient {
    /// Never null: [`block_client`] hands out no handle the server refused.
    pub(crate) inner: *mut raw::RedisModuleBlockedClient,
    /// Set by the server-side timeout callback (see [`block_client_with_timeout`]).
    /// `None` when the client was blocked without a timeout.
    timed_out: Option<Arc<AtomicBool>>,
    /// Whether a reply has been written or handed to a writer.
    answered: bool,
    /// Whether the client negotiated RESP3, read on the main thread when it was blocked: the
    /// reply is written from another thread, where the server cannot be asked.
    resp3: bool,
    /// Reports the client's disconnect: nobody will read the reply, so the work answering it
    /// can stop.
    disconnect: DisconnectWatch,
}

/// Blocked clients that were given a timeout, keyed by their handle, so the timeout
/// callback — a plain `extern "C"` fn with no captured state — can find the flag to raise
/// and the error text to answer with. Entries live from `block_client_with_timeout` until
/// the [`BlockedClient`] is dropped.
static TIMEOUT_WATCHERS: LazyLock<Mutex<HashMap<usize, TimeoutWatcher>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

struct TimeoutWatcher {
    timed_out: Arc<AtomicBool>,
    error: &'static str,
}

/// Runs on the main thread when a blocked client's timeout elapses. The server has already
/// detached the real client from the handle by the time the worker finishes, so whatever the
/// worker replies later is discarded; this reply is the one the client sees.
extern "C" fn blocked_client_timeout(
    ctx: *mut raw::RedisModuleCtx,
    _argv: *mut *mut raw::RedisModuleString,
    _argc: c_int,
) -> c_int {
    let handle = unsafe { raw::RedisModule_GetBlockedClientHandle.unwrap()(ctx) };
    let error = TIMEOUT_WATCHERS
        .lock()
        .ok()
        .and_then(|watchers| {
            watchers.get(&(handle as usize)).map(|w| {
                w.timed_out.store(true, Ordering::SeqCst);
                w.error
            })
        })
        .unwrap_or(BLOCKED_CLIENT_TIMEOUT_ERROR);
    Context::new(ctx).reply_error_string(error);
    raw::REDISMODULE_OK as c_int
}

const BLOCKED_CLIENT_TIMEOUT_ERROR: &str = "TSDB: command timed out before the result was ready";

// We need to be able to send the inner pointer to another thread
unsafe impl Send for BlockedClient {}

impl BlockedClient {
    /// Whether the server has already answered this client with a timeout error.
    /// A worker should skip side effects (such as a `STORE` write) once this is set,
    /// since the client has been told the command failed.
    pub fn is_timed_out(&self) -> bool {
        self.timed_out
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::SeqCst))
    }
}

impl Drop for BlockedClient {
    fn drop(&mut self) {
        // Before the unblock, after which the server may free the handle and reuse its address.
        self.disconnect.forget();
        if self.timed_out.is_some()
            && let Ok(mut watchers) = TIMEOUT_WATCHERS.lock()
        {
            watchers.remove(&(self.inner as usize));
        }
        unsafe {
            if !self.answered {
                let ctx = raw::RedisModule_GetThreadSafeContext.unwrap()(self.inner);
                reply_no_reply_written(ctx);
                raw::RedisModule_FreeThreadSafeContext.unwrap()(ctx);
            }
            raw::RedisModule_UnblockClient.unwrap()(self.inner, ptr::null_mut());
        }
    }
}

/// Answers a blocked client whose worker never wrote a reply.
fn reply_no_reply_written(ctx: *mut raw::RedisModuleCtx) {
    let _ = Context::new(ctx).reply(Err(ValkeyError::Str(error_consts::NO_REPLY_WRITTEN)));
}

/// Blocks the client of `ctx` until the returned handle is dropped, with no timeout: the work
/// answering it runs to the end unless the client disconnects first, which
/// [`ThreadSafeReplyContext::disconnected`] reports. Main thread only.
///
/// `None` when the server refuses to block the client (one already blocked, a client that is
/// not a normal one, a temporary module context). Nothing has been written to it then, so the
/// caller must answer it inline: returning no reply would leave it waiting forever.
pub(crate) fn block_client(ctx: &Context) -> Option<BlockedClient> {
    let inner = unsafe {
        raw::RedisModule_BlockClient.unwrap()(
            ctx.ctx, // ctx
            None,    // reply_func
            None,    // timeout_func
            None, 0,
        )
    };
    if inner.is_null() {
        return None;
    }
    Some(BlockedClient {
        inner,
        timed_out: None,
        answered: false,
        resp3: is_resp3_client(ctx),
        disconnect: DisconnectWatch::new(inner),
    })
}

/// Block the calling client with a server-enforced deadline.
///
/// `timeout_ms == 0` means no deadline, exactly like [`block_client`]. Otherwise, once
/// `timeout_ms` elapses the server replies to the client with `error` and marks the
/// returned handle as timed out ([`BlockedClient::is_timed_out`]). The worker still owns
/// the handle and must let it drop as usual; its own reply is then discarded by the server.
///
/// The deadline starts now, so time spent queued behind other jobs counts against it.
///
/// `None` when the server refuses to block the client, as for [`block_client`].
pub(crate) fn block_client_with_timeout(
    ctx: &Context,
    timeout_ms: u64,
    error: &'static str,
) -> Option<BlockedClient> {
    if timeout_ms == 0 {
        return block_client(ctx);
    }
    let blocked_client = unsafe {
        raw::RedisModule_BlockClient.unwrap()(
            ctx.ctx,
            None,
            Some(blocked_client_timeout),
            None,
            timeout_ms as c_longlong,
        )
    };
    if blocked_client.is_null() {
        return None;
    }
    let timed_out = Arc::new(AtomicBool::new(false));
    // Timeouts are delivered on the main thread after this command handler returns, so
    // the watcher is always registered before the callback can look for it.
    if let Ok(mut watchers) = TIMEOUT_WATCHERS.lock() {
        watchers.insert(
            blocked_client as usize,
            TimeoutWatcher {
                timed_out: Arc::clone(&timed_out),
                error,
            },
        );
    }
    Some(BlockedClient {
        inner: blocked_client,
        timed_out: Some(timed_out),
        answered: false,
        resp3: is_resp3_client(ctx),
        disconnect: DisconnectWatch::new(blocked_client),
    })
}

pub struct ThreadSafeReplyContext {
    pub(crate) ctx: *mut raw::RedisModuleCtx,
    blocked_client: BlockedClient,
    /// Set once a reply is written or a [`ReplyContext`] is handed out. If it is still unset
    /// when this is dropped, the client is answered with an error (see [`BlockedClient`]).
    ///
    /// A writer that panics after starting its reply leaves a partial reply that nothing
    /// here can repair; this covers the far likelier failure, before any reply.
    answered: AtomicBool,
}

/// Holds the GIL for a [`ThreadSafeReplyContext`] and derefs to its context. Borrows the
/// context rather than owning it, so dropping the guard only releases the lock.
///
/// Taken through a [`GilToken`], so it is checked like every other GIL acquisition (no pool
/// worker, no re-entry: R1 in `common::threads`).
pub struct ContextGuard<'a> {
    ctx: Context,
    /// Dropped, clearing the thread's GIL mark, just before the lock is released.
    token: Option<GilToken>,
    _owner: PhantomData<&'a ThreadSafeReplyContext>,
}

impl Drop for ContextGuard<'_> {
    fn drop(&mut self) {
        drop(self.token.take());
        unsafe {
            raw::RedisModule_ThreadSafeContextUnlock.unwrap()(self.ctx.ctx);
        };
    }
}

impl Deref for ContextGuard<'_> {
    type Target = Context;

    fn deref(&self) -> &Self::Target {
        &self.ctx
    }
}

impl Borrow<Context> for ContextGuard<'_> {
    fn borrow(&self) -> &Context {
        &self.ctx
    }
}

/// SAFETY: a thread-safe context belongs to one blocked client and may be used from any one
/// thread at a time; the Valkey modules API does not require locking for `Reply` functions.
/// Moving it to the thread that writes the reply is sound. Sharing it is not: two threads
/// writing replies through one `&ThreadSafeReplyContext` would interleave them. So `Send`
/// only; nothing needs `Sync`.
unsafe impl Send for ThreadSafeReplyContext {}

impl ThreadSafeReplyContext {
    /// Takes over answering `blocked_client` on the calling thread. From here until the
    /// context drops counts as the command's own time, so `INFO commandstats`, latency
    /// tracking and the slow log see the work done off the main thread; the time the client
    /// spent queued does not count, as a blocking command's wait never does.
    #[must_use]
    pub fn with_blocked_client(blocked_client: BlockedClient) -> Self {
        // SAFETY: `inner` is a live, non-null handle (see `block_client`) until the
        // `BlockedClient` drops, which `self` owns.
        let ctx = unsafe {
            raw::RedisModule_BlockedClientMeasureTimeStart.unwrap()(blocked_client.inner);
            raw::RedisModule_GetThreadSafeContext.unwrap()(blocked_client.inner)
        };
        Self {
            ctx,
            blocked_client,
            answered: AtomicBool::new(false),
        }
    }

    /// Set once the client has disconnected: the reply will not be read, so the work can
    /// stop.
    pub(crate) fn disconnected(&self) -> &AtomicBool {
        self.blocked_client.disconnect.flag()
    }

    /// The Valkey modules API does not require locking for `Reply` functions,
    /// so we pass through its functionality directly. `Ok(NoReply)` writes nothing, so it
    /// leaves the client unanswered.
    #[allow(clippy::must_use_candidate)]
    pub fn reply(&self, r: ValkeyResult) -> raw::Status {
        if !matches!(r, Ok(ValkeyValue::NoReply)) {
            self.answered.store(true, Ordering::Relaxed);
        }
        reply(self.ctx, r)
    }

    /// See [`BlockedClient::is_timed_out`].
    pub fn is_timed_out(&self) -> bool {
        self.blocked_client.is_timed_out()
    }

    /// A context to write the reply through, usable only while `self` lives (dropping `self`
    /// frees the server context it writes to). The caller takes responsibility for writing
    /// the reply: the client counts as answered from here.
    pub fn get_reply_context(&self) -> ReplyContext<'_> {
        self.answered.store(true, Ordering::Relaxed);
        ReplyContext::with_protocol(self.ctx, self.blocked_client.resp3)
    }

    /// All non-reply APIs require locking, so we mirror
    /// `valkey_module::ThreadSafeContext::lock` semantics.
    ///
    /// The guard runs calls against this blocked client's own context, not a detached one:
    /// only this context has the client's selected db, so key writes land in the right db
    /// and `RM_Replicate` propagates them with the right `SELECT`.
    #[track_caller]
    pub fn lock(&self) -> ContextGuard<'_> {
        let (token, ()) = GilToken::take(|| unsafe {
            raw::RedisModule_ThreadSafeContextLock.unwrap()(self.ctx);
        });
        ContextGuard {
            ctx: Context::new(self.ctx),
            token: Some(token),
            _owner: PhantomData,
        }
    }

    /// Log a message at the specified `level` using the underlying context.
    pub fn log(&self, level: ValkeyLogLevel, message: &str) {
        Context::new(self.ctx).log(level, message);
    }

    pub fn log_warning(&self, message: &str) {
        self.log(ValkeyLogLevel::Warning, message);
    }
}

impl Drop for ThreadSafeReplyContext {
    fn drop(&mut self) {
        if !self.answered.load(Ordering::Relaxed) {
            reply_no_reply_written(self.ctx);
        }
        unsafe {
            raw::RedisModule_BlockedClientMeasureTimeEnd.unwrap()(self.blocked_client.inner);
            raw::RedisModule_FreeThreadSafeContext.unwrap()(self.ctx);
        }
        // Answered above if it was not already; the handle must not answer again.
        self.blocked_client.answered = true;
    }
}

impl IntoRawCtx for &ThreadSafeReplyContext {
    /// Writing through the raw context is answering too: the caller takes responsibility for
    /// the reply, so the drop must not add an error after it.
    fn into_raw(self) -> *mut raw::RedisModuleCtx {
        self.answered.store(true, Ordering::Relaxed);
        self.ctx
    }
}

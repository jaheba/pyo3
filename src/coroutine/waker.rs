use crate::sync::PyOnceLock;
use crate::types::PyCFunction;
use crate::types::any::PyAnyMethods;
use crate::{Bound, Py, PyAny, PyResult, Python, intern, wrap_pyfunction};
use alloc::sync::Arc;
use alloc::task::Wake;
use core::sync::atomic::{AtomicBool, Ordering};
#[cfg(not(wip_feature_std))]
use parking_lot::RwLock;
use pyo3_macros::pyfunction;
#[cfg(wip_feature_std)]
use std::sync::RwLock;

/// The loop can finish while a worker is still inside call_soon_threadsafe.
/// Close admission before waiting for those workers to detach from Python.
pub(super) struct WakeGuard {
    closing: AtomicBool,
    active: RwLock<()>,
    #[cfg(wip_feature_std)]
    pid: u32,
    #[cfg(wip_feature_std)]
    child: PyOnceLock<Arc<WakeGuard>>,
}

impl WakeGuard {
    pub(super) fn get(py: Python<'_>) -> PyResult<&'static Self> {
        static WAKES: PyOnceLock<Arc<WakeGuard>> = PyOnceLock::new();
        let guard = Self::get_or_register(py, &WAKES)?;
        #[cfg(wip_feature_std)]
        let guard = guard.for_process(py)?;
        if guard.closing.load(Ordering::Acquire) {
            return Err(crate::exceptions::PyRuntimeError::new_err(
                "cannot poll a coroutine during interpreter shutdown",
            ));
        }
        Ok(guard)
    }

    // A fork can leave the parent's lock held by a vanished thread. Each
    // child needs its own lock and hook, even when it inherits the parent's.
    #[cfg(wip_feature_std)]
    fn for_process(&self, py: Python<'_>) -> PyResult<&Self> {
        let mut guard = self;
        while guard.pid != std::process::id() {
            guard = Self::get_or_register(py, &guard.child)?;
        }
        Ok(guard)
    }

    fn get_or_register<'a>(py: Python<'_>, slot: &'a PyOnceLock<Arc<Self>>) -> PyResult<&'a Self> {
        if let Some(guard) = slot.get(py) {
            return Ok(guard);
        }
        // Do not hold the initialization lock while importing or calling Python.
        // Concurrent first polls can register extra hooks, each with an idle lock.
        let guard = Arc::new(Self {
            closing: AtomicBool::new(false),
            active: RwLock::new(()),
            #[cfg(wip_feature_std)]
            pid: std::process::id(),
            #[cfg(wip_feature_std)]
            child: PyOnceLock::new(),
        });
        let hook = ExitHook(guard.clone());
        let callback = PyCFunction::new_closure(py, None, None, move |args, _| {
            hook.close(args.py());
        })?;
        py.import("atexit")?.call_method1("register", (callback,))?;
        let _ = slot.set(py, guard);
        Ok(slot.get(py).unwrap())
    }
}

struct ExitHook(Arc<WakeGuard>);

impl ExitHook {
    fn close(&self, py: Python<'_>) {
        #[cfg(wip_feature_std)]
        if self.0.pid != std::process::id() {
            return;
        }
        self.0.closing.store(true, Ordering::Release);
        py.detach(|| drop(self.0.active.write()));
    }
}

impl Drop for ExitHook {
    fn drop(&mut self) {
        // CPython can clear a hook registered during atexit without calling it.
        if !self.0.closing.load(Ordering::Acquire) {
            Python::try_attach(|py| self.close(py));
        }
    }
}

/// Lazy `asyncio.Future` wrapper, implementing [`Wake`] by calling `Future.set_result`.
///
/// asyncio future is let uninitialized until [`initialize_future`][1] is called.
/// If [`wake`][2] is called before future initialization (during Rust future polling),
/// [`initialize_future`][1] will return `None` (it is roughly equivalent to `asyncio.sleep(0)`)
///
/// [1]: AsyncioWaker::initialize_future
/// [2]: AsyncioWaker::wake
pub struct AsyncioWaker {
    inner: PyOnceLock<Option<LoopAndFuture>>,
    guard: &'static WakeGuard,
}

impl AsyncioWaker {
    pub(super) fn new(guard: &'static WakeGuard) -> Self {
        Self {
            inner: PyOnceLock::new(),
            guard,
        }
    }

    pub(super) fn reset(&mut self, guard: &'static WakeGuard) {
        self.guard = guard;
        self.inner.take();
    }

    pub(super) fn initialize_future<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<Option<&Bound<'py, PyAny>>> {
        let init = || LoopAndFuture::new(py).map(Some);
        let loop_and_future = self.inner.get_or_try_init(py, init)?.as_ref();
        Ok(loop_and_future.map(|LoopAndFuture { future, .. }| future.bind(py)))
    }
}

impl Wake for AsyncioWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref()
    }

    fn wake_by_ref(self: &Arc<Self>) {
        #[cfg(wip_feature_std)]
        if self.guard.pid != std::process::id() {
            return;
        }
        // Never block a recursive wake behind the exit hook's write lock.
        #[cfg(wip_feature_std)]
        let Ok(_active) = self.guard.active.try_read() else {
            return;
        };
        #[cfg(not(wip_feature_std))]
        let Some(_active) = self.guard.active.try_read() else {
            return;
        };
        if self.guard.closing.load(Ordering::Acquire) {
            return;
        }
        Python::try_attach(|py| {
            if let Some(loop_and_future) = self.inner.get_or_init(py, || None) {
                loop_and_future
                    .set_result(py)
                    .expect("unexpected error in coroutine waker");
            }
        });
    }
}

struct LoopAndFuture {
    event_loop: Py<PyAny>,
    future: Py<PyAny>,
}

impl LoopAndFuture {
    fn new(py: Python<'_>) -> PyResult<Self> {
        static GET_RUNNING_LOOP: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
        let import = || -> PyResult<_> {
            let module = py.import("asyncio")?;
            Ok(module.getattr("get_running_loop")?.into())
        };
        let event_loop = GET_RUNNING_LOOP.get_or_try_init(py, import)?.call0(py)?;
        let future = event_loop.call_method0(py, "create_future")?;
        Ok(Self { event_loop, future })
    }

    fn set_result(&self, py: Python<'_>) -> PyResult<()> {
        static RELEASE_WAITER: PyOnceLock<Py<PyCFunction>> = PyOnceLock::new();
        let release_waiter = RELEASE_WAITER.get_or_try_init(py, || {
            wrap_pyfunction!(release_waiter, py).map(Bound::unbind)
        })?;
        // `Future.set_result` must be called in event loop thread,
        // so it requires `call_soon_threadsafe`
        let call_soon_threadsafe = self.event_loop.call_method1(
            py,
            intern!(py, "call_soon_threadsafe"),
            (release_waiter, self.future.bind(py)),
        );
        if let Err(err) = call_soon_threadsafe {
            // `call_soon_threadsafe` will raise if the event loop is closed;
            // instead of catching an unspecific `RuntimeError`, check directly if it's closed.
            let is_closed = self.event_loop.call_method0(py, "is_closed")?;
            if !is_closed.extract(py)? {
                return Err(err);
            }
        }
        Ok(())
    }
}

/// Call `future.set_result` if the future is not done.
///
/// Future can be cancelled by the event loop before being waken.
/// See <https://github.com/python/cpython/blob/main/Lib/asyncio/tasks.py#L452C5-L452C5>
#[pyfunction(crate = "crate")]
fn release_waiter(future: &Bound<'_, PyAny>) -> PyResult<()> {
    let done = future.call_method0(intern!(future.py(), "done"))?;
    if !done.extract::<bool>()? {
        future.call_method1(intern!(future.py(), "set_result"), (future.py().None(),))?;
    }
    Ok(())
}

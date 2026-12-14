//! Coordinate background asyncio wakes with interpreter shutdown.

use crate::exceptions::PyRuntimeError;
use crate::platform::prelude::*;
use crate::platform::sync::nonpoison::Mutex;
use crate::platform::thread::{self, ThreadId};
use crate::sync::PyOnceLock;
use crate::types::{PyAnyMethods, PyCFunction};
use crate::{PyResult, Python};
use core::sync::atomic::{AtomicBool, Ordering};
#[cfg(not(wip_feature_std))]
use parking_lot::Condvar;
#[cfg(wip_feature_std)]
use std::sync::Condvar;

#[cfg(unix)]
fn pid() -> libc::pid_t {
    // SAFETY: getpid has no preconditions and is available without std.
    unsafe { libc::getpid() }
}

/// The loop can finish while a worker is still inside call_soon_threadsafe.
/// Track wakes until they detach, without holding a lock across Python code.
pub(super) struct WakeGuard {
    registered: AtomicBool,
    closing: AtomicBool,
    active: Mutex<Vec<ThreadId>>,
    drained: Condvar,
    #[cfg(unix)]
    pid: libc::pid_t,
    #[cfg(unix)]
    child: PyOnceLock<Box<WakeGuard>>,
}

fn shutdown_error() -> crate::PyErr {
    PyRuntimeError::new_err("cannot poll a coroutine during interpreter shutdown")
}

impl WakeGuard {
    fn new() -> Self {
        Self {
            registered: AtomicBool::new(false),
            closing: AtomicBool::new(false),
            active: Mutex::new(Vec::new()),
            drained: Condvar::new(),
            #[cfg(unix)]
            pid: pid(),
            #[cfg(unix)]
            child: PyOnceLock::new(),
        }
    }

    pub(super) fn get(py: Python<'_>) -> PyResult<&'static Self> {
        static WAKES: PyOnceLock<Box<WakeGuard>> = PyOnceLock::new();
        let guard = Self::get_or_create(py, &WAKES);
        #[cfg(unix)]
        let guard = {
            // A fork can leave the parent's lock held by a vanished thread.
            let mut guard = guard;
            let current = pid();
            while guard.pid != current {
                guard = Self::get_or_create(py, &guard.child);
            }
            guard
        };

        if !guard.registered.load(Ordering::Acquire) && !guard.closing.load(Ordering::Acquire) {
            guard.register(py)?;
        }

        if guard.closing.load(Ordering::Acquire) {
            return Err(shutdown_error());
        }
        Ok(guard)
    }

    fn get_or_create<'a>(py: Python<'_>, slot: &'a PyOnceLock<Box<Self>>) -> &'a Self {
        // Publish the guard without detaching or running Python under
        // the initialization lock. Register the hook separately.
        slot.get(py).unwrap_or_else(|| {
            let _ = slot.set(py, Box::new(Self::new()));
            slot.get(py).unwrap()
        })
    }

    fn register(&'static self, py: Python<'_>) -> PyResult<()> {
        // CPython runs threading shutdown before atexit, while
        // sys.is_finalizing() is still false. A new handler registered
        // from an exit callback might never run. This private flag is only
        // a hint. It can be absent or still false if threading itself was
        // first imported by an exit callback.
        if let Some(shutting_down) = py.import("threading")?.getattr_opt("_SHUTTING_DOWN")? {
            if shutting_down.is_truthy()? {
                return Err(shutdown_error());
            }
        }

        // Importing and registering can re-enter Python. Concurrent first
        // polls may install multiple callbacks, but all close the same guard.
        let hook = ExitHook(self);
        let callback = PyCFunction::new_closure(py, None, None, move |args, _| {
            hook.close(args.py());
        })?;
        py.import("atexit")?
            .call_method1("register", (&callback,))?;
        self.registered.store(true, Ordering::Release);
        Ok(())
    }

    pub(super) fn enter(&self) -> Option<ActiveWake<'_>> {
        #[cfg(unix)]
        if self.pid != pid() {
            return None;
        }

        let mut active = self.active.lock();
        if self.closing.load(Ordering::Acquire) {
            return None;
        }

        let id = thread::current().id();
        active.push(id);
        Some(ActiveWake { guard: self, id })
    }
}

pub(super) struct ActiveWake<'a> {
    guard: &'a WakeGuard,
    id: ThreadId,
}

impl Drop for ActiveWake<'_> {
    fn drop(&mut self) {
        // The loop callback itself may have forked.
        #[cfg(unix)]
        if self.guard.pid != pid() {
            return;
        }

        let mut active = self.guard.active.lock();
        let index = active.iter().rposition(|id| *id == self.id).unwrap();
        active.swap_remove(index);

        if self.guard.closing.load(Ordering::Acquire) {
            self.guard.drained.notify_one();
        }
    }
}

struct ExitHook(&'static WakeGuard);

impl ExitHook {
    fn close(&self, py: Python<'_>) {
        let guard = self.0;
        #[cfg(unix)]
        if guard.pid != pid() {
            return;
        }
        if guard.closing.swap(true, Ordering::AcqRel) {
            return;
        }

        // A loop may run exit callbacks from inside a wake. Its own stack
        // cannot unwind until we return, but other workers must still detach.
        let current = thread::current().id();
        py.detach(|| {
            let mut active = guard.active.lock();
            while active.iter().any(|id| *id != current) {
                #[cfg(wip_feature_std)]
                {
                    active = guard
                        .drained
                        .wait(active)
                        .unwrap_or_else(|e| e.into_inner());
                }
                #[cfg(not(wip_feature_std))]
                guard.drained.wait(&mut active);
            }
        });
    }
}

impl Drop for ExitHook {
    fn drop(&mut self) {
        // multiprocessing clears callbacks after running after_in_child
        // hooks. Let the next poll replace a discarded hook.
        self.0.registered.store(false, Ordering::Release);
    }
}

// Run in a separate test binary because this consumes the interpreter's exit hooks.
#![cfg(all(
    feature = "experimental-async",
    not(any(target_arch = "wasm32", PyPy, GraalPy))
))]

use pyo3::{prelude::*, types::IntoPyDict};
use std::{
    future::poll_fn,
    sync::OnceLock,
    task::{Poll, Waker},
    thread,
};

#[test]
fn shutdown_drains_wakes() {
    static WAKER: OnceLock<Waker> = OnceLock::new();

    #[pyfunction]
    async fn wait() {
        poll_fn(|cx| {
            if WAKER.set(cx.waker().clone()).is_ok() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await
    }

    #[pyfunction]
    fn wake() {
        thread::spawn(|| WAKER.get().unwrap().wake_by_ref());
    }

    #[pyfunction]
    fn wake_again() {
        WAKER.get().unwrap().wake_by_ref();
    }

    #[pyfunction]
    async fn noop() {}

    Python::attach(|py| {
        let globals = [
            ("wait", wrap_pyfunction!(wait, py).unwrap()),
            ("wake", wrap_pyfunction!(wake, py).unwrap()),
            ("wake_again", wrap_pyfunction!(wake_again, py).unwrap()),
            ("noop", wrap_pyfunction!(noop, py).unwrap()),
        ]
        .into_py_dict(py)
        .unwrap();
        py.run(
            c"
import asyncio, atexit, threading, time

calls = []
entered = threading.Event()
finished = threading.Event()

async def main():
    loop = asyncio.get_running_loop()
    schedule = loop.call_soon_threadsafe

    def delayed(*args, **kwargs):
        calls.append(None)
        handle = schedule(*args, **kwargs)
        entered.set()
        # Stay inside the wake until the exit hook has closed admission.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                noop().send(None)
            except StopIteration:
                time.sleep(0.001)
            except RuntimeError as err:
                assert 'interpreter shutdown' in str(err)
                finished.set()
                return handle
        raise AssertionError('shutdown did not start')

    loop.call_soon_threadsafe = delayed
    task = asyncio.create_task(wait())
    await asyncio.sleep(0)
    wake()
    await asyncio.wait_for(task, 5)
    assert entered.wait(5)

asyncio.run(main())
assert not finished.is_set()
atexit._run_exitfuncs()
assert finished.is_set()
wake_again()
assert len(calls) == 1
",
            Some(&globals),
            None,
        )
        .unwrap();
    });
}

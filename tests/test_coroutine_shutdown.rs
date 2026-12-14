// Each case consumes the process's exit hooks. Run it in a fresh interpreter
// with an external timeout, since a deadlocked wake can prevent Python timers.
#![cfg(all(
    feature = "experimental-async",
    not(any(target_arch = "wasm32", PyPy, GraalPy))
))]

use pyo3::{prelude::*, types::IntoPyDict};
use std::{
    env,
    ffi::CStr,
    future::poll_fn,
    process::Command,
    sync::OnceLock,
    task::{Poll, Waker},
    thread,
    time::{Duration, Instant},
};

macro_rules! shutdown_test {
    ($name:ident, $script:literal) => {
        #[test]
        fn $name() {
            if env::var_os("PYO3_SHUTDOWN_CHILD").is_some() {
                run_in_interpreter($script);
            } else {
                run_child(stringify!($name));
            }
        }
    };
}

fn run_child(name: &str) {
    let mut child = Command::new(env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .stdout(std::process::Stdio::null())
        .env("PYO3_SHUTDOWN_CHILD", "1")
        .spawn()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "{name}: {status}");
            return;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("{name} timed out");
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn run_in_interpreter(script: &CStr) {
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

    #[pyclass]
    struct Item;

    #[pymethods]
    impl Item {
        async fn hold(&mut self) {
            std::future::pending::<()>().await
        }

        fn read(&self) {}
    }

    // Exceptions in atexit handlers are unraisable. Require a positive
    // acknowledgement from Python even when Py_Finalize returns normally.
    static PASSED: OnceLock<()> = OnceLock::new();

    #[pyfunction]
    fn passed() {
        PASSED.set(()).unwrap();
    }

    // SAFETY: this process initializes Python once and retains no Python
    // values for use after finalization.
    unsafe {
        pyo3::with_embedded_python_interpreter(|py| {
            let globals = [
                ("wait", wrap_pyfunction!(wait, py).unwrap()),
                ("wake", wrap_pyfunction!(wake, py).unwrap()),
                ("wake_again", wrap_pyfunction!(wake_again, py).unwrap()),
                ("noop", wrap_pyfunction!(noop, py).unwrap()),
                ("passed", wrap_pyfunction!(passed, py).unwrap()),
            ]
            .into_py_dict(py)
            .unwrap();
            globals
                .set_item("item", Py::new(py, Item).unwrap())
                .unwrap();

            py.run(
                c"
import asyncio, atexit, threading, time

def poll():
    try:
        noop().send(None)
    except StopIteration:
        return
    raise AssertionError('noop did not finish')

def wait_for_shutdown():
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            poll()
        except RuntimeError as err:
            assert 'interpreter shutdown' in str(err)
            return
        time.sleep(0.001)
    raise AssertionError('shutdown did not start')

def rejected(coro):
    try:
        coro.send(None)
    except RuntimeError as err:
        assert 'interpreter shutdown' in str(err)
    else:
        raise AssertionError('poll succeeded during shutdown')
",
                Some(&globals),
                None,
            )
            .unwrap();
            py.run(script, Some(&globals), None).unwrap();
        });
    }
    assert!(PASSED.get().is_some(), "Python checks did not finish");
}

shutdown_test!(
    shutdown_drains_wakes,
    c"
calls = []
entered = threading.Event()
finished = threading.Event()

@atexit.register
def check():
    assert finished.is_set()
    wake_again()
    assert len(calls) == 1
    passed()

async def main():
    loop = asyncio.get_running_loop()
    schedule = loop.call_soon_threadsafe

    def delayed(*args, **kwargs):
        calls.append(None)
        handle = schedule(*args, **kwargs)
        entered.set()
        # Stay inside the wake until the exit hook has closed admission.
        wait_for_shutdown()
        finished.set()
        return handle

    loop.call_soon_threadsafe = delayed
    task = asyncio.create_task(wait())
    await asyncio.sleep(0)
    wake()
    await asyncio.wait_for(task, 5)
    assert entered.wait(5)

asyncio.run(main())
assert not finished.is_set()
"
);

shutdown_test!(
    reentrant_exit,
    c"
async def main():
    owner = threading.get_ident()
    entered = threading.Barrier(3)
    finished = []

    def schedule(*args):
        if threading.get_ident() == owner:
            atexit._run_exitfuncs()
        else:
            entered.wait(5)
            wait_for_shutdown()
            finished.append(True)

    loop = asyncio.get_running_loop()
    loop.call_soon_threadsafe = schedule
    coro = wait()
    coro.send(None)
    wake()
    wake()
    entered.wait(5)
    wake_again()
    assert len(finished) == 2
    rejected(noop())
    coro.close()
    passed()

asyncio.run(main())
"
);

shutdown_test!(
    cleared_hook_is_replaced,
    c"
async def main():
    loop = asyncio.get_running_loop()
    loop.call_soon_threadsafe = lambda *args: atexit._clear()
    coro = wait()
    coro.send(None)
    wake_again()
    coro.close()
    poll()
    atexit._run_exitfuncs()
    rejected(noop())
    passed()

asyncio.run(main())
"
);

shutdown_test!(
    shutdown_releases_borrow,
    c"
async def main():
    coro = item.hold()
    coro.send(None)
    atexit._run_exitfuncs()
    rejected(coro)
    item.read()
    passed()

asyncio.run(main())
"
);

shutdown_test!(
    first_poll_at_exit,
    c"
@atexit.register
def check():
    rejected(noop())
    passed()
"
);

shutdown_test!(
    concurrent_first_polls,
    c"
start = threading.Barrier(4)
finished = []

def first_poll():
    start.wait(5)
    poll()
    finished.append(True)

threads = [threading.Thread(target=first_poll) for _ in range(4)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
assert len(finished) == len(threads)
atexit._run_exitfuncs()
rejected(noop())
passed()
"
);

#[cfg(unix)]
shutdown_test!(
    fork_clears_child_hook,
    c"
import multiprocessing, os

early = []

def after_fork():
    poll()
    early.append(True)

def child():
    assert early
    poll()
    atexit._run_exitfuncs()
    rejected(noop())

poll()
os.register_at_fork(after_in_child=after_fork)
process = multiprocessing.get_context('fork').Process(target=child)
process.start()
process.join(5)
if process.is_alive():
    process.kill()
    process.join()
assert process.exitcode == 0
poll()
passed()
"
);

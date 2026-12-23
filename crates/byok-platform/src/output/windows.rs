use std::io;
use std::os::windows::io::{AsRawHandle, RawHandle};
use std::ptr;
use std::thread::sleep;
use std::time::{Duration, Instant};
use windows_sys::Win32::System::Pipes::PeekNamedPipe;

const SHORTEST: Duration = Duration::from_micros(100);
const LONGEST: Duration = Duration::from_millis(10);

pub(super) fn raw(pipe: &impl AsRawHandle) -> RawHandle {
    pipe.as_raw_handle()
}

/// Nothing wakes a thread up when an anonymous pipe has bytes, so it looks again and again, and
/// less often the longer nothing comes.
#[derive(Debug)]
pub(super) struct Waiter {
    pause: Duration,
}

impl Default for Waiter {
    fn default() -> Self {
        Self { pause: SHORTEST }
    }
}

impl Waiter {
    /// Tells for each pipe whether it can be read without waiting. That includes its end.
    pub(super) fn wait(
        &mut self,
        pipes: [Option<RawHandle>; 2],
        time: Duration,
    ) -> io::Result<[bool; 2]> {
        let deadline = Instant::now() + time;
        loop {
            let ready = pipes.map(|pipe| pipe.is_some_and(is_ready));
            if ready.contains(&true) {
                self.pause = SHORTEST;
                return Ok(ready);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(ready);
            }
            sleep(self.pause.min(left));
            self.pause = (self.pause * 2).min(LONGEST);
        }
    }
}

/// An error counts too: it is the end of the pipe, or the read reports it.
#[allow(unsafe_code)]
fn is_ready(pipe: RawHandle) -> bool {
    let mut available = 0;
    // SAFETY: the caller holds the pipe open. Only `available` is written to, and the other
    // pointers may be null.
    let result = unsafe {
        PeekNamedPipe(
            pipe,
            ptr::null_mut(),
            0,
            ptr::null_mut(),
            &raw mut available,
            ptr::null_mut(),
        )
    };
    result == 0 || available > 0
}

use std::io::{self, ErrorKind};
use std::os::fd::{AsRawFd, RawFd};
use std::time::Duration;

pub(super) fn raw(pipe: &impl AsRawFd) -> RawFd {
    pipe.as_raw_fd()
}

#[derive(Debug)]
pub(super) struct Waiter;

impl Waiter {
    pub(super) fn new() -> Self {
        Self
    }

    /// Tells for each pipe whether it can be read without waiting. That includes its end.
    #[allow(unsafe_code)]
    pub(super) fn wait(
        &mut self,
        pipes: [Option<RawFd>; 2],
        time: Duration,
    ) -> io::Result<[bool; 2]> {
        let mut polled = pipes.map(|pipe| libc::pollfd {
            // The system passes over a negative one.
            fd: pipe.unwrap_or(-1),
            events: libc::POLLIN,
            revents: 0,
        });
        let time = libc::c_int::try_from(time.as_millis()).unwrap_or(libc::c_int::MAX);
        // SAFETY: the pointer and the length describe `polled`.
        let result = unsafe { libc::poll(polled.as_mut_ptr(), 2, time) };
        if result < 0 {
            let error = io::Error::last_os_error();
            return if error.kind() == ErrorKind::Interrupted {
                Ok([false; 2])
            } else {
                Err(error)
            };
        }
        Ok(polled.map(|pipe| pipe.revents != 0))
    }
}

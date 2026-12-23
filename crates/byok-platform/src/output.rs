//! Reads the output of a process without being held up by one that keeps it open.

#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

#[cfg(unix)]
use unix as sys;
#[cfg(windows)]
use windows as sys;

use std::io::{self, ErrorKind, Read};
use std::process::{ChildStderr, ChildStdout};
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stream {
    Stdout,
    Stderr,
}

/// The reading ends of both streams.
#[derive(Debug)]
pub struct Output {
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
    waiter: sys::Waiter,
    piece: Vec<u8>,
}

impl Output {
    pub fn new(stdout: ChildStdout, stderr: ChildStderr) -> Self {
        Self {
            stdout: Some(stdout),
            stderr: Some(stderr),
            waiter: sys::Waiter::default(),
            piece: vec![0; 64 * 1024],
        }
    }

    /// Whether nobody can write any more, or [`Self::close`] was called.
    pub fn has_ended(&self) -> bool {
        self.stdout.is_none() && self.stderr.is_none()
    }

    /// Waits at most `time` for bytes and reads once from each stream that has some. Returns
    /// whether there were any.
    pub fn read(&mut self, time: Duration, mut got: impl FnMut(Stream, &[u8])) -> io::Result<bool> {
        let pipes = [
            self.stdout.as_ref().map(sys::raw),
            self.stderr.as_ref().map(sys::raw),
        ];
        let [stdout, stderr] = self.waiter.wait(pipes, time)?;
        let mut any = false;
        if stdout {
            any |= read(&mut self.stdout, &mut self.piece, |bytes| {
                got(Stream::Stdout, bytes);
            })?;
        }
        if stderr {
            any |= read(&mut self.stderr, &mut self.piece, |bytes| {
                got(Stream::Stderr, bytes);
            })?;
        }
        Ok(any)
    }

    /// Whoever still writes gets an error, or the signal for a broken pipe.
    pub fn close(&mut self) {
        self.stdout = None;
        self.stderr = None;
        self.piece = Vec::new();
    }
}

fn read(
    stream: &mut Option<impl Read>,
    piece: &mut [u8],
    got: impl FnOnce(&[u8]),
) -> io::Result<bool> {
    let Some(open) = stream else {
        return Ok(false);
    };
    match open.read(piece) {
        Ok(0) => {
            *stream = None;
            Ok(false)
        }
        Ok(length) => {
            got(&piece[..length]);
            Ok(true)
        }
        Err(error) if error.kind() == ErrorKind::Interrupted => Ok(false),
        Err(error) => Err(error),
    }
}

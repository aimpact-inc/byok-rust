//! The frame that hides the length of a content: `u32be(length) || content || zeros`. Direct
//! channel frames and sealed content share it.

use zeroize::Zeroizing;

const LENGTH_BYTES: usize = 4;
const ALIGNED_LIMIT: u64 = 16 * 1024;
const ALIGNMENT: u64 = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FrameError {
    TooLarge,
    Malformed,
}

/// Multiples of 256 up to 16 KiB, then Padmé, which leaks only the magnitude of a length.
/// `None` above the integers of `u64`.
pub(crate) fn padded_length(length: u64) -> Option<u64> {
    let step = if length <= ALIGNED_LIMIT {
        ALIGNMENT
    } else {
        let exponent = length.ilog2();
        1 << (exponent - (exponent.ilog2() + 1))
    };
    length.checked_next_multiple_of(step)
}

fn frame_length(content: usize) -> Option<usize> {
    let length = u64::try_from(content)
        .ok()?
        .checked_add(LENGTH_BYTES as u64)?;
    usize::try_from(padded_length(length)?).ok()
}

pub(crate) fn pad(content: &[u8], max: usize) -> Result<Zeroizing<Vec<u8>>, FrameError> {
    if content.len() > max {
        return Err(FrameError::TooLarge);
    }
    let length = u32::try_from(content.len()).map_err(|_| FrameError::TooLarge)?;
    let total = frame_length(content.len()).ok_or(FrameError::TooLarge)?;
    // Reserved at once: a buffer that grows would leave an unwiped copy behind.
    let mut out = Zeroizing::new(Vec::with_capacity(total));
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(content);
    out.resize(total, 0);
    Ok(out)
}

/// A content has one legal frame, so a frame that does not open tells nothing by its shape.
pub(crate) fn unpad(padded: &[u8], max: usize) -> Result<&[u8], FrameError> {
    let (length, rest) = padded
        .split_first_chunk::<LENGTH_BYTES>()
        .ok_or(FrameError::Malformed)?;
    let length = usize::try_from(u32::from_be_bytes(*length)).map_err(|_| FrameError::TooLarge)?;
    if length > max {
        return Err(FrameError::TooLarge);
    }
    if frame_length(length) != Some(padded.len()) {
        return Err(FrameError::Malformed);
    }
    let (content, padding) = rest.split_at(length);
    if padding.iter().any(|byte| *byte != 0) {
        return Err(FrameError::Malformed);
    }
    Ok(content)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX: usize = 2 * 1024 * 1024;

    /// A peer with the key can still send a frame that is not padded by the rules.
    #[test]
    fn padding_has_one_form() {
        let good = pad(b"content", MAX).unwrap_or_default();
        assert_eq!(unpad(&good, MAX), Ok(b"content".as_slice()));
        assert_eq!(unpad(&good, 6), Err(FrameError::TooLarge));

        let mut dirty = good.to_vec();
        dirty[255] = 1;
        let longer = [good.as_slice(), &[0; 256]].concat();
        let mut overlong = good.to_vec();
        overlong[..4].copy_from_slice(&253_u32.to_be_bytes());
        for bad in [&dirty[..], &longer, &overlong, &good[..200], &[0; 3], &[]] {
            assert_eq!(unpad(bad, MAX), Err(FrameError::Malformed));
        }
    }
}

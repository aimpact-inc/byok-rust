//! Section 6 of the specification: the frame layout and the sequence rules.

use super::session::SessionId;
use super::{Error, VERSION};
use crate::crypto::{Cipher, Secret, TAG_BYTES};
use crate::padding::{pad, unpad};

pub const MAX_PLAINTEXT_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_WIRE_FRAME_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_MAX_FRAMES_PER_KEY: u32 = 65_536;
pub(super) const PROTOCOL_MAX_FRAMES_PER_KEY: u32 = 1_048_576;

const DOMAIN: &[u8] = b"byok-direct-frame-v1\n";
const APPLICATION_DATA: u8 = 0x01;
const HEADER_BYTES: usize = 32;

#[derive(Clone, Copy, Debug)]
pub(super) enum Direction {
    PhoneToHost = 0x01,
    HostToPhone = 0x02,
}

#[derive(Debug)]
pub(super) struct FrameKey {
    pub key: Secret<32>,
    pub iv_prefix: Secret<3>,
}

/// One direction. Its key, its direction byte and its counter make every nonce unique.
#[derive(Debug)]
struct Lane {
    direction: Direction,
    cipher: Cipher,
    iv_prefix: Secret<3>,
    next: u64,
}

impl Lane {
    fn new(direction: Direction, key: &FrameKey) -> Self {
        Self {
            direction,
            cipher: Cipher::new(&key.key),
            iv_prefix: key.iv_prefix.clone(),
            next: 0,
        }
    }

    fn nonce(&self) -> [u8; 12] {
        let mut nonce = [0; 12];
        nonce[..3].copy_from_slice(self.iv_prefix.as_bytes());
        nonce[3] = self.direction as u8;
        nonce[4..].copy_from_slice(&self.next.to_be_bytes());
        nonce
    }

    /// The header of the next frame, without its last field.
    fn header(&self, session: SessionId) -> [u8; HEADER_BYTES] {
        let mut header = [0; HEADER_BYTES];
        header[..4].copy_from_slice(&[VERSION, APPLICATION_DATA, self.direction as u8, 0]);
        header[4..20].copy_from_slice(session.as_bytes());
        header[20..28].copy_from_slice(&self.next.to_be_bytes());
        header
    }
}

#[derive(Debug)]
pub(super) struct Transport {
    session: SessionId,
    max_frames: u64,
    send: Lane,
    receive: Lane,
}

impl Transport {
    pub fn for_host(session: SessionId, max_frames: u32, keys: &DirectionKeys) -> Self {
        Self {
            session,
            max_frames: max_frames.into(),
            send: Lane::new(Direction::HostToPhone, &keys.host_to_phone),
            receive: Lane::new(Direction::PhoneToHost, &keys.phone_to_host),
        }
    }

    pub fn for_phone(session: SessionId, max_frames: u32, keys: &DirectionKeys) -> Self {
        Self {
            session,
            max_frames: max_frames.into(),
            send: Lane::new(Direction::PhoneToHost, &keys.phone_to_host),
            receive: Lane::new(Direction::HostToPhone, &keys.host_to_phone),
        }
    }

    pub fn seal(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, Error> {
        let padded = pad(plaintext, MAX_PLAINTEXT_BYTES)?;
        let lane = &mut self.send;
        if lane.next >= self.max_frames {
            return Err(Error::FrameLimitReached);
        }
        let mut header = lane.header(self.session);
        header[28..].copy_from_slice(
            &u32::try_from(padded.len())
                .map_err(|_| Error::TooLarge)?
                .to_be_bytes(),
        );
        let nonce = lane.nonce();
        // Spent before the encryption, so no failure can lead to a second use of the nonce.
        lane.next += 1;
        let ciphertext = lane
            .cipher
            .seal(&nonce, &[DOMAIN, &header].concat(), &padded)
            .ok_or(Error::TooLarge)?;
        Ok([header.as_slice(), &ciphertext].concat())
    }

    pub fn open(&mut self, frame: &[u8]) -> Result<Vec<u8>, Error> {
        if frame.len() > MAX_WIRE_FRAME_BYTES {
            return Err(Error::TooLarge);
        }
        let (header, ciphertext) = frame
            .split_first_chunk::<HEADER_BYTES>()
            .ok_or(Error::DecryptFailed)?;
        let lane = &mut self.receive;
        let expected = lane.header(self.session);
        if header[..20] != expected[..20] {
            return Err(Error::DecryptFailed);
        }
        let padded_length = u32::from_be_bytes([header[28], header[29], header[30], header[31]]);
        if ciphertext.len().checked_sub(TAG_BYTES) != usize::try_from(padded_length).ok() {
            return Err(Error::DecryptFailed);
        }
        let mut sequence = [0; 8];
        sequence.copy_from_slice(&header[20..28]);
        let sequence = u64::from_be_bytes(sequence);
        if sequence >= self.max_frames {
            return Err(Error::FrameLimitReached);
        }
        if sequence < lane.next {
            return Err(Error::Replayed);
        }
        if sequence > lane.next {
            return Err(Error::OutOfOrder);
        }
        let padded = lane
            .cipher
            .open(&lane.nonce(), &[DOMAIN, header].concat(), ciphertext)
            .ok_or(Error::DecryptFailed)?;
        let content = unpad(&padded, MAX_PLAINTEXT_BYTES)?.to_vec();
        lane.next += 1;
        Ok(content)
    }
}

#[derive(Debug)]
pub(super) struct DirectionKeys {
    pub phone_to_host: FrameKey,
    pub host_to_phone: FrameKey,
}

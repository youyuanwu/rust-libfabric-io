//! LFR2 setup, numeric WRITE notifications and native-endian feedback.

use super::{CAPACITY, LIMIT, WRITE_SIZE};
use crate::rma::RingControl;
use crate::{Error, Received, RemoteAccess, RemoteRegion, Result};

const MAGIC: &[u8; 4] = b"LFR2";
pub(super) const FIN: u8 = 1;

#[derive(Clone, Copy)]
pub(super) struct Token {
    pub data: RemoteRegion,
    pub control: RemoteRegion,
    pub window: u16,
}

impl Token {
    pub const SIZE: usize = 4 + 4 + 2 * 25;

    pub fn encode(self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(Self::SIZE);
        bytes.extend(MAGIC);
        bytes.extend(1u16.to_ne_bytes());
        bytes.extend(self.window.to_be_bytes());
        bytes.extend(self.data.to_bytes());
        bytes.extend(self.control.to_bytes());
        bytes
    }

    pub fn decode(token: Received) -> Result<Self> {
        let b = token.buffer;
        if token.cq_data.is_some()
            || token.tag.is_some()
            || token.len != Self::SIZE
            || b.len() != Self::SIZE
            || !b.starts_with(MAGIC)
            || b[4..6] != 1u16.to_ne_bytes()
        {
            return Err(Error::Unexpected("invalid read ring token or byte order"));
        }
        let window = u16::from_be_bytes(b[6..8].try_into().unwrap());
        if window < 3 {
            return Err(Error::Unexpected("invalid read ring notification window"));
        }
        let data = RemoteRegion::from_bytes(b[8..33].try_into().unwrap())?;
        let control = RemoteRegion::from_bytes(b[33..].try_into().unwrap())?;
        if data.access() != RemoteAccess::Write
            || data.capacity() != CAPACITY
            || control.access() != RemoteAccess::Read
            || control.capacity() != RingControl::SIZE
            || !control.address().is_multiple_of(4)
            || data.key() == control.key()
            || (data.address() < control.address() + RingControl::SIZE as u64
                && control.address() < data.address() + CAPACITY as u64)
        {
            return Err(Error::Unexpected("invalid read ring grants"));
        }
        Ok(Self {
            data,
            control,
            window,
        })
    }
}

#[derive(Clone, Copy)]
pub(super) struct Record {
    pub offset: usize,
    pub len: usize,
}

impl Record {
    pub fn cq_data(self) -> u64 {
        ((self.offset as u64) << 16) | self.len as u64
    }

    pub fn span(self) -> usize {
        if self.len == 0 {
            CAPACITY - self.offset
        } else {
            self.len
        }
    }

    pub fn decode(word: u64, write_len: usize, tail: usize, head: usize) -> Result<Self> {
        let offset = (word >> 16) as usize;
        let len = (word & 0xffff) as usize;
        if offset != tail
            || len > WRITE_SIZE
            || len > CAPACITY - offset
            || write_len != len
            || (len == 0 && offset == 0)
        {
            return Err(Error::Unexpected("invalid read ring WRITE"));
        }
        let record = Self { offset, len };
        let used = (offset + CAPACITY - head) % CAPACITY;
        if used + record.span() > LIMIT {
            return Err(Error::Unexpected("read ring overrun"));
        }
        Ok(record)
    }
}

pub(super) struct Feedback {
    pub head: usize,
    pub reposted: u32,
}

impl Feedback {
    pub const SIZE: usize = RingControl::READY_OFFSET;

    pub fn decode(bytes: [u8; Self::SIZE]) -> Self {
        let (words, _) = bytes.as_chunks::<4>();
        Self {
            head: u32::from_ne_bytes(words[RingControl::HEAD_WORD]) as usize,
            reposted: u32::from_ne_bytes(words[RingControl::REPOST_WORD]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_requires_lfr2_window_and_separate_three_word_control() {
        let data = RemoteRegion::new(0x2000, 1, CAPACITY, RemoteAccess::Write).unwrap();
        let token = |magic: &[u8; 4], window: u16, address, size| {
            let control = RemoteRegion::new(address, 2, size, RemoteAccess::Read).unwrap();
            let mut buffer = magic.to_vec();
            buffer.extend(1u16.to_ne_bytes());
            buffer.extend(window.to_be_bytes());
            buffer.extend(data.to_bytes());
            buffer.extend(control.to_bytes());
            Received {
                buffer,
                len: 58,
                cq_data: None,
                remote_write_len: None,
                tag: None,
                source: None,
            }
        };
        let valid = token(b"LFR2", 256, 0x1000, 12);
        let expected = valid.buffer.clone();
        let decoded = Token::decode(valid).unwrap();
        assert_eq!(decoded.window, 256);
        assert_eq!(decoded.encode(), expected);
        assert!(Token::decode(token(b"LFR1", 256, 0x1000, 12)).is_err());
        assert!(Token::decode(token(b"LFR2", 2, 0x1000, 12)).is_err());
        assert!(Token::decode(token(b"LFR2", 43, 0x1000, 8)).is_err());
        assert!(Token::decode(token(b"LFR2", 43, 0x1ff8, 12)).is_err());
    }

    #[test]
    fn padding_skips_the_suffix_and_data_starts_at_zero() {
        let pad = Record::decode(0xfff0_0000, 0, 65520, 65520).unwrap();
        assert_eq!((pad.cq_data(), pad.span()), (0xfff0_0000, 16));
        let next = (pad.offset + pad.span()) % CAPACITY;
        let data = Record::decode(0x40, 64, next, 65520).unwrap();
        assert_eq!((data.cq_data(), data.span()), (0x40, 64));
        assert!(Record::decode(0, 0, 0, 0).is_err());
        assert!(Record::decode(0x40, 63, 0, 0).is_err());
        assert!(Record::decode(0xfff0_0011, 17, 65520, 65520).is_err());
        assert!(Record::decode(0xfff0_0000, 0, 65520, 128).is_err());
    }

    #[test]
    fn feedback_excludes_the_ready_word() {
        let bytes = [0x1234u32, 0xffff_fffe, u32::MAX]
            .map(u32::to_ne_bytes)
            .concat();
        let (prefix, ready) = bytes.split_at(RingControl::READY_OFFSET);
        let feedback = Feedback::decode(prefix.try_into().unwrap());
        assert_eq!((feedback.head, feedback.reposted), (0x1234, 0xffff_fffe));
        assert_eq!(ready, [0xff; 4]);
    }
}

//! LFC1 and LFC2 use the same low word. Only LFC2 adds a sequence above it.

use super::{FRAME_SIZE, SIZE};
use crate::{Error, Received, RemoteAccess, RemoteRegion, Result};

const FIN: u64 = 0;
const DRAINED: u64 = FRAME_SIZE as u64 + 1;
const CREDIT: u32 = 1 << 31;
pub(super) const COUNT_MASK: u32 = CREDIT - 1;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Version {
    Lfc1,
    Lfc2,
}

impl Version {
    pub(super) const TOKEN_SIZE: usize = 4 + 25;

    fn magic(self) -> &'static [u8; 4] {
        match self {
            Self::Lfc1 => b"LFC1",
            Self::Lfc2 => b"LFC2",
        }
    }

    pub(super) fn encode_token(self, region: RemoteRegion) -> Vec<u8> {
        let mut bytes = self.magic().to_vec();
        bytes.extend(region.to_bytes());
        bytes
    }

    pub(super) fn decode_token(self, token: Received) -> Result<RemoteRegion> {
        let magic = self.magic();
        if token.cq_data.is_some()
            || token.tag.is_some()
            || token.len != Self::TOKEN_SIZE
            || token.buffer.len() != Self::TOKEN_SIZE
            || !token.buffer.starts_with(magic)
        {
            return Err(Error::Unexpected("invalid credit ring token"));
        }
        let peer = RemoteRegion::from_bytes(token.buffer[magic.len()..].try_into().unwrap())?;
        if peer.access() != RemoteAccess::Write || peer.capacity() != SIZE {
            return Err(Error::Unexpected("invalid credit ring grant"));
        }
        Ok(peer)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Notification {
    Data(usize),
    Credit(u32),
    Fin,
    Drained,
}

impl Notification {
    pub(super) fn cq_data(self, sequence: u32) -> u64 {
        let word = match self {
            Self::Data(len) => len as u64,
            Self::Credit(count) => u64::from(CREDIT | (count & COUNT_MASK)),
            Self::Fin => FIN,
            Self::Drained => DRAINED,
        };
        (u64::from(sequence) << 32) | word
    }

    // LFC1 passes the full provider value. Only the LFC2 reorder queue
    // may strip the high word, and only deliver it in sequence order.
    pub(super) fn decode(word: u64) -> Result<Self> {
        match word {
            FIN => Ok(Self::Fin),
            DRAINED => Ok(Self::Drained),
            n if (1..=FRAME_SIZE as u64).contains(&n) => Ok(Self::Data(n as usize)),
            n if (u64::from(CREDIT)..=u64::from(u32::MAX)).contains(&n) => {
                Ok(Self::Credit(n as u32 & COUNT_MASK))
            }
            _ => Err(Error::Unexpected("invalid credit ring notification")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setup_requires_the_selected_version_and_write_only_grant() {
        let region = RemoteRegion::new(0, 0x1234, 524289, RemoteAccess::Write).unwrap();
        let token = |buffer: Vec<u8>| Received {
            len: buffer.len(),
            buffer,
            cq_data: None,
            remote_write_len: None,
            tag: None,
            source: None,
        };
        let bytes = [
            b'L', b'F', b'C', b'2', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x12, 0x34, 0, 0, 0,
            0, 0, 8, 0, 1, 2,
        ];
        assert_eq!(Version::Lfc2.encode_token(region), bytes);
        assert_eq!(
            Version::Lfc2.decode_token(token(bytes.to_vec())).unwrap(),
            region
        );
        assert!(Version::Lfc1.decode_token(token(bytes.to_vec())).is_err());
        let mut ordered = bytes;
        ordered[3] = b'1';
        assert_eq!(Version::Lfc1.encode_token(region), ordered);
        assert!(Version::Lfc2.decode_token(token(ordered.to_vec())).is_err());
        ordered[28] = 1;
        assert!(Version::Lfc1.decode_token(token(ordered.to_vec())).is_err());
    }

    #[test]
    fn notification_boundaries_and_sequence_bits_are_distinct() {
        for (word, notification) in [
            (0, Notification::Fin),
            (1, Notification::Data(1)),
            (65536, Notification::Data(65536)),
            (65537, Notification::Drained),
            (0x8000_0000, Notification::Credit(0)),
            (0xffff_ffff, Notification::Credit(0x7fff_ffff)),
        ] {
            assert_eq!(Notification::decode(word).unwrap(), notification);
            assert_eq!(notification.cq_data(0), word);
            assert_eq!(notification.cq_data(3), (3 << 32) | word);
            assert!(Notification::decode((3 << 32) | word).is_err());
        }
        assert_eq!(Notification::Credit(0x8000_0001).cq_data(0), 0x8000_0001);
        assert!(Notification::decode(65538).is_err());
        assert!(Notification::decode(0x7fff_ffff).is_err());
    }
}

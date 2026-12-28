//! Buffer LFC2 low words until all preceding notifications have arrived.

use super::DEPTH;
use crate::{Error, Result};
use std::collections::VecDeque;

// A missing notification stalls both windows: at most eight payloads, eight
// credit advances, FIN and DRAINED can be outstanding in one direction.
#[derive(Default)]
pub(super) struct Reorder {
    next: u32,
    pending: VecDeque<Option<u32>>,
}

impl Reorder {
    pub(super) fn push(&mut self, data: u64) -> Result<()> {
        let sequence = (data >> 32) as u32;
        let offset = sequence.wrapping_sub(self.next) as usize;
        if offset >= DEPTH - 1 {
            return Err(Error::Unexpected("credit ring sequence outside window"));
        }
        if offset >= self.pending.len() {
            self.pending.resize(offset + 1, None);
        }
        if self.pending[offset].is_some() {
            return Err(Error::Unexpected("duplicate credit ring sequence"));
        }
        self.pending[offset] = Some(data as u32);
        Ok(())
    }

    pub(super) fn pop(&mut self) -> Option<u64> {
        let word = (*self.pending.front()?)?;
        self.pending.pop_front();
        self.next = self.next.wrapping_add(1);
        Some(u64::from(word))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notifications_restore_payload_and_control_order_across_wrap() {
        let mut queue = Reorder {
            next: u32::MAX - 1,
            ..Default::default()
        };
        queue.push((1 << 32) | 65537).unwrap();
        queue.push(0).unwrap();
        queue
            .push((u64::from(u32::MAX) << 32) | 0x8000_0001)
            .unwrap();
        assert_eq!(queue.pop(), None);
        queue.push((u64::from(u32::MAX - 1) << 32) | 42).unwrap();
        assert_eq!(queue.pop(), Some(42));
        assert_eq!(queue.pop(), Some(0x8000_0001));
        assert_eq!(queue.pop(), Some(0));
        assert_eq!(queue.pop(), Some(65537));
        assert_eq!(queue.pop(), None);
    }

    #[test]
    fn notifications_reject_duplicates_stale_and_out_of_window_sequences() {
        let mut queue = Reorder::default();
        queue.push(17 << 32).unwrap();
        assert!(queue.push(18 << 32).is_err());
        queue.push(1 << 32).unwrap();
        assert!(queue.push((1 << 32) | 1).is_err());
        queue.push(15).unwrap();
        assert_eq!(queue.pop(), Some(15));
        assert!(queue.push(15).is_err());
        assert_eq!(queue.pop(), Some(0));
    }
}

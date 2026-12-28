//! Validate ordered notifications and publish replacements before returning capacity.

use super::{
    CAPACITY, Ring,
    wire::{FIN, Record},
};
use crate::completion::Slot;
use crate::endpoint::Operation;
use crate::stream::{Frame, Protocol, State};
use crate::threading::Access;
use crate::{CqData, Error, Result, Threading};
use std::collections::VecDeque;

impl<M: Threading> Ring<M> {
    fn head(&self, state: &State<M>) -> usize {
        match state.readable.front() {
            Some(Frame::Slot { offset, .. }) => *offset,
            None => state.read_tail,
            _ => unreachable!("read ring contains only slots"),
        }
    }

    // The next unread offset includes any intervening wrap padding.
    pub(in crate::stream) fn release(&self, state: &State<M>) {
        self.control.publish_head(self.head(state) as u32);
    }

    pub(super) async fn notifications(
        &self,
        protocol: &Protocol<M>,
        mut posted: VecDeque<Slot<M>>,
    ) -> Result<()> {
        let shared = &protocol.shared;
        let mut reposted = 0u32;
        loop {
            let mut slot = posted.pop_front().unwrap();
            let (msg, write_len) = slot.wait().await?;
            let Some(CqData::Write(word)) = msg.cq_data else {
                let mut marker = [0];
                if msg.len == 1 {
                    slot.copy_into(0, &mut marker);
                }
                if msg.cq_data.is_some() || msg.tag.is_some() || marker[0] != FIN {
                    return Err(Error::Unexpected("invalid read ring FIN"));
                }
                shared.state.access().peer_fin = true;
                shared.reader.wake();
                return Ok(());
            };
            let (tail, head) = {
                let state = shared.state.access();
                (state.read_tail, self.head(&state))
            };
            let record = Record::decode(word, write_len, tail, head)?;
            slot.post(&protocol.endpoint, Operation::Recv).await?;
            posted.push_back(slot);
            let mut state = shared.state.access();
            let Record { offset, len } = record;
            state.read_tail = (offset + record.span()) % CAPACITY;
            if len != 0 && !state.released {
                state.readable.push_back(Frame::Slot { offset, len });
            } else if state.readable.is_empty() {
                self.release(&state);
            }
            reposted = reposted.wrapping_add(1);
            self.control.publish_reposts(reposted);
            drop(state);
            shared.reader.wake();
        }
    }
}

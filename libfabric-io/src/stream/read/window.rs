//! Remote notification debt and payload occupancy, independent of local completions.

use super::{CAPACITY, LIMIT, PIPELINE};
use crate::{Error, Result};
use std::collections::VecDeque;

struct Notifications {
    capacity: u32,
    sent: u32,
    seen_reposted: u32,
}

impl Notifications {
    fn debt(&self) -> u32 {
        self.sent.wrapping_sub(self.seen_reposted)
    }

    fn available(&self) -> u32 {
        self.capacity - self.debt()
    }

    fn validate(&self, reposted: u32) -> Result<()> {
        if reposted.wrapping_sub(self.seen_reposted) > self.debt() {
            return Err(Error::Unexpected("invalid read ring repost count"));
        }
        Ok(())
    }
}

pub(super) struct Window {
    notifications: Notifications,
    head: usize,
    tail: usize,
    spans: VecDeque<usize>,
}

impl Window {
    pub(super) fn new(peer_window: u16) -> Self {
        Self {
            notifications: Notifications {
                capacity: peer_window.into(),
                sent: 0,
                seen_reposted: 0,
            },
            head: 0,
            tail: 0,
            spans: VecDeque::with_capacity(PIPELINE),
        }
    }

    pub(super) fn tail(&self) -> usize {
        self.tail
    }

    fn free(&self) -> usize {
        LIMIT - (self.tail + CAPACITY - self.head) % CAPACITY
    }

    pub(super) fn can_post(&self, len: usize, padding: usize) -> bool {
        let notifications = 1 + u32::from(padding != 0);
        notifications <= self.notifications.available() && padding + len <= self.free()
    }

    pub(super) fn low(&self, len: usize) -> bool {
        self.notifications.available() <= self.notifications.capacity / 4 || self.free() < 2 * len
    }

    pub(super) fn record(&mut self, span: usize) {
        self.notifications.sent = self.notifications.sent.wrapping_add(1);
        self.spans.push_back(span);
        self.tail = (self.tail + span) % CAPACITY;
    }

    pub(super) fn advance(&mut self, head: usize, reposted: u32) -> Result<()> {
        self.notifications.validate(reposted)?;
        let count = self.records_to_head(head)?;
        self.spans.drain(..count);
        self.head = head;
        self.notifications.seen_reposted = reposted;
        Ok(())
    }

    fn records_to_head(&self, head: usize) -> Result<usize> {
        if head >= CAPACITY {
            return Err(Error::Unexpected("head outside read ring"));
        }
        let distance = (head + CAPACITY - self.head) % CAPACITY;
        let mut advanced = 0;
        let mut count = 0;
        for &span in &self.spans {
            if advanced >= distance {
                break;
            }
            advanced += span;
            count += 1;
        }
        if advanced != distance {
            return Err(Error::Unexpected("head not on a posted record boundary"));
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream::read::ESTABLISHED_WINDOW;

    #[test]
    fn mixed_age_feedback_and_rollover_preserve_unread_bytes() {
        let mut window = Window::new(3);
        window.notifications.sent = u32::MAX - 1;
        window.notifications.seen_reposted = window.notifications.sent;
        for _ in 0..3 {
            window.record(2);
        }
        assert!(window.advance(6, 2).is_err());
        assert!(window.advance(1, 1).is_err());
        assert_eq!(
            (window.free(), window.notifications.available()),
            (LIMIT - 6, 0)
        );
        window.advance(0, 1).unwrap();
        assert_eq!(
            (window.free(), window.notifications.available()),
            (LIMIT - 6, 3)
        );
        assert!(window.advance(6, 0).is_err());
        window.record(2);
        window.advance(6, 1).unwrap();
        assert_eq!(
            (window.free(), window.notifications.available()),
            (LIMIT - 2, 2)
        );
    }

    #[test]
    fn low_water_follows_the_advertised_window_and_remaining_bytes_independently() {
        for capacity in [ESTABLISHED_WINDOW, crate::stream::READ_RING_WINDOW] {
            let mut window = Window::new(capacity);
            let threshold = capacity - capacity / 4;
            for _ in 0..threshold {
                assert!(!window.low(1));
                window.record(1);
            }
            assert!(window.low(1));
            window.advance(0, threshold.into()).unwrap();
            assert!(!window.low(1));
            while window.can_post(4096, 0) {
                window.record(4096);
            }
            assert!(window.low(4096));
            window.advance(window.tail(), threshold.into()).unwrap();
            assert!(!window.low(4096));
        }
    }

    #[test]
    fn notification_budget_counts_padding_until_reposted() {
        let start = CAPACITY - PIPELINE;
        let mut window = Window {
            head: start,
            tail: start,
            ..Window::new(ESTABLISHED_WINDOW)
        };
        for _ in 0..PIPELINE - 1 {
            window.record(1);
        }
        assert!(window.can_post(1, 0));
        assert!(!window.can_post(2, 1));
        window.advance(start + 1, 0).unwrap();
        assert!(!window.can_post(2, 1));
        window.advance(start + 1, 1).unwrap();
        assert!(window.can_post(2, 1));
        window.record(1);
        assert_eq!(window.tail, 0);
        assert!(window.can_post(2, 0));
        window.record(2);
        assert!(!window.can_post(1, 0));
        window.advance(0, 1).unwrap();
        assert!(!window.can_post(1, 0));
        window.advance(0, 2).unwrap();
        assert!(window.can_post(1, 0));
    }
}

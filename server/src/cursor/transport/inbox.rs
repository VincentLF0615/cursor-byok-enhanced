//! Orders Bidi messages by append sequence number.

use std::collections::BTreeMap;

/// Why an incoming append was dropped instead of being queued.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InboxDrop {
    /// The sequence is older than the next expected frame (for example a
    /// second HTTP/2 stream reused a request id with a fresh 0-based count).
    Stale { expected: i64, received: i64 },
    /// The same sequence is already buffered waiting for an earlier gap.
    Duplicate { received: i64 },
}

pub struct InboxPush<T> {
    pub ready: Vec<(i64, T)>,
    pub dropped: Option<InboxDrop>,
}

pub struct OrderedInbox<T> {
    next: i64,
    pending: BTreeMap<i64, T>,
}

impl<T> OrderedInbox<T> {
    pub fn starting_at(next: i64) -> Self {
        Self {
            next,
            pending: BTreeMap::new(),
        }
    }

    /// The next sequence number this inbox is waiting for.
    pub fn next(&self) -> i64 {
        self.next
    }

    pub fn push(&mut self, seqno: i64, value: T) -> InboxPush<T> {
        if seqno < self.next {
            return InboxPush {
                ready: Vec::new(),
                dropped: Some(InboxDrop::Stale {
                    expected: self.next,
                    received: seqno,
                }),
            };
        }
        if self.pending.contains_key(&seqno) {
            return InboxPush {
                ready: Vec::new(),
                dropped: Some(InboxDrop::Duplicate { received: seqno }),
            };
        }
        self.pending.insert(seqno, value);
        let mut ready = Vec::new();
        while let Some(value) = self.pending.remove(&self.next) {
            ready.push((self.next, value));
            self.next = self.next.saturating_add(1);
        }
        InboxPush {
            ready,
            dropped: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_sequence_reports_the_drop() {
        let mut inbox = OrderedInbox::starting_at(2);
        let pushed = inbox.push(0, "old");
        assert!(pushed.ready.is_empty());
        assert_eq!(
            pushed.dropped,
            Some(InboxDrop::Stale {
                expected: 2,
                received: 0
            })
        );
    }

    #[test]
    fn duplicate_buffered_sequence_reports_the_drop() {
        let mut inbox = OrderedInbox::starting_at(0);
        assert!(inbox.push(1, "first").dropped.is_none());
        let duplicate = inbox.push(1, "second");
        assert!(duplicate.ready.is_empty());
        assert_eq!(
            duplicate.dropped,
            Some(InboxDrop::Duplicate { received: 1 })
        );
        let ready = inbox.push(0, "zero");
        assert!(ready.dropped.is_none());
        let sequences: Vec<i64> = ready.ready.iter().map(|(seqno, _)| *seqno).collect();
        assert_eq!(sequences, vec![0, 1]);
    }
}

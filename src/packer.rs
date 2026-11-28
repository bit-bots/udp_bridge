//! Selects which topics go into the next datagram.
//!
//! Only the newest message of each topic is kept. Every send cycle the packer takes the topics
//! with a message that was not sent yet, plus latched topics whose resend interval elapsed, and
//! fills the datagram with them in order of how long ago each topic was last handled. Topics that
//! do not fit are handled first in the next cycle, so a large topic cannot starve the others.

use crate::protocol::{Bundle, Entry, DATAGRAM_OVERHEAD};
use std::time::{Duration, Instant};

struct Slot {
    topic: String,
    /// Known once the topic was discovered on the ROS graph.
    type_name: Option<String>,
    latched: bool,
    latest: Option<Vec<u8>>,
    /// Compressed form of `latest`, computed lazily at most once per received message.
    compressed: Option<Vec<u8>>,
    /// `latest` was not yet sent.
    fresh: bool,
    /// When the topic was last put into a datagram or dropped as oversized.
    last_handled: Option<Instant>,
}

/// Result of one packing cycle.
#[derive(Debug, Default)]
pub struct Packed {
    pub entries: Vec<Entry>,
    /// Topics whose newest message did not fit this cycle and wait for the next one.
    pub deferred: Vec<String>,
    /// Topics whose newest message alone exceeds the datagram size and was dropped, with the
    /// compressed size that would have been needed.
    pub oversized: Vec<(String, usize)>,
    /// Topics whose newest message could not be compressed and was dropped.
    pub compression_failed: Vec<(String, String)>,
}

pub struct Packer {
    slots: Vec<Slot>,
    /// Bytes available for entries in one datagram.
    entry_budget: usize,
    latched_resend_interval: Duration,
    compression_level: i32,
}

impl Packer {
    /// Returns `None` if `max_datagram_size` leaves no room for any entry.
    pub fn new(
        topics: &[String],
        hostname: &str,
        max_datagram_size: usize,
        latched_resend_interval: Duration,
        compression_level: i32,
    ) -> Option<Self> {
        let entry_budget = max_datagram_size
            .checked_sub(DATAGRAM_OVERHEAD + Bundle::header_len(hostname))
            .filter(|budget| *budget > 0)?;
        let slots = topics
            .iter()
            .map(|topic| Slot {
                topic: topic.clone(),
                type_name: None,
                latched: false,
                latest: None,
                compressed: None,
                fresh: false,
                last_handled: None,
            })
            .collect();
        Some(Self {
            slots,
            entry_budget,
            latched_resend_interval,
            compression_level,
        })
    }

    pub fn entry_budget(&self) -> usize {
        self.entry_budget
    }

    pub fn topic_count(&self) -> usize {
        self.slots.len()
    }

    pub fn topic(&self, index: usize) -> &str {
        &self.slots[index].topic
    }

    pub fn is_resolved(&self, index: usize) -> bool {
        self.slots[index].type_name.is_some()
    }

    /// Records the type and durability of a topic once it was subscribed to. A message stored
    /// under a different type is discarded, it no longer matches the topic.
    pub fn resolve(&mut self, index: usize, type_name: String, latched: bool) {
        let slot = &mut self.slots[index];
        if slot.type_name.as_ref().is_some_and(|t| *t != type_name) {
            slot.latest = None;
            slot.compressed = None;
            slot.fresh = false;
        }
        slot.type_name = Some(type_name);
        slot.latched = latched;
    }

    /// Stores a newly received CDR serialized message, replacing any unsent one.
    pub fn update(&mut self, index: usize, cdr: Vec<u8>) {
        let slot = &mut self.slots[index];
        assert!(
            slot.type_name.is_some(),
            "message for unresolved topic {}",
            slot.topic
        );
        slot.latest = Some(cdr);
        slot.compressed = None;
        slot.fresh = true;
    }

    pub fn pack(&mut self, now: Instant) -> Packed {
        let resend = self.latched_resend_interval;
        let mut candidates: Vec<usize> = (0..self.slots.len())
            .filter(|&i| {
                let s = &self.slots[i];
                s.type_name.is_some()
                    && s.latest.is_some()
                    && (s.fresh
                        || (s.latched
                            && s.last_handled
                                .is_none_or(|t| now.duration_since(t) >= resend)))
            })
            .collect();
        // Never handled first, then the longest waiting.
        candidates.sort_by_key(|&i| self.slots[i].last_handled);

        let mut packed = Packed::default();
        let mut remaining = self.entry_budget;
        for i in candidates {
            let level = self.compression_level;
            let slot = &mut self.slots[i];
            if slot.compressed.is_none() {
                let latest = slot.latest.as_deref().expect("candidate has a message");
                match zstd::bulk::compress(latest, level) {
                    Ok(c) => slot.compressed = Some(c),
                    Err(e) => {
                        packed
                            .compression_failed
                            .push((slot.topic.clone(), e.to_string()));
                        slot.latest = None;
                        slot.fresh = false;
                        continue;
                    }
                }
            }
            let payload = slot.compressed.as_ref().expect("compressed above");
            let type_name = slot.type_name.as_deref().expect("candidate is resolved");
            let len = Entry::encoded_len_for(&slot.topic, type_name, payload.len());
            if len > self.entry_budget {
                packed.oversized.push((slot.topic.clone(), len));
                slot.fresh = false;
                slot.last_handled = Some(now);
            } else if len <= remaining {
                remaining -= len;
                packed.entries.push(Entry {
                    topic: slot.topic.clone(),
                    type_name: type_name.to_owned(),
                    latched: slot.latched,
                    payload: payload.clone(),
                });
                slot.fresh = false;
                slot.last_handled = Some(now);
            } else {
                packed.deferred.push(slot.topic.clone());
            }
        }
        packed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOST: &str = "robot";

    fn packer(topics: &[&str], max_datagram: usize) -> Packer {
        let topics: Vec<String> = topics.iter().map(|t| t.to_string()).collect();
        let mut p = Packer::new(&topics, HOST, max_datagram, Duration::from_secs(10), 1).unwrap();
        for i in 0..topics.len() {
            p.resolve(i, "std_msgs/msg/String".into(), false);
        }
        p
    }

    /// Incompressible data of the given size.
    fn noise(len: usize, seed: u64) -> Vec<u8> {
        let mut x = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect()
    }

    fn sent(p: &Packed) -> Vec<&str> {
        p.entries.iter().map(|e| e.topic.as_str()).collect()
    }

    #[test]
    fn rejects_datagram_without_room() {
        assert!(Packer::new(&[], HOST, DATAGRAM_OVERHEAD, Duration::ZERO, 1).is_none());
    }

    #[test]
    fn sends_each_message_once() {
        let mut p = packer(&["/a", "/b"], 2000);
        let t = Instant::now();
        p.update(0, b"hello".to_vec());
        assert_eq!(sent(&p.pack(t)), ["/a"]);
        assert!(p.pack(t + Duration::from_secs(1)).entries.is_empty());
        p.update(0, b"again".to_vec());
        p.update(1, b"other".to_vec());
        assert_eq!(sent(&p.pack(t + Duration::from_secs(2))), ["/b", "/a"]);
    }

    #[test]
    fn payload_roundtrips_through_zstd() {
        let mut p = packer(&["/a"], 2000);
        p.update(0, b"some cdr bytes".to_vec());
        let packed = p.pack(Instant::now());
        let restored = zstd::bulk::decompress(&packed.entries[0].payload, 1000).unwrap();
        assert_eq!(restored, b"some cdr bytes");
    }

    #[test]
    fn type_change_discards_the_stored_message() {
        let mut p = packer(&["/a"], 2000);
        p.update(0, b"old type".to_vec());
        p.resolve(0, "std_msgs/msg/String".into(), true);
        assert_eq!(sent(&p.pack(Instant::now())), ["/a"]);
        p.update(0, b"old type".to_vec());
        p.resolve(0, "std_msgs/msg/Int32".into(), false);
        assert!(p.pack(Instant::now()).entries.is_empty());
    }

    #[test]
    fn unresolved_topics_are_skipped() {
        let topics = vec!["/a".to_string()];
        let mut p = Packer::new(&topics, HOST, 2000, Duration::ZERO, 1).unwrap();
        assert!(!p.is_resolved(0));
        assert!(p.pack(Instant::now()).entries.is_empty());
    }

    #[test]
    fn deferred_topics_go_first_next_cycle() {
        // Room for roughly one of the messages per datagram.
        let mut p = packer(&["/a", "/b", "/c"], 1400);
        let t = Instant::now();
        for i in 0..3 {
            p.update(i, noise(800, i as u64));
        }
        let first = p.pack(t);
        assert_eq!(sent(&first), ["/a"]);
        assert_eq!(first.deferred, ["/b", "/c"]);

        // /a gets a new message, but /b and /c have waited longer.
        p.update(0, noise(800, 10));
        let second = p.pack(t + Duration::from_secs(1));
        assert_eq!(sent(&second), ["/b"]);
        let third = p.pack(t + Duration::from_secs(2));
        assert_eq!(sent(&third), ["/c"]);
        let fourth = p.pack(t + Duration::from_secs(3));
        assert_eq!(sent(&fourth), ["/a"]);
    }

    #[test]
    fn small_topics_fill_the_gap_left_by_a_deferred_one() {
        let mut p = packer(&["/big1", "/big2", "/small"], 1400);
        p.update(0, noise(800, 1));
        p.update(1, noise(800, 2));
        p.update(2, b"x".to_vec());
        let packed = p.pack(Instant::now());
        assert_eq!(sent(&packed), ["/big1", "/small"]);
        assert_eq!(packed.deferred, ["/big2"]);
    }

    #[test]
    fn oversized_messages_are_dropped_and_reported() {
        let mut p = packer(&["/huge", "/ok"], 500);
        p.update(0, noise(1000, 3));
        p.update(1, b"fine".to_vec());
        let t = Instant::now();
        let packed = p.pack(t);
        assert_eq!(sent(&packed), ["/ok"]);
        assert_eq!(packed.oversized.len(), 1);
        assert_eq!(packed.oversized[0].0, "/huge");
        assert!(packed.oversized[0].1 > p.entry_budget());
        // Dropped, not retried every cycle.
        assert!(p.pack(t + Duration::from_secs(1)).oversized.is_empty());
    }

    #[test]
    fn latched_topics_are_resent_after_the_interval() {
        let topics = vec!["/map".to_string()];
        let mut p = Packer::new(&topics, HOST, 2000, Duration::from_secs(10), 1).unwrap();
        p.resolve(0, "nav_msgs/msg/OccupancyGrid".into(), true);
        p.update(0, b"map".to_vec());
        let t = Instant::now();
        let first = p.pack(t);
        assert!(first.entries[0].latched);
        assert!(p.pack(t + Duration::from_secs(9)).entries.is_empty());
        assert_eq!(sent(&p.pack(t + Duration::from_secs(10))), ["/map"]);
    }

    #[test]
    fn packed_bundle_fits_the_datagram() {
        let max = 3000;
        let names: Vec<String> = (0..20).map(|i| format!("/topic_{i}")).collect();
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let mut p = packer(&refs, max);
        for i in 0..names.len() {
            p.update(i, noise(300, i as u64));
        }
        let packed = p.pack(Instant::now());
        let bundle = Bundle {
            hostname: HOST.into(),
            session: 0,
            seq: 0,
            entries: packed.entries,
        };
        assert!(!packed.deferred.is_empty());
        assert!(bundle.encoded_len() + DATAGRAM_OVERHEAD <= max);
    }
}

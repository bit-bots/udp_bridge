//! Bridges ROS topics from a robot to a team monitoring computer over UDP.
//!
//! The ROS independent parts live here so they can be unit tested; the nodes are in `src/nodes`.

pub mod packer;
pub mod protocol;
pub mod ros_util;

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

/// The league rules allow each robot at most one debug datagram per this interval.
pub const RULE_MIN_SEND_INTERVAL: Duration = Duration::from_secs(1);

/// Outcome of checking a datagram's session and sequence number.
#[derive(Debug, PartialEq, Eq)]
pub enum Freshness {
    Fresh,
    /// The sender started a new session, e.g. because it was restarted.
    NewSession,
    /// Same or older sequence number than an already accepted datagram of the session.
    Replayed,
}

/// Drops datagrams that were already received, e.g. replayed by someone on the network, and
/// datagrams of sessions a sender has since replaced, e.g. delayed across a restart.
#[derive(Default)]
pub struct ReplayFilter {
    hosts: HashMap<String, HostSessions>,
}

struct HostSessions {
    session: u64,
    last_seq: u64,
    retired: HashSet<u64>,
}

impl ReplayFilter {
    pub fn check(&mut self, hostname: &str, session: u64, seq: u64) -> Freshness {
        let Some(host) = self.hosts.get_mut(hostname) else {
            self.hosts.insert(
                hostname.to_owned(),
                HostSessions {
                    session,
                    last_seq: seq,
                    retired: HashSet::new(),
                },
            );
            return Freshness::NewSession;
        };
        if host.session == session {
            if seq <= host.last_seq {
                return Freshness::Replayed;
            }
            host.last_seq = seq;
            return Freshness::Fresh;
        }
        if host.retired.contains(&session) {
            return Freshness::Replayed;
        }
        host.retired.insert(host.session);
        host.session = session;
        host.last_seq = seq;
        Freshness::NewSession
    }
}

/// Rate limits log messages per key so persistent faults do not flood the log.
pub struct Throttle {
    period: Duration,
    last: HashMap<String, Instant>,
}

impl Throttle {
    pub fn new(period: Duration) -> Self {
        Self {
            period,
            last: HashMap::new(),
        }
    }

    /// Returns true if a message with this key should be logged now.
    pub fn ready(&mut self, key: &str, now: Instant) -> bool {
        match self.last.get_mut(key) {
            Some(t) if now.duration_since(*t) < self.period => false,
            Some(t) => {
                *t = now;
                true
            }
            None => {
                self.last.insert(key.to_owned(), now);
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_filter() {
        let mut f = ReplayFilter::default();
        assert_eq!(f.check("a", 1, 5), Freshness::NewSession);
        assert_eq!(f.check("a", 1, 6), Freshness::Fresh);
        assert_eq!(f.check("a", 1, 6), Freshness::Replayed);
        assert_eq!(f.check("a", 1, 2), Freshness::Replayed);
        assert_eq!(f.check("b", 1, 0), Freshness::NewSession);
        assert_eq!(f.check("a", 2, 0), Freshness::NewSession);
        assert_eq!(f.check("a", 2, 1), Freshness::Fresh);
        // A delayed datagram of the replaced session must not take over again.
        assert_eq!(f.check("a", 1, 7), Freshness::Replayed);
        assert_eq!(f.check("a", 2, 2), Freshness::Fresh);
    }

    #[test]
    fn throttle() {
        let mut t = Throttle::new(Duration::from_secs(5));
        let now = Instant::now();
        assert!(t.ready("x", now));
        assert!(!t.ready("x", now + Duration::from_secs(4)));
        assert!(t.ready("y", now + Duration::from_secs(4)));
        assert!(t.ready("x", now + Duration::from_secs(5)));
    }
}

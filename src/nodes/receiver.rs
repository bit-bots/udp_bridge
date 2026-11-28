//! Runs on the monitoring computer. Receives datagrams from the robots and republishes their
//! messages under a namespace named after the sending robot's hostname.

use r2r::{PublisherUntyped, QosProfile};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::net::UdpSocket;
use udp_bridge::{
    protocol::{hostname_to_namespace, Bundle, Cipher, Entry, MAX_UDP_PAYLOAD},
    ros_util::{required_param, spawn_spinner},
    Freshness, ReplayFilter, Throttle,
};

const NODE_NAME: &str = "udp_bridge_receiver";
const FAULT_LOG_PERIOD: Duration = Duration::from_secs(10);
/// Upper bound for a decompressed message, protects against decompression bombs.
const MAX_MESSAGE_SIZE: usize = 64 * 1024 * 1024;

/// Republishes one topic of one robot.
struct RemotePublisher {
    type_name: String,
    latched: bool,
    publisher: PublisherUntyped,
}

struct Republisher {
    node: Arc<Mutex<r2r::Node>>,
    publishers: HashMap<String, RemotePublisher>,
    log_throttle: Throttle,
    logger: &'static str,
}

impl Republisher {
    fn publish(&mut self, namespace: &str, entry: &Entry, now: Instant) {
        if !entry.topic.starts_with('/') {
            if self
                .log_throttle
                .ready(&format!("relative {}", entry.topic), now)
            {
                r2r::log_error!(
                    self.logger,
                    "Ignoring relative topic '{}' from {namespace}",
                    entry.topic
                );
            }
            return;
        }
        let topic = format!("/{namespace}{}", entry.topic);

        let cdr = match zstd::bulk::decompress(&entry.payload, MAX_MESSAGE_SIZE) {
            Ok(cdr) => cdr,
            Err(e) => {
                if self.log_throttle.ready(&format!("decompress {topic}"), now) {
                    r2r::log_error!(self.logger, "Could not decompress message for {topic}: {e}");
                }
                return;
            }
        };

        let current = self.publishers.get(&topic);
        if current.is_none_or(|p| p.type_name != entry.type_name || p.latched != entry.latched) {
            let mut qos = QosProfile::default();
            if entry.latched {
                qos = qos.keep_last(1).transient_local();
            }
            let mut node = self.node.lock().unwrap();
            let created = node.create_publisher_untyped(&topic, &entry.type_name, qos);
            let publisher = match created {
                Ok(publisher) => publisher,
                Err(e) => {
                    drop(node);
                    if self.log_throttle.ready(&format!("create {topic}"), now) {
                        r2r::log_error!(
                            self.logger,
                            "Could not create publisher for {topic} of type {}: {e}. Is the \
                             message package listed in this package's CMakeLists.txt?",
                            entry.type_name
                        );
                    }
                    return;
                }
            };
            let latched = if entry.latched { ", latched" } else { "" };
            let replacing = RemotePublisher {
                type_name: entry.type_name.clone(),
                latched: entry.latched,
                publisher,
            };
            match self.publishers.insert(topic.clone(), replacing) {
                Some(old) => {
                    node.destroy_publisher_untyped(old.publisher);
                    r2r::log_info!(
                        self.logger,
                        "Republishing {topic} as {}{latched}, was {}{}",
                        entry.type_name,
                        old.type_name,
                        if old.latched { ", latched" } else { "" }
                    );
                }
                None => r2r::log_info!(
                    self.logger,
                    "Publishing new topic {topic} ({}{latched})",
                    entry.type_name
                ),
            }
        }

        let publisher = &self.publishers[&topic].publisher;
        if let Err(e) = publisher.publish_raw(&cdr) {
            if self.log_throttle.ready(&format!("publish {topic}"), now) {
                r2r::log_error!(self.logger, "Could not publish on {topic}: {e}");
            }
        }
    }
}

fn handle_datagram(
    datagram: &[u8],
    source: SocketAddr,
    cipher: &Cipher,
    replay_filter: &mut ReplayFilter,
    republisher: &mut Republisher,
    log_throttle: &mut Throttle,
    logger: &str,
) {
    let now = Instant::now();
    let source_key = source.ip().to_string();
    let bundle = match cipher.open(datagram).and_then(|p| Bundle::decode(&p)) {
        Ok(bundle) => bundle,
        Err(e) => {
            if log_throttle.ready(&source_key, now) {
                r2r::log_warn!(logger, "Dropping datagram from {source}: {e}");
            }
            return;
        }
    };
    match replay_filter.check(&bundle.hostname, bundle.session, bundle.seq) {
        Freshness::Fresh => {}
        Freshness::NewSession => {
            r2r::log_info!(
                logger,
                "Receiving from {} at {source} (new session)",
                bundle.hostname
            );
        }
        Freshness::Replayed => {
            if log_throttle.ready(&format!("replay {source_key}"), now) {
                r2r::log_warn!(
                    logger,
                    "Dropping replayed or reordered datagram claiming to be from {} at {source}",
                    bundle.hostname
                );
            }
            return;
        }
    }
    let namespace = hostname_to_namespace(&bundle.hostname);
    for entry in &bundle.entries {
        republisher.publish(&namespace, entry, now);
    }
}

async fn run(logger: &'static str) -> Result<(), String> {
    let ctx = r2r::Context::create().map_err(|e| format!("could not create ROS context: {e}"))?;
    let node =
        r2r::Node::create(ctx, NODE_NAME, "").map_err(|e| format!("could not create node: {e}"))?;

    let port: i64 = required_param(&node, "port")?;
    let port = u16::try_from(port)
        .ok()
        .filter(|p| *p != 0)
        .ok_or_else(|| format!("parameter 'port' is {port}, not a valid UDP port"))?;
    let key: String = required_param(&node, "encryption_key")?;
    let cipher = Cipher::from_passphrase(&key)
        .ok_or("parameter 'encryption_key' is empty, refusing to accept unauthenticated data")?;

    let socket = UdpSocket::bind(("0.0.0.0", port))
        .await
        .map_err(|e| format!("could not listen on UDP port {port}: {e}"))?;
    r2r::log_info!(logger, "Listening for robots on UDP port {port}");

    let node = Arc::new(Mutex::new(node));
    spawn_spinner(node.clone());

    let mut republisher = Republisher {
        node,
        publishers: HashMap::new(),
        log_throttle: Throttle::new(FAULT_LOG_PERIOD),
        logger,
    };
    let mut replay_filter = ReplayFilter::default();
    let mut log_throttle = Throttle::new(FAULT_LOG_PERIOD);
    let mut buffer = vec![0u8; MAX_UDP_PAYLOAD];
    loop {
        match socket.recv_from(&mut buffer).await {
            Ok((len, source)) => handle_datagram(
                &buffer[..len],
                source,
                &cipher,
                &mut replay_filter,
                &mut republisher,
                &mut log_throttle,
                logger,
            ),
            Err(e) => {
                if log_throttle.ready("recv", Instant::now()) {
                    r2r::log_error!(logger, "Could not receive from UDP socket: {e}");
                }
            }
        }
    }
}

#[tokio::main]
async fn main() {
    let logger = NODE_NAME;
    tokio::select! {
        result = run(logger) => {
            if let Err(e) = result {
                r2r::log_fatal!(logger, "{e}");
                std::process::exit(1);
            }
        }
        _ = tokio::signal::ctrl_c() => {}
    }
}

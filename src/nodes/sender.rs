//! Runs on the robot. Subscribes to the configured topics and sends their newest messages to the
//! monitoring computer, bundled into at most one datagram per send interval.

use futures::StreamExt;
use r2r::{
    qos::{DurabilityPolicy, ReliabilityPolicy},
    rcl_interfaces::srv::GetParameters,
    QosProfile,
};
use std::{
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::net::UdpSocket;
use udp_bridge::{
    packer::Packer,
    protocol::{new_session_id, Bundle, Cipher, DATAGRAM_OVERHEAD, MAX_UDP_PAYLOAD},
    ros_util::{required_param, spawn_spinner},
    Throttle, RULE_MIN_SEND_INTERVAL,
};

const NODE_NAME: &str = "udp_bridge_sender";
const BLACKBOARD_SERVICE: &str = "/parameter_blackboard/get_parameters";
const TARGET_IP_PARAMETER: &str = "monitoring_host_ip";
const BLACKBOARD_TIMEOUT: Duration = Duration::from_secs(5);
const BLACKBOARD_RETRY_PERIOD: Duration = Duration::from_secs(1);
const DISCOVERY_PERIOD: Duration = Duration::from_secs(1);
const WAITING_LOG_PERIOD: Duration = Duration::from_secs(30);
const FAULT_LOG_PERIOD: Duration = Duration::from_secs(10);

struct Params {
    port: u16,
    topics: Vec<String>,
    key: String,
    send_interval: Duration,
    max_datagram_size: usize,
    latched_resend_interval: Duration,
    compression_level: i32,
    /// Overrides the monitoring host from the parameter blackboard when set.
    target_host: Option<String>,
}

/// Reads a positive duration in seconds that can be added to the current time.
fn duration_param(node: &r2r::Node, name: &str) -> Result<Duration, String> {
    let seconds: f64 = required_param(node, name)?;
    Duration::try_from_secs_f64(seconds)
        .ok()
        .filter(|d| !d.is_zero() && Instant::now().checked_add(*d).is_some())
        .ok_or_else(|| format!("parameter '{name}' is {seconds} s, not a usable positive duration"))
}

fn read_params(node: &r2r::Node) -> Result<Params, String> {
    let port: i64 = required_param(node, "port")?;
    let port = u16::try_from(port)
        .ok()
        .filter(|p| *p != 0)
        .ok_or_else(|| format!("parameter 'port' is {port}, not a valid UDP port"))?;

    let topics: Vec<String> = required_param(node, "topics")?;
    if let Some(bad) = topics.iter().find(|t| !t.starts_with('/')) {
        return Err(format!(
            "topic '{bad}' in parameter 'topics' must be absolute"
        ));
    }

    let key: String = required_param(node, "encryption_key")?;

    let send_interval = duration_param(node, "send_interval")?;
    if send_interval < RULE_MIN_SEND_INTERVAL {
        return Err(format!(
            "parameter 'send_interval' is {send_interval:?}, but the rules allow at most one \
             datagram per {RULE_MIN_SEND_INTERVAL:?}"
        ));
    }

    let max_datagram_size: i64 = required_param(node, "max_datagram_size")?;
    let max_datagram_size = usize::try_from(max_datagram_size)
        .ok()
        .filter(|s| (DATAGRAM_OVERHEAD + 1..=MAX_UDP_PAYLOAD).contains(s))
        .ok_or_else(|| {
            format!(
                "parameter 'max_datagram_size' is {max_datagram_size}, it must be between {} and \
                 {MAX_UDP_PAYLOAD}",
                DATAGRAM_OVERHEAD + 1
            )
        })?;

    let latched_resend_interval = duration_param(node, "latched_resend_interval")?;

    let compression_level: i64 = required_param(node, "compression_level")?;
    let compression_level = i32::try_from(compression_level)
        .ok()
        .filter(|l| zstd::compression_level_range().contains(l))
        .ok_or_else(|| {
            format!(
                "parameter 'compression_level' is {compression_level}, zstd supports {:?}",
                zstd::compression_level_range()
            )
        })?;

    let target_host: Option<String> = node
        .get_parameter::<Option<String>>("target_host")
        .map_err(|e| format!("parameter 'target_host' has the wrong type: {e}"))?
        .filter(|h| !h.is_empty());

    Ok(Params {
        port,
        topics,
        key,
        send_interval,
        max_datagram_size,
        latched_resend_interval,
        compression_level,
        target_host,
    })
}

/// Asks the parameter blackboard for the monitoring host. Keeps retrying while the blackboard is
/// not reachable or does not provide the value yet, since it may start after this node.
async fn query_monitoring_host(
    node: &Arc<Mutex<r2r::Node>>,
    logger: &str,
) -> Result<String, String> {
    let client = node
        .lock()
        .unwrap()
        .create_client::<GetParameters::Service>(BLACKBOARD_SERVICE, QosProfile::services_default())
        .map_err(|e| format!("could not create client for {BLACKBOARD_SERVICE}: {e}"))?;
    let request = GetParameters::Request {
        names: vec![TARGET_IP_PARAMETER.to_owned()],
    };
    loop {
        match try_query_monitoring_host(&client, &request).await {
            Ok(host) => return Ok(host),
            Err(reason) => r2r::log_warn!(
                logger,
                "Waiting for '{TARGET_IP_PARAMETER}' from {BLACKBOARD_SERVICE}: {reason}"
            ),
        }
        tokio::time::sleep(BLACKBOARD_RETRY_PERIOD).await;
    }
}

async fn try_query_monitoring_host(
    client: &r2r::Client<GetParameters::Service>,
    request: &GetParameters::Request,
) -> Result<String, String> {
    let available = r2r::Node::is_available(client).map_err(|e| e.to_string())?;
    tokio::time::timeout(BLACKBOARD_TIMEOUT, available)
        .await
        .map_err(|_| "service is not available".to_owned())?
        .map_err(|e| format!("availability check failed: {e}"))?;
    let response = client.request(request).map_err(|e| e.to_string())?;
    let response = tokio::time::timeout(BLACKBOARD_TIMEOUT, response)
        .await
        .map_err(|_| "request timed out".to_owned())?
        .map_err(|e| format!("request failed: {e}"))?;
    match response.values.first() {
        Some(value) if !value.string_value.is_empty() => Ok(value.string_value.clone()),
        _ => Err(
            "the value is not set, the robot is probably not configured (deploy with the \
                  configure option to set the game settings)"
                .to_owned(),
        ),
    }
}

/// Resolves the monitoring host, which must be a single device as the rules require.
async fn resolve_target(host: &str, port: u16) -> Result<SocketAddr, String> {
    let target = tokio::net::lookup_host((host, port))
        .await
        .map_err(|e| format!("could not resolve monitoring host '{host}': {e}"))?
        .find(SocketAddr::is_ipv4)
        .ok_or_else(|| format!("monitoring host '{host}' has no IPv4 address"))?;
    let IpAddr::V4(ip) = target.ip() else {
        unreachable!("filtered for IPv4 above");
    };
    if ip.is_unspecified() {
        return Err(format!(
            "monitoring host '{host}' is the unspecified address. The robot is probably not \
             configured; set the monitoring host IP in the game settings"
        ));
    }
    if ip.is_multicast() || ip.is_broadcast() {
        return Err(format!(
            "monitoring host '{host}' ({ip}) addresses several devices, but the rules allow \
             debug data only to a single team device"
        ));
    }
    Ok(target)
}

/// What the subscriptions of a topic must cover to match all of its current publishers.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SubscriptionPlan {
    type_name: String,
    transient_local: bool,
    volatile: bool,
    best_effort: bool,
}

impl SubscriptionPlan {
    /// Returns `None` if there are no publishers whose QoS could be matched.
    fn for_publishers<'a>(
        type_name: String,
        publisher_qos: impl IntoIterator<Item = &'a QosProfile>,
    ) -> Option<Self> {
        let mut plan = Self {
            type_name,
            transient_local: false,
            volatile: false,
            best_effort: false,
        };
        let mut any = false;
        for qos in publisher_qos {
            any = true;
            if qos.durability == DurabilityPolicy::TransientLocal {
                plan.transient_local = true;
            } else {
                plan.volatile = true;
            }
            if qos.reliability == ReliabilityPolicy::BestEffort {
                plan.best_effort = true;
            }
        }
        any.then_some(plan)
    }

    /// A transient local subscription does not match volatile publishers, so a topic with both
    /// kinds gets one subscription per durability. A best effort subscription matches every
    /// publisher, a reliable one only reliable publishers.
    fn profiles(&self) -> Vec<QosProfile> {
        let mut base = QosProfile::default().keep_last(1);
        if self.best_effort {
            base = base.best_effort();
        }
        let mut profiles = Vec::new();
        if self.transient_local {
            profiles.push(base.clone().transient_local());
        }
        if self.volatile {
            profiles.push(base);
        }
        profiles
    }

    fn describe(&self) -> String {
        let durability = match (self.transient_local, self.volatile) {
            (true, true) => "latched and volatile",
            (true, false) => "latched",
            _ => "volatile",
        };
        let reliability = if self.best_effort {
            "best effort"
        } else {
            "reliable"
        };
        format!("{}, {durability}, {reliability}", self.type_name)
    }
}

struct Subscription {
    plan: SubscriptionPlan,
    /// Forwards received messages into the packer. Aborting it drops the streams, which makes
    /// r2r destroy the underlying subscriptions.
    forwarder: tokio::task::JoinHandle<()>,
}

/// Subscribes to configured topics once they appear on the ROS graph, and keeps checking their
/// publishers so subscriptions are adapted when publishers with other QoS or types appear.
async fn discover_topics(node: Arc<Mutex<r2r::Node>>, packer: Arc<Mutex<Packer>>, logger: String) {
    let topic_count = packer.lock().unwrap().topic_count();
    let mut subscriptions: Vec<Option<Subscription>> = (0..topic_count).map(|_| None).collect();
    let mut log_throttle = Throttle::new(FAULT_LOG_PERIOD);
    let mut waiting_since_log = Instant::now();
    let mut first_round = true;
    let mut reported_complete = false;
    let mut ticker = tokio::time::interval(DISCOVERY_PERIOD);
    loop {
        ticker.tick().await;
        let graph = match node.lock().unwrap().get_topic_names_and_types() {
            Ok(graph) => graph,
            Err(e) => {
                if log_throttle.ready("graph", Instant::now()) {
                    r2r::log_error!(&logger, "Could not query the ROS graph: {e}");
                }
                continue;
            }
        };

        let mut waiting = Vec::new();
        for (index, subscription) in subscriptions.iter_mut().enumerate() {
            let topic = packer.lock().unwrap().topic(index).to_owned();
            // A topic that disappears keeps its subscriptions, its publishers may come back.
            let Some(type_name) = graph.get(&topic).and_then(|types| {
                if types.len() > 1 && log_throttle.ready(&format!("types {topic}"), Instant::now())
                {
                    r2r::log_warn!(
                        &logger,
                        "Topic {topic} has several types {types:?}, using the first"
                    );
                }
                types.first().cloned()
            }) else {
                if subscription.is_none() {
                    waiting.push(topic);
                }
                continue;
            };

            let mut node_guard = node.lock().unwrap();
            let publishers = match node_guard.get_publishers_info_by_topic(&topic, false) {
                Ok(p) => p,
                Err(e) => {
                    drop(node_guard);
                    if log_throttle.ready(&format!("publishers {topic}"), Instant::now()) {
                        r2r::log_error!(&logger, "Could not query publishers of {topic}: {e}");
                    }
                    continue;
                }
            };
            let Some(plan) = SubscriptionPlan::for_publishers(
                type_name,
                publishers.iter().map(|p| &p.qos_profile),
            ) else {
                // Only subscribers so far, the QoS to match is not known yet.
                drop(node_guard);
                if subscription.is_none() {
                    waiting.push(topic);
                }
                continue;
            };
            if subscription.as_ref().is_some_and(|s| s.plan == plan) {
                continue;
            }

            let streams: Result<Vec<_>, _> = plan
                .profiles()
                .into_iter()
                .map(|qos| node_guard.subscribe_raw(&topic, &plan.type_name, qos))
                .collect();
            drop(node_guard);
            let streams = match streams {
                Ok(streams) => streams,
                Err(e) => {
                    if log_throttle.ready(&format!("subscribe {topic}"), Instant::now()) {
                        r2r::log_error!(
                            &logger,
                            "Could not subscribe to {topic} ({}): {e}. Is the message package \
                             listed in this package's CMakeLists.txt?",
                            plan.describe()
                        );
                    }
                    continue;
                }
            };

            match subscription.take() {
                Some(old) => {
                    old.forwarder.abort();
                    r2r::log_info!(
                        &logger,
                        "Publishers of {topic} changed from ({}) to ({}), resubscribed",
                        old.plan.describe(),
                        plan.describe()
                    );
                }
                None => r2r::log_info!(&logger, "Subscribed to {topic} ({})", plan.describe()),
            }
            packer
                .lock()
                .unwrap()
                .resolve(index, plan.type_name.clone(), plan.transient_local);
            let mut stream = futures::stream::select_all(streams);
            let packer = packer.clone();
            let forwarder = tokio::task::spawn(async move {
                while let Some(cdr) = stream.next().await {
                    packer.lock().unwrap().update(index, cdr);
                }
            });
            *subscription = Some(Subscription { plan, forwarder });
        }

        if waiting.is_empty() {
            if !reported_complete {
                r2r::log_info!(&logger, "Subscribed to all configured topics");
                reported_complete = true;
            }
        } else if first_round || waiting_since_log.elapsed() >= WAITING_LOG_PERIOD {
            r2r::log_info!(
                &logger,
                "Waiting for topics to be published: {}",
                waiting.join(", ")
            );
            waiting_since_log = Instant::now();
        }
        first_round = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn qos(transient_local: bool, best_effort: bool) -> QosProfile {
        let mut q = QosProfile::default();
        if transient_local {
            q = q.transient_local();
        }
        if best_effort {
            q = q.best_effort();
        }
        q
    }

    fn plan(publishers: &[QosProfile]) -> Option<SubscriptionPlan> {
        SubscriptionPlan::for_publishers("std_msgs/msg/String".into(), publishers)
    }

    #[test]
    fn no_publishers_no_plan() {
        assert!(plan(&[]).is_none());
    }

    #[test]
    fn mixed_durability_gets_both_subscriptions() {
        let p = plan(&[qos(true, false), qos(false, false)]).unwrap();
        let profiles = p.profiles();
        assert_eq!(profiles.len(), 2);
        assert_eq!(profiles[0].durability, DurabilityPolicy::TransientLocal);
        assert_eq!(profiles[1].durability, DurabilityPolicy::Volatile);
    }

    #[test]
    fn any_best_effort_publisher_makes_subscriptions_best_effort() {
        let p = plan(&[qos(false, true), qos(false, false)]).unwrap();
        let profiles = p.profiles();
        assert_eq!(profiles.len(), 1);
        assert_eq!(profiles[0].reliability, ReliabilityPolicy::BestEffort);
    }

    #[test]
    fn plan_changes_when_a_latched_publisher_appears() {
        let before = plan(&[qos(false, false)]).unwrap();
        let after = plan(&[qos(false, false), qos(true, false)]).unwrap();
        assert_ne!(before, after);
        assert_eq!(
            plan(&[qos(false, false), qos(false, false)]).unwrap(),
            before
        );
    }
}

async fn send_loop(
    packer: Arc<Mutex<Packer>>,
    cipher: Cipher,
    socket: UdpSocket,
    target: SocketAddr,
    hostname: String,
    params: &Params,
    logger: &str,
) {
    let session = new_session_id();
    let mut seq: u64 = 0;
    let mut log_throttle = Throttle::new(FAULT_LOG_PERIOD);
    // The next cycle is scheduled from the moment the previous datagram left, so consecutive
    // datagrams are always at least one send interval apart, however long a cycle takes.
    // Wait a full interval before the first datagram too, so a restarted sender cannot follow
    // the last datagram of its predecessor too closely.
    let mut next_cycle = Instant::now() + params.send_interval;
    loop {
        let now = Instant::now();
        if now < next_cycle {
            tokio::time::sleep_until(next_cycle.into()).await;
            continue;
        }
        next_cycle = now + params.send_interval;

        let packed = packer.lock().unwrap().pack(now);
        for (topic, size) in &packed.oversized {
            if log_throttle.ready(&format!("oversized {topic}"), now) {
                r2r::log_warn!(
                    logger,
                    "Dropping message of {topic}: compressed size {size} B exceeds the datagram \
                     budget. Remove the topic or raise 'max_datagram_size'"
                );
            }
        }
        for (topic, error) in &packed.compression_failed {
            r2r::log_error!(
                logger,
                "Dropping message of {topic}: compression failed: {error}"
            );
        }
        if !packed.deferred.is_empty() && log_throttle.ready("deferred", now) {
            r2r::log_warn!(
                logger,
                "Datagram full, deferring to the next cycle: {}",
                packed.deferred.join(", ")
            );
        }
        if packed.entries.is_empty() {
            continue;
        }

        let bundle = Bundle {
            hostname: hostname.clone(),
            session,
            seq,
            entries: packed.entries,
        };
        let plaintext = match bundle.encode() {
            Ok(p) => p,
            Err(e) => {
                r2r::log_error!(logger, "Could not encode datagram: {e}");
                continue;
            }
        };
        let datagram = cipher.seal(&plaintext);
        assert!(
            datagram.len() <= params.max_datagram_size,
            "packer exceeded the datagram budget: {} > {}",
            datagram.len(),
            params.max_datagram_size
        );
        seq += 1;
        let sent = socket.send_to(&datagram, target).await;
        // Counts failed attempts too, the datagram may still have left the host.
        next_cycle = Instant::now() + params.send_interval;
        match sent {
            Ok(_) => r2r::log_debug!(
                logger,
                "Sent {} topics in {} B to {target}",
                bundle.entries.len(),
                datagram.len()
            ),
            Err(e) => {
                if log_throttle.ready("send", now) {
                    r2r::log_error!(logger, "Could not send datagram to {target}: {e}");
                }
            }
        }
    }
}

async fn run(logger: &str) -> Result<(), String> {
    let ctx = r2r::Context::create().map_err(|e| format!("could not create ROS context: {e}"))?;
    let node =
        r2r::Node::create(ctx, NODE_NAME, "").map_err(|e| format!("could not create node: {e}"))?;
    let params = read_params(&node)?;
    let cipher = Cipher::from_passphrase(&params.key)
        .ok_or("parameter 'encryption_key' is empty, refusing to send unauthenticated data")?;

    let hostname = gethostname::gethostname()
        .into_string()
        .map_err(|h| format!("hostname {h:?} is not valid UTF-8"))?;
    let packer = Packer::new(
        &params.topics,
        &hostname,
        params.max_datagram_size,
        params.latched_resend_interval,
        params.compression_level,
    )
    .ok_or("parameter 'max_datagram_size' leaves no room for messages")?;

    let node = Arc::new(Mutex::new(node));
    spawn_spinner(node.clone());

    let host = match &params.target_host {
        Some(host) => {
            r2r::log_info!(
                logger,
                "Using monitoring host '{host}' from parameter 'target_host'"
            );
            host.clone()
        }
        None => query_monitoring_host(&node, logger).await?,
    };
    let target = resolve_target(&host, params.port).await?;
    let socket = UdpSocket::bind("0.0.0.0:0")
        .await
        .map_err(|e| format!("could not open UDP socket: {e}"))?;

    r2r::log_info!(
        logger,
        "Sending {} topics as {hostname} to {target}, one datagram of at most {} B every {:?}",
        params.topics.len(),
        params.max_datagram_size,
        params.send_interval
    );
    if params.topics.is_empty() {
        r2r::log_warn!(logger, "Parameter 'topics' is empty, nothing will be sent");
    }

    let packer = Arc::new(Mutex::new(packer));
    tokio::task::spawn(discover_topics(
        node.clone(),
        packer.clone(),
        logger.to_owned(),
    ));
    send_loop(packer, cipher, socket, target, hostname, &params, logger).await;
    Ok(())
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

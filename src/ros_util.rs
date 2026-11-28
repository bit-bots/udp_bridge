//! Small helpers shared by the sender and receiver nodes.

use r2r::{ParameterValue, WrongParameterType};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Reads a parameter override, naming the parameter and expected type if it is missing.
pub fn required_param<T>(node: &r2r::Node, name: &str) -> Result<T, String>
where
    ParameterValue: TryInto<T, Error = WrongParameterType>,
{
    node.get_parameter::<T>(name)
        .map_err(|e| format!("parameter '{name}' is missing or has the wrong type: {e}"))
}

/// Spins the node in the background. The lock is only held for a short spin so other tasks can
/// create subscriptions and publishers in between.
pub fn spawn_spinner(node: Arc<Mutex<r2r::Node>>) {
    tokio::task::spawn(async move {
        loop {
            node.lock()
                .expect("node mutex poisoned")
                .spin_once(Duration::from_millis(5));
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
}

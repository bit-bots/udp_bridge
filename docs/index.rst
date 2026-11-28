Welcome to |project|'s documentation!
================================================

Description
-----------

|description|

The sender runs on the robot. It subscribes to the topics listed in
``config/udp_bridge.yaml``, keeps the newest message of each topic, and sends
them bundled into one datagram per send interval to the monitoring host. The
league rules allow each robot at most one debug datagram per second to a single
team device, and a datagram must fit into a single UDP packet; the sender
enforces both. Topics that do not fit into a datagram are sent first in the next
one, so large topics cannot starve small ones. Latched topics are resent
periodically so a receiver that starts later still gets them.

The receiver runs on the monitoring computer and republishes every message under
a namespace derived from the sending robot's hostname.

Message types are looked up by name at runtime, but only types from the message
packages listed in ``CMakeLists.txt`` can be bridged. Add the package there when
bridging a topic of a new type.

Security
--------

Datagrams are encrypted and authenticated with XChaCha20-Poly1305 using a key
derived from the shared ``encryption_key`` passphrase with Argon2id. Datagrams
with a different key, corrupted or modified datagrams, and replayed datagrams
are dropped and reported by the receiver. Because both sides share the key,
authentication tells the receiver that a datagram comes from a holder of the
key, which is sufficient for a team-internal debug link; asymmetric signatures
would only add value if receivers were not trusted.

The wire format is documented in ``src/protocol.rs``.

Indices and tables
==================

* :ref:`genindex`
* |modindex|
* :ref:`search`

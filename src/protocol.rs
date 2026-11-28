//! Wire format of the debug UDP bridge.
//!
//! A datagram is laid out as
//!
//! ```text
//! | magic (4) | version (1) | nonce (24) | XChaCha20-Poly1305 ciphertext + tag (16) |
//! ```
//!
//! The magic and version bytes are bound to the ciphertext as associated data, so they cannot be
//! altered without the tag check failing. The decrypted plaintext is a [`Bundle`] encoded with
//! [`Bundle::encode`]. All integers are little endian.
//!
//! The cipher provides confidentiality and authenticity in one step: a datagram that was not
//! produced with the same pre-shared key is rejected, so no separate signature is needed.

use argon2::Argon2;
use chacha20poly1305::{
    aead::{rand_core::RngCore, Aead, AeadCore, KeyInit, OsRng, Payload},
    XChaCha20Poly1305, XNonce,
};
use std::fmt;

pub const MAGIC: [u8; 4] = *b"BBUB";
pub const VERSION: u8 = 1;
const PREFIX_LEN: usize = MAGIC.len() + 1;
const NONCE_LEN: usize = 24;
const TAG_LEN: usize = 16;
/// Bytes a datagram carries on top of the encoded bundle.
pub const DATAGRAM_OVERHEAD: usize = PREFIX_LEN + NONCE_LEN + TAG_LEN;
/// Largest payload a single IPv4 UDP datagram can carry.
pub const MAX_UDP_PAYLOAD: usize = 65_507;

/// Domain separation salt for deriving the cipher key from the configured passphrase.
const KEY_SALT: &[u8] = b"udp_bridge/v1";

const FLAG_LATCHED: u8 = 0b0000_0001;

#[derive(Debug, PartialEq, Eq)]
pub enum DecodeError {
    TooShort,
    BadMagic,
    UnsupportedVersion(u8),
    /// Wrong key, corrupted or tampered datagram.
    Authentication,
    Truncated(&'static str),
    InvalidUtf8(&'static str),
    TrailingBytes(usize),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooShort => write!(f, "datagram is shorter than the protocol header"),
            Self::BadMagic => write!(f, "datagram does not start with the bridge magic bytes"),
            Self::UnsupportedVersion(v) => {
                write!(
                    f,
                    "protocol version {v} is not supported (expected {VERSION})"
                )
            }
            Self::Authentication => write!(
                f,
                "authentication failed (sender uses a different key or the datagram was corrupted)"
            ),
            Self::Truncated(what) => write!(f, "bundle is truncated while reading {what}"),
            Self::InvalidUtf8(what) => write!(f, "{what} is not valid UTF-8"),
            Self::TrailingBytes(n) => write!(f, "bundle has {n} unexpected trailing bytes"),
        }
    }
}

impl std::error::Error for DecodeError {}

#[derive(Debug, PartialEq, Eq)]
pub enum EncodeError {
    FieldTooLong {
        field: &'static str,
        len: usize,
        max: usize,
    },
    TooManyEntries(usize),
}

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FieldTooLong { field, len, max } => {
                write!(f, "{field} has {len} bytes, at most {max} can be encoded")
            }
            Self::TooManyEntries(n) => write!(f, "{n} entries exceed the encodable count"),
        }
    }
}

impl std::error::Error for EncodeError {}

/// One message of one topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub topic: String,
    pub type_name: String,
    pub latched: bool,
    /// zstd compressed CDR serialized ROS message.
    pub payload: Vec<u8>,
}

impl Entry {
    /// Bytes this entry occupies in an encoded bundle.
    pub fn encoded_len(&self) -> usize {
        Self::encoded_len_for(&self.topic, &self.type_name, self.payload.len())
    }

    pub fn encoded_len_for(topic: &str, type_name: &str, payload_len: usize) -> usize {
        2 + topic.len() + 2 + type_name.len() + 1 + 4 + payload_len
    }
}

/// Everything one robot sends in one datagram.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bundle {
    pub hostname: String,
    /// Random per sender process, lets the receiver tell a restarted sender from a replay.
    pub session: u64,
    /// Increases by one for every datagram of a session.
    pub seq: u64,
    pub entries: Vec<Entry>,
}

impl Bundle {
    /// Bytes an encoded bundle with the given hostname and no entries occupies.
    pub fn header_len(hostname: &str) -> usize {
        1 + hostname.len() + 8 + 8 + 2
    }

    pub fn encoded_len(&self) -> usize {
        Self::header_len(&self.hostname)
            + self.entries.iter().map(Entry::encoded_len).sum::<usize>()
    }

    pub fn encode(&self) -> Result<Vec<u8>, EncodeError> {
        let mut out = Vec::with_capacity(self.encoded_len());
        put_str_u8(&mut out, "hostname", &self.hostname)?;
        out.extend_from_slice(&self.session.to_le_bytes());
        out.extend_from_slice(&self.seq.to_le_bytes());
        let count = u16::try_from(self.entries.len())
            .map_err(|_| EncodeError::TooManyEntries(self.entries.len()))?;
        out.extend_from_slice(&count.to_le_bytes());
        for entry in &self.entries {
            put_str_u16(&mut out, "topic", &entry.topic)?;
            put_str_u16(&mut out, "type name", &entry.type_name)?;
            out.push(if entry.latched { FLAG_LATCHED } else { 0 });
            let len =
                u32::try_from(entry.payload.len()).map_err(|_| EncodeError::FieldTooLong {
                    field: "payload",
                    len: entry.payload.len(),
                    max: u32::MAX as usize,
                })?;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(&entry.payload);
        }
        Ok(out)
    }

    pub fn decode(data: &[u8]) -> Result<Self, DecodeError> {
        let mut r = Reader { data };
        let hostname = r.str_u8("hostname")?;
        let session = u64::from_le_bytes(r.array("session")?);
        let seq = u64::from_le_bytes(r.array("sequence number")?);
        let count = u16::from_le_bytes(r.array("entry count")?);
        let mut entries = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let topic = r.str_u16("topic")?;
            let type_name = r.str_u16("type name")?;
            let flags = r.take(1, "flags")?[0];
            let len = u32::from_le_bytes(r.array("payload length")?) as usize;
            let payload = r.take(len, "payload")?.to_vec();
            entries.push(Entry {
                topic,
                type_name,
                latched: flags & FLAG_LATCHED != 0,
                payload,
            });
        }
        if !r.data.is_empty() {
            return Err(DecodeError::TrailingBytes(r.data.len()));
        }
        Ok(Self {
            hostname,
            session,
            seq,
            entries,
        })
    }
}

fn put_str_u8(out: &mut Vec<u8>, field: &'static str, s: &str) -> Result<(), EncodeError> {
    let len = u8::try_from(s.len()).map_err(|_| EncodeError::FieldTooLong {
        field,
        len: s.len(),
        max: u8::MAX as usize,
    })?;
    out.push(len);
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn put_str_u16(out: &mut Vec<u8>, field: &'static str, s: &str) -> Result<(), EncodeError> {
    let len = u16::try_from(s.len()).map_err(|_| EncodeError::FieldTooLong {
        field,
        len: s.len(),
        max: u16::MAX as usize,
    })?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

struct Reader<'a> {
    data: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize, what: &'static str) -> Result<&'a [u8], DecodeError> {
        if self.data.len() < n {
            return Err(DecodeError::Truncated(what));
        }
        let (head, tail) = self.data.split_at(n);
        self.data = tail;
        Ok(head)
    }

    fn array<const N: usize>(&mut self, what: &'static str) -> Result<[u8; N], DecodeError> {
        Ok(self
            .take(N, what)?
            .try_into()
            .expect("take returned N bytes"))
    }

    fn str_u8(&mut self, what: &'static str) -> Result<String, DecodeError> {
        let len = self.take(1, what)?[0] as usize;
        self.string(len, what)
    }

    fn str_u16(&mut self, what: &'static str) -> Result<String, DecodeError> {
        let len = u16::from_le_bytes(self.array(what)?) as usize;
        self.string(len, what)
    }

    fn string(&mut self, len: usize, what: &'static str) -> Result<String, DecodeError> {
        let bytes = self.take(len, what)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| DecodeError::InvalidUtf8(what))
    }
}

/// Encrypts and authenticates datagrams with a key derived from a shared passphrase.
pub struct Cipher {
    aead: XChaCha20Poly1305,
}

impl Cipher {
    /// Derives the key with Argon2id, which makes guessing a short passphrase from captured
    /// traffic expensive. Returns `None` for an empty passphrase.
    pub fn from_passphrase(passphrase: &str) -> Option<Self> {
        if passphrase.is_empty() {
            return None;
        }
        let mut key = [0u8; 32];
        Argon2::default()
            .hash_password_into(passphrase.as_bytes(), KEY_SALT, &mut key)
            .expect("Argon2 output length and salt are valid constants");
        Some(Self {
            aead: XChaCha20Poly1305::new(&key.into()),
        })
    }

    pub fn seal(&self, plaintext: &[u8]) -> Vec<u8> {
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let mut out = Vec::with_capacity(plaintext.len() + DATAGRAM_OVERHEAD);
        out.extend_from_slice(&MAGIC);
        out.push(VERSION);
        let ciphertext = self
            .aead
            .encrypt(
                &nonce,
                Payload {
                    msg: plaintext,
                    aad: &out[..PREFIX_LEN],
                },
            )
            .expect("XChaCha20-Poly1305 encryption cannot fail for in-memory buffers");
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&ciphertext);
        out
    }

    pub fn open(&self, datagram: &[u8]) -> Result<Vec<u8>, DecodeError> {
        if datagram.len() < DATAGRAM_OVERHEAD {
            return Err(DecodeError::TooShort);
        }
        if datagram[..MAGIC.len()] != MAGIC {
            return Err(DecodeError::BadMagic);
        }
        let version = datagram[MAGIC.len()];
        if version != VERSION {
            return Err(DecodeError::UnsupportedVersion(version));
        }
        let (prefix, rest) = datagram.split_at(PREFIX_LEN);
        let (nonce, ciphertext) = rest.split_at(NONCE_LEN);
        self.aead
            .decrypt(
                XNonce::from_slice(nonce),
                Payload {
                    msg: ciphertext,
                    aad: prefix,
                },
            )
            .map_err(|_| DecodeError::Authentication)
    }
}

/// A random session id for a new sender process.
pub fn new_session_id() -> u64 {
    OsRng.next_u64()
}

/// Turns a hostname into a valid ROS namespace token.
pub fn hostname_to_namespace(hostname: &str) -> String {
    let mut ns: String = hostname
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    if ns.is_empty() || ns.starts_with(|c: char| c.is_ascii_digit()) {
        ns.insert(0, '_');
    }
    ns
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bundle() -> Bundle {
        Bundle {
            hostname: "nuc-1".into(),
            session: 42,
            seq: 7,
            entries: vec![
                Entry {
                    topic: "/cmd_vel".into(),
                    type_name: "geometry_msgs/msg/Twist".into(),
                    latched: false,
                    payload: vec![1, 2, 3],
                },
                Entry {
                    topic: "/field/map".into(),
                    type_name: "nav_msgs/msg/OccupancyGrid".into(),
                    latched: true,
                    payload: vec![],
                },
            ],
        }
    }

    #[test]
    fn bundle_roundtrip_and_length() {
        let b = bundle();
        let encoded = b.encode().unwrap();
        assert_eq!(encoded.len(), b.encoded_len());
        assert_eq!(Bundle::decode(&encoded).unwrap(), b);
    }

    #[test]
    fn decode_rejects_truncated_and_trailing() {
        let encoded = bundle().encode().unwrap();
        for cut in 0..encoded.len() {
            assert!(Bundle::decode(&encoded[..cut]).is_err(), "cut at {cut}");
        }
        let mut long = encoded.clone();
        long.push(0);
        assert_eq!(Bundle::decode(&long), Err(DecodeError::TrailingBytes(1)));
    }

    #[test]
    fn encode_rejects_long_hostname() {
        let mut b = bundle();
        b.hostname = "x".repeat(256);
        assert!(matches!(
            b.encode(),
            Err(EncodeError::FieldTooLong {
                field: "hostname",
                ..
            })
        ));
    }

    #[test]
    fn cipher_roundtrip() {
        let cipher = Cipher::from_passphrase("secret").unwrap();
        let datagram = cipher.seal(b"hello");
        assert_eq!(datagram.len(), 5 + DATAGRAM_OVERHEAD);
        assert_eq!(cipher.open(&datagram).unwrap(), b"hello");
    }

    #[test]
    fn cipher_rejects_wrong_key_and_tampering() {
        let a = Cipher::from_passphrase("a").unwrap();
        let b = Cipher::from_passphrase("b").unwrap();
        let datagram = a.seal(b"hello");
        assert_eq!(b.open(&datagram), Err(DecodeError::Authentication));

        for i in PREFIX_LEN..datagram.len() {
            let mut tampered = datagram.clone();
            tampered[i] ^= 1;
            assert_eq!(
                a.open(&tampered),
                Err(DecodeError::Authentication),
                "byte {i}"
            );
        }
        let mut bad_version = datagram.clone();
        bad_version[MAGIC.len()] = VERSION + 1;
        assert_eq!(
            a.open(&bad_version),
            Err(DecodeError::UnsupportedVersion(VERSION + 1))
        );
        assert_eq!(a.open(&datagram[..10]), Err(DecodeError::TooShort));
    }

    #[test]
    fn empty_passphrase_is_rejected() {
        assert!(Cipher::from_passphrase("").is_none());
    }

    #[test]
    fn namespace_sanitizing() {
        assert_eq!(hostname_to_namespace("nuc-1"), "nuc_1");
        assert_eq!(hostname_to_namespace("1robot"), "_1robot");
        assert_eq!(hostname_to_namespace("a.b"), "a_b");
    }
}

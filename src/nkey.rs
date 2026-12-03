//! NATS NKey decoding, nonce generation, and Ed25519 signature verification.
use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::{ED25519, UnparsedPublicKey};

/// Prefix byte for public user NKeys (`20 << 3`, base32-encodes to `'U'`).
const PREFIX_BYTE_USER: u8 = 20 << 3;
/// Raw bytes for a random INFO challenge nonce (128 bits -> 22 base64url chars).
const NONCE_RAW_LEN: usize = 16;

/// Decode a public user NKey (`U...`) into its raw 32-byte Ed25519 public key.
/// Validates unpadded RFC 4648 Base32, the `U` prefix byte, length, and CRC16.
pub fn decode_public_user_key(encoded: &str) -> Option<[u8; 32]> {
    let raw = decode_base32(encoded.as_bytes())?;
    if raw.len() != 35 || raw[0] != PREFIX_BYTE_USER {
        return None;
    }
    let expected = u16::from_le_bytes([raw[33], raw[34]]);
    if crc16_xmodem(&raw[..33]) != expected {
        return None;
    }
    let mut key = [0u8; 32];
    key.copy_from_slice(&raw[1..33]);
    Some(key)
}

/// Generate a fresh base64url-encoded (unpadded) random nonce for INFO.
pub fn generate_nonce() -> Option<String> {
    let rng = SystemRandom::new();
    let mut raw = [0u8; NONCE_RAW_LEN];
    rng.fill(&mut raw).ok()?;
    Some(encode_base64url(&raw))
}

/// Verify an Ed25519 signature (`sig` from CONNECT) over the ASCII `nonce` bytes.
/// Accepts unpadded base64url (standard in NATS clients) with fallback to
/// standard base64, matching nats-server.
pub fn verify_signature(public_key: &[u8; 32], nonce: &str, sig_b64: &str) -> bool {
    if nonce.is_empty() || sig_b64.is_empty() {
        return false;
    }
    let Some(sig) = decode_base64(sig_b64.as_bytes(), true)
        .or_else(|| decode_base64(sig_b64.as_bytes(), false))
    else {
        return false;
    };
    if sig.len() != 64 {
        return false;
    }
    UnparsedPublicKey::new(&ED25519, public_key)
        .verify(nonce.as_bytes(), &sig)
        .is_ok()
}

/// CRC16-CCITT (XMODEM: polynomial 0x1021, initial value 0x0000).
fn crc16_xmodem(data: &[u8]) -> u16 {
    let mut crc = 0u16;
    for &byte in data {
        crc ^= u16::from(byte) << 8;
        for _ in 0..8 {
            if crc & 0x8000 != 0 {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc <<= 1;
            }
        }
    }
    crc
}

/// Strict unpadded RFC 4648 uppercase Base32 decoder.
fn decode_base32(input: &[u8]) -> Option<Vec<u8>> {
    if input.is_empty() || matches!(input.len() % 8, 1 | 3 | 6) {
        return None;
    }
    let mut out = Vec::with_capacity((input.len() * 5) / 8);
    let mut acc: u32 = 0;
    let mut bits: u32 = 0;
    for &b in input {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'2'..=b'7' => b - b'2' + 26,
            _ => return None,
        };
        acc = (acc << 5) | u32::from(val);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    if acc != 0 {
        return None;
    }
    Some(out)
}

const B64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

pub fn encode_base64url(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(chunk.get(1).copied().unwrap_or(0));
        let b2 = u32::from(chunk.get(2).copied().unwrap_or(0));
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64URL[((triple >> 18) & 0x3f) as usize] as char);
        out.push(B64URL[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(B64URL[((triple >> 6) & 0x3f) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(B64URL[(triple & 0x3f) as usize] as char);
        }
    }
    out
}

/// Decode base64url (`url_safe = true`, unpadded or padded) or standard base64 (`url_safe = false`).
fn decode_base64(input: &[u8], url_safe: bool) -> Option<Vec<u8>> {
    let trimmed = if url_safe {
        // Accept raw URL encoding (no padding) as well as properly padded URL encoding.
        if input.contains(&b'=') {
            if !input.len().is_multiple_of(4) {
                return None;
            }
            strip_base64_padding(input)?
        } else {
            input
        }
    } else {
        if !input.len().is_multiple_of(4) {
            return None;
        }
        strip_base64_padding(input)?
    };
    if trimmed.len() % 4 == 1 {
        return None;
    }
    let mut out = Vec::with_capacity((trimmed.len() * 3) / 4);
    let mut acc: u32 = 0;
    let mut bits: u32 = 0;
    for &b in trimmed {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'-' if url_safe => 62,
            b'_' if url_safe => 63,
            b'+' if !url_safe => 62,
            b'/' if !url_safe => 63,
            _ => return None,
        };
        acc = (acc << 6) | u32::from(val);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    if acc != 0 {
        return None;
    }
    Some(out)
}

fn strip_base64_padding(input: &[u8]) -> Option<&[u8]> {
    let mut end = input.len();
    let mut pad = 0;
    while end > 0 && input[end - 1] == b'=' {
        end -= 1;
        pad += 1;
    }
    if pad > 2 || input[..end].contains(&b'=') {
        return None;
    }
    Some(&input[..end])
}

#[cfg(test)]
pub fn encode_public_key(prefix: u8, raw: &[u8; 32]) -> String {
    let mut buf = [0u8; 35];
    buf[0] = prefix;
    buf[1..33].copy_from_slice(raw);
    let crc = crc16_xmodem(&buf[..33]).to_le_bytes();
    buf[33] = crc[0];
    buf[34] = crc[1];
    encode_base32(&buf)
}

#[cfg(test)]
pub fn encode_public_user_key(raw: &[u8; 32]) -> String {
    encode_public_key(PREFIX_BYTE_USER, raw)
}

#[cfg(test)]
fn encode_base32(input: &[u8]) -> String {
    const B32: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let mut out = String::with_capacity((input.len() * 8).div_ceil(5));
    let mut acc: u32 = 0;
    let mut bits: u32 = 0;
    for &b in input {
        acc = (acc << 8) | u32::from(b);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            out.push(B32[((acc >> bits) & 0x1f) as usize] as char);
        }
    }
    if bits > 0 {
        out.push(B32[((acc << (5 - bits)) & 0x1f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::signature::{Ed25519KeyPair, KeyPair};

    fn fresh_keypair() -> (Ed25519KeyPair, [u8; 32], String) {
        let rng = SystemRandom::new();
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
        let kp = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
        let raw: [u8; 32] = kp.public_key().as_ref().try_into().unwrap();
        let encoded = encode_public_user_key(&raw);
        (kp, raw, encoded)
    }

    #[test]
    fn public_user_nkey_round_trips_and_rejects_bad_prefix_or_crc() {
        let (_kp, raw, encoded) = fresh_keypair();
        assert!(encoded.starts_with('U'));
        assert_eq!(encoded.len(), 56);
        assert_eq!(decode_public_user_key(&encoded), Some(raw));

        // Corrupt last character (breaks CRC16).
        let mut bad_crc = encoded.clone().into_bytes();
        bad_crc[55] = if bad_crc[55] == b'A' { b'B' } else { b'A' };
        assert_eq!(
            decode_public_user_key(std::str::from_utf8(&bad_crc).unwrap()),
            None
        );

        // Wrong entity prefix (Account 'A' = 0, Server 'N' = 13 << 3).
        assert_eq!(decode_public_user_key(&encode_public_key(0, &raw)), None);
        assert_eq!(
            decode_public_user_key(&encode_public_key(13 << 3, &raw)),
            None
        );

        // Lowercase, padded, or truncated encodings are rejected.
        assert_eq!(decode_public_user_key(&encoded.to_lowercase()), None);
        assert_eq!(decode_public_user_key(&format!("{encoded}=")), None);
        assert_eq!(decode_public_user_key(&encoded[..50]), None);
        assert_eq!(decode_public_user_key(""), None);
    }

    #[test]
    fn ed25519_nonce_signature_verifies_and_rejects_tampering() {
        let (kp, raw, encoded) = fresh_keypair();
        let decoded = decode_public_user_key(&encoded).unwrap();
        assert_eq!(decoded, raw);

        let nonce = generate_nonce().unwrap();
        assert_eq!(nonce.len(), 22);
        let sig = kp.sign(nonce.as_bytes());
        let sig_b64url = encode_base64url(sig.as_ref());

        assert!(verify_signature(&decoded, &nonce, &sig_b64url));
        assert!(!verify_signature(&decoded, "different-nonce", &sig_b64url));
        assert!(!verify_signature(&decoded, &nonce, ""));
        assert!(!verify_signature(&decoded, "", &sig_b64url));

        // Different key fails verification.
        let (_other, other_raw, _) = fresh_keypair();
        assert!(!verify_signature(&other_raw, &nonce, &sig_b64url));

        // Tampered signature fails verification.
        let mut tampered = sig.as_ref().to_vec();
        tampered[0] ^= 0x01;
        assert!(!verify_signature(
            &decoded,
            &nonce,
            &encode_base64url(&tampered)
        ));

        // Non-canonical trailing bits in base64url are rejected.
        assert!(!verify_signature(&decoded, &nonce, "AAAA=="));
    }

    #[test]
    fn nonces_are_unique_and_url_safe() {
        let a = generate_nonce().unwrap();
        let b = generate_nonce().unwrap();
        assert_ne!(a, b);
        assert!(
            a.bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
        );
    }
}

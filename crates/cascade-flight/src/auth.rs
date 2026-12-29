//! Authentication and loopback bind-safety checks for the Flight SQL server.

use std::net::SocketAddr;

use cascade_core::{CascadeError, Result};
use prost::Message;
use tonic::Status;
use tonic::metadata::{MetadataMap, MetadataValue};

use crate::proto::flight::BasicAuth;

/// Removes whitespace around a configured token, such as the newline at the end of a file. A token
/// that is empty or cannot be sent in a header is an error, as no client could ever match it.
pub fn normalize_token(token: &str) -> Result<String> {
    let token = token.trim();
    if token.is_empty() {
        return Err(CascadeError::Stream(
            "authentication token must not be empty".to_string(),
        ));
    }
    if !token.bytes().all(|b| (b' '..=b'~').contains(&b)) {
        return Err(CascadeError::Stream(
            "authentication token must only have printable ASCII characters".to_string(),
        ));
    }
    Ok(token.to_string())
}

/// What to tell the operator if clients would send the token over the network in clear text.
pub fn clear_text_warning(
    bind_addr: SocketAddr,
    auth_token: Option<&str>,
    tls: bool,
) -> Option<String> {
    (auth_token.is_some() && !tls && !bind_addr.ip().is_loopback()).then(|| {
        format!(
            "WARNING: clients send the authentication token and receive results in clear text on \
             {bind_addr}. Use --tls-cert and --tls-key, or bind to a loopback address behind a \
             TLS reverse proxy or a tunnel"
        )
    })
}

/// Validates that non-loopback bindings are authenticated or explicitly allowed.
pub fn validate_bind_security(
    bind_addr: SocketAddr,
    auth_token: Option<&str>,
    allow_unauthenticated: bool,
) -> Result<()> {
    if let Some(token) = auth_token {
        normalize_token(token)?;
    }
    if !bind_addr.ip().is_loopback() && auth_token.is_none() && !allow_unauthenticated {
        return Err(CascadeError::Stream(format!(
            "refusing to bind Flight SQL server to non-loopback address {bind_addr} without \
             --auth-token (or CASCADE_FLIGHT_TOKEN); pass --allow-unauthenticated to override"
        )));
    }
    Ok(())
}

/// Checks the `authorization: Bearer <token>` gRPC header when `expected` is configured.
pub fn check_bearer_auth(
    metadata: &MetadataMap,
    expected: Option<&str>,
) -> std::result::Result<(), Box<Status>> {
    let Some(expected) = expected else {
        return Ok(());
    };
    let token = extract_bearer_token(metadata).ok_or_else(|| {
        Box::new(Status::unauthenticated(
            "missing Bearer authorization token",
        ))
    })?;
    if !ct_eq(token.as_bytes(), expected.as_bytes()) {
        return Err(Box::new(Status::unauthenticated(
            "invalid Bearer authorization token",
        )));
    }
    Ok(())
}

/// Authenticates a `Handshake` call using HTTP `Bearer`, HTTP `Basic`, or `BasicAuth` payload.
/// Returns the bearer metadata value to attach to the `Handshake` response headers when auth is set.
pub fn authenticate_handshake(
    metadata: &MetadataMap,
    payload: &[u8],
    expected: Option<&str>,
) -> std::result::Result<Option<MetadataValue<tonic::metadata::Ascii>>, Box<Status>> {
    let Some(expected) = expected else {
        return Ok(None);
    };
    let authenticated =
        check_handshake_headers(metadata, expected) || check_handshake_payload(payload, expected);
    if !authenticated {
        return Err(Box::new(Status::unauthenticated(
            "Flight SQL handshake authentication failed",
        )));
    }
    let header_val = format!("Bearer {expected}").parse().map_err(|_| {
        Box::new(Status::internal(
            "configured auth token is not valid ASCII header value",
        ))
    })?;
    Ok(Some(header_val))
}

fn check_handshake_headers(metadata: &MetadataMap, expected: &str) -> bool {
    if let Some(bearer) = extract_bearer_token(metadata)
        && ct_eq(bearer.as_bytes(), expected.as_bytes())
    {
        return true;
    }
    if let Some(raw) = extract_auth_header(metadata)
        && let Some(encoded) = strip_prefix_ascii_ci(raw, "basic ")
        && let Some(decoded) = decode_base64(encoded.trim().as_bytes())
        && let Ok(text) = std::str::from_utf8(&decoded)
        && let Some((user, pass)) = text.split_once(':')
    {
        return ct_eq(pass.as_bytes(), expected.as_bytes())
            || ct_eq(user.as_bytes(), expected.as_bytes());
    }
    false
}

fn check_handshake_payload(payload: &[u8], expected: &str) -> bool {
    if payload.is_empty() {
        return false;
    }
    if let Ok(basic) = BasicAuth::decode(payload) {
        return ct_eq(basic.password.as_bytes(), expected.as_bytes())
            || ct_eq(basic.username.as_bytes(), expected.as_bytes());
    }
    false
}

fn extract_auth_header(metadata: &MetadataMap) -> Option<&str> {
    metadata.get("authorization")?.to_str().ok()
}

fn extract_bearer_token(metadata: &MetadataMap) -> Option<&str> {
    let raw = extract_auth_header(metadata)?;
    strip_prefix_ascii_ci(raw, "bearer ").map(str::trim)
}

fn strip_prefix_ascii_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    let head = s.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then(|| s.get(prefix.len()..))
        .flatten()
}

/// Compares with the configured token `b`. Nothing matches an empty one.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if b.is_empty() || a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Encodes `input` as standard Base64 (used for HTTP Basic auth in the client).
pub fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// Decodes standard Base64 iteratively without external dependencies.
fn decode_base64(input: &[u8]) -> Option<Vec<u8>> {
    if !input.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity((input.len() / 4) * 3);
    for chunk in input.as_chunks::<4>().0 {
        let v0 = b64_val(chunk[0])?;
        let v1 = b64_val(chunk[1])?;
        out.push((v0 << 2) | (v1 >> 4));
        if chunk[2] == b'=' {
            if chunk[3] != b'=' {
                return None;
            }
            break;
        }
        let v2 = b64_val(chunk[2])?;
        out.push((v1 << 4) | (v2 >> 2));
        if chunk[3] == b'=' {
            break;
        }
        let v3 = b64_val(chunk[3])?;
        out.push((v2 << 6) | v3);
    }
    Some(out)
}

fn b64_val(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

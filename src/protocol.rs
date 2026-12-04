// src/protocol.rs
use crate::error::{ServerError, ServerResult};
use bytes::{Bytes, BytesMut}; // Added BufMut
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct ConnectOptions {
    #[serde(default = "default_true")]
    pub verbose: bool,
    #[serde(default = "default_true")]
    pub pedantic: bool,
    #[serde(default)]
    pub tls_required: bool,
    pub auth_token: Option<String>,
    pub user: Option<String>,
    pub pass: Option<String>,
    pub name: Option<String>,
    pub lang: Option<String>,
    pub version: Option<String>,
    pub protocol: Option<i32>,
    #[serde(default = "default_true")]
    pub echo: bool,
    #[serde(default)]
    pub sig: Option<String>,
    #[serde(default)]
    pub jwt: Option<String>,
    #[serde(default)]
    pub no_responders: Option<bool>,
    #[serde(default)]
    pub headers: Option<bool>,
    #[serde(default)]
    pub nkey: Option<String>,
    /// Route or leafnode CONNECT: the peer's cluster name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster: Option<String>,
    /// Leafnode CONNECT: the remote server's unique ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_id: Option<String>,
    /// Leafnode CONNECT: remote account hint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_account: Option<String>,
    /// Leafnode CONNECT: negotiated compression mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compress_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain: Option<String>,
}

fn default_true() -> bool {
    true
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self {
            verbose: true,
            pedantic: true,
            tls_required: false,
            echo: true,
            auth_token: None,
            user: None,
            pass: None,
            name: None,
            lang: None,
            version: None,
            protocol: None,
            sig: None,
            jwt: None,
            no_responders: None,
            headers: None,
            nkey: None,
            cluster: None,
            server_id: None,
            remote_account: None,
            compress_mode: None,
            domain: None,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct ServerInfo {
    pub server_id: String,
    pub server_name: String,
    pub version: String,
    pub go: String,
    pub host: String,
    pub port: u16,
    pub headers: bool,
    pub max_payload: usize,
    pub proto: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_required: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls_required: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls_verify: Option<bool>,
    /// Client addresses of the cluster; in a route INFO, the sender's own.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connect_urls: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ws_connect_urls: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ldm: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_commit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jetstream: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ip: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_ip: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nonce: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain: Option<String>,
    /// Wisp extension in route INFO: this server settles a mutual dial by
    /// keeping the connection dialed by the smaller server ID. nats-server
    /// ignores the field and keeps whichever connection it registered first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dialer_tiebreak: Option<bool>,
    /// Leafnode INFO: leafnode listener URLs of this server or cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leafnode_urls: Option<Vec<String>>,
    /// Leafnode INFO: hub sends a second INFO after CONNECT.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub info_on_connect: Option<bool>,
    /// Leafnode INFO: marks the post-CONNECT INFO line.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_info: Option<bool>,
    /// Leafnode INFO: account assigned to the leaf on the hub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_account: Option<String>,
    /// Leafnode INFO: compression mode offered by the hub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression: Option<String>,
}

impl ServerInfo {
    /// Returns the INFO line ready to be sent.
    /// Optimization Note: Still allocates String twice (serde_json + format!).
    /// Returning Bytes would be more efficient but changes the API.
    pub fn to_wire_string(&self) -> ServerResult<String> {
        let json = serde_json::to_string(self)?;
        // Using Ok(...) here to avoid redundant format! if not needed,
        // but if performance is critical, consider returning Bytes or writing directly to buffer.
        Ok(format!("INFO {}\r\n", json))
    }
}

/// Zero-allocation version of parse_command_line that works with bytes.
/// Returns (command_bytes, args_bytes) without any string allocations.
/// The caller is responsible for converting to strings if needed.
pub fn parse_command_line_bytes(line: &[u8]) -> ServerResult<(&[u8], &[u8])> {
    // Skip leading whitespace
    let mut start = 0;
    while start < line.len() && line[start].is_ascii_whitespace() {
        start += 1;
    }

    if start >= line.len() {
        return Err(ServerError::InvalidProtocol(
            "Empty line received".to_string(),
        ));
    }

    let trimmed_line = &line[start..];

    // Find first whitespace character
    for (i, &byte) in trimmed_line.iter().enumerate() {
        if byte.is_ascii_whitespace() {
            let command = &trimmed_line[..i];

            // Skip whitespace to find start of args
            let mut args_start = i;
            while args_start < trimmed_line.len() && trimmed_line[args_start].is_ascii_whitespace()
            {
                args_start += 1;
            }

            let args = if args_start < trimmed_line.len() {
                &trimmed_line[args_start..]
            } else {
                &[]
            };

            return Ok((command, args));
        }
    }

    // No whitespace found, entire line is the command
    Ok((trimmed_line, &[]))
}

/// Helper function to check if byte slice matches a command (case-insensitive ASCII)
pub fn command_matches(command_bytes: &[u8], target: &[u8]) -> bool {
    command_bytes.eq_ignore_ascii_case(target)
}

/// Fast-path parser for plain ASCII `PUB <subject> <size>` without reply-to.
/// Returns `None` if the line has non-ASCII bytes, wildcards, a reply-to, or
/// unusual whitespace, so the caller falls back to full `parse_pub_args`.
#[inline]
pub fn try_parse_pub_simple(args: &[u8]) -> Option<(&str, usize)> {
    let mut i = 0;
    while i < args.len() && args[i] == b' ' {
        i += 1;
    }
    let subj_start = i;
    while i < args.len() {
        let b = args[i];
        if b == b' ' {
            break;
        }
        if b >= 0x80 || b == b'*' || b == b'>' || b.is_ascii_whitespace() {
            return None;
        }
        i += 1;
    }
    if i == subj_start || i >= args.len() {
        return None;
    }
    let subj_end = i;
    while i < args.len() && args[i] == b' ' {
        i += 1;
    }
    if i >= args.len() {
        return None;
    }
    let mut size = 0usize;
    let mut digits = 0usize;
    while i < args.len() {
        let b = args[i];
        if b.is_ascii_digit() {
            size = size.checked_mul(10)?.checked_add((b - b'0') as usize)?;
            digits += 1;
            i += 1;
        } else {
            break;
        }
    }
    if digits == 0 {
        return None;
    }
    while i < args.len() && args[i] == b' ' {
        i += 1;
    }
    if i != args.len() {
        return None;
    }
    // SAFETY: all bytes in subj_start..subj_end were verified < 0x80 (valid ASCII/UTF-8).
    let subject = std::str::from_utf8(&args[subj_start..subj_end]).ok()?;
    Some((subject, size))
}

/// Fast-path parser for plain ASCII `RMSG <account> <subject> <size>` without
/// reply-to or queue groups. Falls back to `parse_rmsg_args` otherwise.
#[inline]
pub fn try_parse_rmsg_simple(args: &[u8]) -> Option<(&str, &str, usize)> {
    let mut i = 0;
    while i < args.len() && args[i] == b' ' {
        i += 1;
    }
    let acc_start = i;
    while i < args.len() {
        let b = args[i];
        if b == b' ' {
            break;
        }
        if b >= 0x80 || b.is_ascii_whitespace() {
            return None;
        }
        i += 1;
    }
    if i == acc_start || i >= args.len() {
        return None;
    }
    let acc_end = i;
    while i < args.len() && args[i] == b' ' {
        i += 1;
    }
    let subj_start = i;
    let mut prev_dot = true;
    while i < args.len() {
        let b = args[i];
        if b == b' ' {
            break;
        }
        if b >= 0x80 || b == b'*' || b == b'>' || b.is_ascii_whitespace() {
            return None;
        }
        if b == b'.' {
            if prev_dot {
                return None;
            }
            prev_dot = true;
        } else {
            prev_dot = false;
        }
        i += 1;
    }
    if i == subj_start || prev_dot || i >= args.len() {
        return None;
    }
    let subj_end = i;
    while i < args.len() && args[i] == b' ' {
        i += 1;
    }
    if i >= args.len() {
        return None;
    }
    let mut size = 0usize;
    let mut digits = 0usize;
    while i < args.len() {
        let b = args[i];
        if b.is_ascii_digit() {
            size = size.checked_mul(10)?.checked_add((b - b'0') as usize)?;
            digits += 1;
            i += 1;
        } else {
            break;
        }
    }
    if digits == 0 {
        return None;
    }
    while i < args.len() && args[i] == b' ' {
        i += 1;
    }
    if i != args.len() {
        return None;
    }
    let account = std::str::from_utf8(&args[acc_start..acc_end]).ok()?;
    let subject = std::str::from_utf8(&args[subj_start..subj_end]).ok()?;
    Some((account, subject, size))
}

/// Returns true if the subject contains wildcard tokens (`*` or `>`)
pub fn subject_contains_wildcard(subject: &str) -> bool {
    if memchr::memchr2(b'*', b'>', subject.as_bytes()).is_none() {
        return false;
    }
    subject.split('.').any(|token| token == "*" || token == ">")
}

/// Helper function to parse PUB command arguments from the arguments string.
/// Returns (subject, reply_to, size) as borrows into `args_str`.
/// Optimized: avoids String allocations on the hot path.
pub fn parse_pub_args(args_str: &str) -> ServerResult<(&str, Option<&str>, usize)> {
    let mut parts = args_str.split_ascii_whitespace();

    let subject = parts.next();
    let part2 = parts.next();
    let part3 = parts.next();
    let trailing = parts.next();

    match (subject, part2, part3, trailing) {
        (Some(subj), Some(size_str), None, None) => {
            if subject_contains_wildcard(subj) {
                return Err(ServerError::InvalidArgument {
                    command: "PUB".to_string(),
                    argument: format!("wildcard subjects are not allowed: '{}'", subj),
                });
            }
            let size = size_str
                .parse::<usize>()
                .map_err(|_| ServerError::InvalidArgument {
                    command: "PUB".to_string(),
                    argument: format!("Invalid size: {}", size_str),
                })?;
            Ok((subj, None, size))
        }
        (Some(subj), Some(reply), Some(size_str), None) => {
            if subject_contains_wildcard(subj) {
                return Err(ServerError::InvalidArgument {
                    command: "PUB".to_string(),
                    argument: format!("wildcard subjects are not allowed: '{}'", subj),
                });
            }
            let size = size_str
                .parse::<usize>()
                .map_err(|_| ServerError::InvalidArgument {
                    command: "PUB".to_string(),
                    argument: format!("Invalid size: {}", size_str),
                })?;
            Ok((subj, Some(reply), size))
        }
        _ => Err(ServerError::InvalidCommand(format!(
            "Incorrect number/format of arguments for PUB: '{}'",
            args_str
        ))),
    }
}

/// Helper function to parse SUB command arguments from the arguments string.
/// Returns (subject, queue_group, sid) as borrows into `args_str`.
pub fn parse_sub_args(args_str: &str) -> ServerResult<(&str, Option<&str>, &str)> {
    let mut parts = args_str.split_ascii_whitespace();

    let subject = parts.next();
    let part2 = parts.next();
    let part3 = parts.next();
    let trailing = parts.next();

    match (subject, part2, part3, trailing) {
        (Some(subj), Some(sid_str), None, None) => Ok((subj, None, sid_str)),
        (Some(subj), Some(qg), Some(sid_str), None) => Ok((subj, Some(qg), sid_str)),
        _ => Err(ServerError::InvalidCommand(format!(
            "Incorrect number/format of arguments for SUB: '{}'",
            args_str
        ))),
    }
}

/// Helper function to parse UNSUB command arguments from the arguments string.
/// Returns (sid, max_msgs) as borrows into `args_str`.
pub fn parse_unsub_args(args_str: &str) -> ServerResult<(&str, Option<u64>)> {
    let mut parts = args_str.split_ascii_whitespace();

    let sid_str = parts.next();
    let max_msgs_str = parts.next();
    let trailing = parts.next();

    match (sid_str, max_msgs_str, trailing) {
        (Some(sid), None, None) => Ok((sid, None)),
        (Some(sid), Some(max_str), None) => {
            let max_msgs = max_str
                .parse::<u64>()
                .map_err(|_| ServerError::InvalidArgument {
                    command: "UNSUB".to_string(),
                    argument: format!("Invalid max_msgs: {}", max_str),
                })?;
            Ok((sid, Some(max_msgs)))
        }
        _ => Err(ServerError::InvalidCommand(format!(
            "Incorrect number/format of arguments for UNSUB: '{}'",
            args_str
        ))),
    }
}

/// Helper function to parse CONNECT command arguments from the arguments string.
/// The entire arguments string is treated as the JSON payload.
pub fn parse_connect_args(args_str: &str) -> ServerResult<ConnectOptions> {
    // args_str should contain the JSON object. It might be empty if client sends "CONNECT\r\n"
    // NATS spec seems to imply the JSON object *must* be present, even if empty '{}'
    if args_str.is_empty() {
        // NATS server accepts CONNECT without args as default options.
        // If strict adherence is needed, return Err here. Let's allow empty.
        // Ok(ConnectOptions::default())
        // Original stricter version:
        return Err(ServerError::MissingArgument(
            "CONNECT requires JSON options argument".to_string(),
        ));
    }
    // Using from_slice might be marginally faster if args_str originates from bytes anyway,
    // but from_str is fine. serde_json performance dominates here.
    serde_json::from_str(args_str)
        .map_err(|_| ServerError::InvalidProtocol("Invalid CONNECT options".into()))
}

pub fn format_msg_header_prefix(subject: &str, sid: &str) -> Bytes {
    let prefix_len = 4 + subject.len() + 1 + sid.len() + 1;
    let mut buf = BytesMut::with_capacity(prefix_len);

    buf.extend_from_slice(b"MSG ");
    buf.extend_from_slice(subject.as_bytes());
    buf.extend_from_slice(b" ");
    buf.extend_from_slice(sid.as_bytes());
    buf.extend_from_slice(b" ");

    buf.freeze()
}

/// Format a protocol error response.
pub fn format_err(message: &str) -> Bytes {
    // Estimate length: -ERR ' + message + '\r\n
    let cap = 6 + message.len() + 3;
    let mut buf = BytesMut::with_capacity(cap);

    buf.extend_from_slice(b"-ERR '");
    buf.extend_from_slice(message.as_bytes());
    buf.extend_from_slice(b"'\r\n");

    buf.freeze()
}

///// Formats a HashMap into the NATS header wire format.
///// Includes the leading `NATS/1.0\r\n` and trailing `\r\n`.
///// Note: This function itself performs allocations for the BytesMut,
///// but avoids intermediate Strings for the lines.
// pub fn format_headers_to_wire(headers_map: &HashMap<String, String>) -> Bytes {
//     if headers_map.is_empty() {
//         // NATS/1.0\r\n\r\n (version line + empty line for end of headers)
//         return Bytes::from_static(b"NATS/1.0\r\n\r\n");
//     }

//     // Estimate capacity: Version line + (key + : + value + \r\n) * num_headers + final \r\n
//     let mut estimated_cap = 10; // "NATS/1.0\r\n" + "\r\n"
//     for (key, value) in headers_map {
//         estimated_cap += key.len() + 2 + value.len() + 2; // ": " + "\r\n"
//     }

//     let mut buf = BytesMut::with_capacity(estimated_cap);
//     buf.extend_from_slice(b"NATS/1.0\r\n"); // Version line is mandatory

//     for (key, value) in headers_map {
//         // Basic validation could be added here (e.g., no ':' in key, no CRLF in key/value)
//         // if needed, but keep it lean for performance.
//         buf.extend_from_slice(key.as_bytes());
//         buf.extend_from_slice(b": "); // Use space after colon as per common practice
//         buf.extend_from_slice(value.as_bytes());
//         buf.extend_from_slice(b"\r\n");
//     }

//     // Final empty line signifies end of headers
//     buf.extend_from_slice(b"\r\n");

//     buf.freeze()
// }

pub fn valid_publish_subject(subject: &str) -> bool {
    !subject.is_empty()
        && subject.split('.').all(|t| {
            !t.is_empty()
                && !t
                    .bytes()
                    .any(|b| b.is_ascii_whitespace() || b == 0 || b == b'*' || b == b'>')
        })
}

pub fn parse_hpub_args(args: &str) -> ServerResult<(&str, Option<&str>, usize, usize)> {
    let mut tokens = args.split_ascii_whitespace();
    let subject = tokens.next();
    let a = tokens.next();
    let b = tokens.next();
    let c = tokens.next();
    let extra = tokens.next();
    let (subject, reply, header, total) = match (subject, a, b, c, extra) {
        (Some(s), Some(h), Some(n), None, None) => (s, None, h, n),
        (Some(s), Some(r), Some(h), Some(n), None) => (s, Some(r), h, n),
        _ => {
            return Err(ServerError::InvalidProtocol(
                "Invalid HPUB arguments".into(),
            ));
        }
    };
    let parse = |s: &str| {
        s.parse::<usize>()
            .map_err(|_| ServerError::InvalidProtocol("Invalid HPUB size".into()))
    };
    let (header, total) = (parse(header)?, parse(total)?);
    if header < 12 || header > total || reply.is_some_and(|r| !valid_publish_subject(r)) {
        return Err(ServerError::InvalidProtocol(
            "Invalid HPUB header length or reply".into(),
        ));
    }
    Ok((subject, reply, header, total))
}

/// Routed message arguments: `RMSG <account> <subject> [reply] <size>`, or
/// with queue groups `RMSG <account> <subject> + <reply> <queue>... <size>`
/// and `RMSG <account> <subject> | <queue>... <size>`. The header form is
/// `HMSG <account> <subject> [reply] <header_len> <total>`, as HPUB does.
#[derive(Debug, PartialEq, Eq)]
pub struct RoutedArgs<'a> {
    pub account: &'a str,
    pub subject: &'a str,
    pub reply: Option<&'a str>,
    pub queues: Vec<&'a str>,
    pub header_len: Option<usize>,
    pub size: usize,
}

pub fn parse_rmsg_args(args: &str, headers: bool) -> ServerResult<RoutedArgs<'_>> {
    // Up to five tokens (account, subject, reply, two sizes) cover every
    // routed message without queue names; split those without allocating.
    let mut fixed = [""; 5];
    let mut count = 0;
    for token in args.split_ascii_whitespace() {
        if count == fixed.len() {
            let tokens: Vec<&str> = args.split_ascii_whitespace().collect();
            return parse_rmsg_tokens(&tokens, headers);
        }
        fixed[count] = token;
        count += 1;
    }
    parse_rmsg_tokens(&fixed[..count], headers)
}

fn parse_rmsg_tokens<'a>(tokens: &[&'a str], headers: bool) -> ServerResult<RoutedArgs<'a>> {
    let error = || ServerError::InvalidProtocol("Invalid RMSG arguments".into());
    let parse = |s: &str| s.parse::<usize>().map_err(|_| error());
    let sizes = if headers { 2 } else { 1 };
    if tokens.len() < 2 + sizes {
        return Err(error());
    }
    let (middle, size_tokens) = tokens[2..].split_at(tokens.len() - 2 - sizes);
    let (header_len, size) = if headers {
        (Some(parse(size_tokens[0])?), parse(size_tokens[1])?)
    } else {
        (None, parse(size_tokens[0])?)
    };
    if header_len.is_some_and(|h| h < 12 || h > size) {
        return Err(error());
    }
    let (reply, queues) = match middle {
        [] => (None, Vec::new()),
        [reply] => (Some(*reply), Vec::new()),
        ["+", reply, queues @ ..] => (Some(*reply), queues.to_vec()),
        ["|", queues @ ..] => (None, queues.to_vec()),
        _ => return Err(error()),
    };
    if !valid_publish_subject(tokens[1])
        || tokens[0].is_empty()
        || reply.is_some_and(|r| !valid_publish_subject(r))
        || queues.iter().any(|q| q.is_empty())
    {
        return Err(error());
    }
    Ok(RoutedArgs {
        account: tokens[0],
        subject: tokens[1],
        reply,
        queues,
        header_len,
        size,
    })
}

/// `RS+ <account> <subject> [<queue> <weight>]`; a zero weight withdraws.
/// Returns (account, subject, queue, weight).
pub fn parse_rs_plus_args(args: &str) -> ServerResult<(&str, &str, Option<&str>, u32)> {
    let tokens: Vec<&str> = args.split_ascii_whitespace().collect();
    match tokens.as_slice() {
        [account, subject] => Ok((account, subject, None, 1)),
        [account, subject, queue, weight] => {
            let weight = weight
                .parse()
                .map_err(|_| ServerError::InvalidProtocol("Invalid RS+ weight".into()))?;
            Ok((account, subject, Some(queue), weight))
        }
        _ => Err(ServerError::InvalidProtocol("Invalid RS+ arguments".into())),
    }
}

/// `RS- <account> <subject> [<queue>]`.
pub fn parse_rs_minus_args(args: &str) -> ServerResult<(&str, &str, Option<&str>)> {
    let tokens: Vec<&str> = args.split_ascii_whitespace().collect();
    match tokens.as_slice() {
        [account, subject] => Ok((account, subject, None)),
        [account, subject, queue] => Ok((account, subject, Some(queue))),
        _ => Err(ServerError::InvalidProtocol("Invalid RS- arguments".into())),
    }
}

/// Leafnode message arguments: `LMSG <subject> [reply] <size>`, or with queue
/// groups `LMSG <subject> + <reply> <queue>... <size>` and
/// `LMSG <subject> | <queue>... <size>`. The header form is `HMSG` with
/// `<header_len> <total>` instead of `<size>`.
#[derive(Debug, PartialEq, Eq)]
pub struct LeafMessageArgs<'a> {
    pub subject: &'a str,
    pub reply: Option<&'a str>,
    pub queues: Vec<&'a str>,
    pub header_len: Option<usize>,
    pub size: usize,
}

pub fn parse_lmsg_args(args: &str, headers: bool) -> ServerResult<LeafMessageArgs<'_>> {
    // Up to four tokens (subject, reply, header_len, total) cover every leaf
    // message without queue names; split those without allocating.
    let mut fixed = [""; 4];
    let mut count = 0;
    for token in args.split_ascii_whitespace() {
        if count == fixed.len() {
            let tokens: Vec<&str> = args.split_ascii_whitespace().collect();
            return parse_lmsg_tokens(&tokens, headers);
        }
        fixed[count] = token;
        count += 1;
    }
    parse_lmsg_tokens(&fixed[..count], headers)
}

fn parse_lmsg_tokens<'a>(tokens: &[&'a str], headers: bool) -> ServerResult<LeafMessageArgs<'a>> {
    let error = || ServerError::InvalidProtocol("Invalid LMSG arguments".into());
    let parse = |s: &str| s.parse::<usize>().map_err(|_| error());
    let sizes = if headers { 2 } else { 1 };
    if tokens.len() < 1 + sizes {
        return Err(error());
    }
    let (middle, size_tokens) = tokens[1..].split_at(tokens.len() - 1 - sizes);
    let (header_len, size) = if headers {
        (Some(parse(size_tokens[0])?), parse(size_tokens[1])?)
    } else {
        (None, parse(size_tokens[0])?)
    };
    if header_len.is_some_and(|h| h < 12 || h > size) {
        return Err(error());
    }
    let (reply, queues) = match middle {
        [] => (None, Vec::new()),
        [reply] if *reply != "|" && *reply != "+" => (Some(*reply), Vec::new()),
        ["+", reply, queues @ ..] if !queues.is_empty() => (Some(*reply), queues.to_vec()),
        ["|", queues @ ..] if !queues.is_empty() => (None, queues.to_vec()),
        _ => return Err(error()),
    };
    if !valid_publish_subject(tokens[0])
        || reply.is_some_and(|r| !valid_publish_subject(r))
        || queues.iter().any(|q| q.is_empty())
    {
        return Err(error());
    }
    Ok(LeafMessageArgs {
        subject: tokens[0],
        reply,
        queues,
        header_len,
        size,
    })
}

/// `LS+ <subject> [<queue> [<weight>]]`; a zero weight withdraws.
/// Returns (subject, queue, weight).
pub fn parse_ls_plus_args(args: &str) -> ServerResult<(&str, Option<&str>, u32)> {
    let mut parts = args.split_ascii_whitespace();
    let subject = parts.next();
    let queue = parts.next();
    let weight = parts.next();
    let extra = parts.next();
    match (subject, queue, weight, extra) {
        (Some(subject), None, None, None) => Ok((subject, None, 1)),
        (Some(subject), Some(queue), None, None) => Ok((subject, Some(queue), 1)),
        (Some(subject), Some(queue), Some(weight), None) => {
            let weight = weight
                .parse()
                .map_err(|_| ServerError::InvalidProtocol("Invalid LS+ weight".into()))?;
            Ok((subject, Some(queue), weight))
        }
        _ => Err(ServerError::InvalidProtocol("Invalid LS+ arguments".into())),
    }
}

/// `LS- <subject> [<queue>]`.
pub fn parse_ls_minus_args(args: &str) -> ServerResult<(&str, Option<&str>)> {
    let mut parts = args.split_ascii_whitespace();
    let subject = parts.next();
    let queue = parts.next();
    let extra = parts.next();
    match (subject, queue, extra) {
        (Some(subject), None, None) => Ok((subject, None)),
        (Some(subject), Some(queue), None) => Ok((subject, Some(queue))),
        _ => Err(ServerError::InvalidProtocol("Invalid LS- arguments".into())),
    }
}

/// Encode leafnode interest for one subject: `LS-` when `count` is zero,
/// otherwise `LS+` with the queue weight for queue groups.
pub fn leaf_interest_frame(subject: &str, queue: Option<&str>, count: usize) -> Bytes {
    let mut frame = String::with_capacity(12 + subject.len() + queue.map_or(0, |q| q.len() + 8));
    frame.push_str(if count > 0 { "LS+ " } else { "LS- " });
    frame.push_str(subject);
    if let Some(queue) = queue {
        frame.push(' ');
        frame.push_str(queue);
        if count > 0 {
            frame.push(' ');
            frame.push_str(itoa::Buffer::new().format(count));
        }
    }
    frame.push_str("\r\n");
    Bytes::from(frame)
}

pub fn validate_headers(headers: &[u8]) -> ServerResult<()> {
    if !(headers.starts_with(b"NATS/1.0\r\n") || headers.starts_with(b"NATS/1.0 "))
        || !headers.ends_with(b"\r\n\r\n")
    {
        return Err(ServerError::InvalidProtocol(
            "Invalid message headers".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routed_message_arguments_follow_the_nats_reply_indicators() {
        let plain = parse_rmsg_args("$G a.b 3", false).unwrap();
        assert_eq!(
            (plain.account, plain.subject, plain.reply, plain.size),
            ("$G", "a.b", None, 3)
        );
        assert!(plain.queues.is_empty());
        let reply = parse_rmsg_args("$G a.b inbox 3", false).unwrap();
        assert_eq!((reply.reply, plain.header_len), (Some("inbox"), None));
        let both = parse_rmsg_args("$G a.b + inbox q1 q2 3", false).unwrap();
        assert_eq!(
            (both.reply, both.queues.as_slice()),
            (Some("inbox"), ["q1", "q2"].as_slice())
        );
        let queues = parse_rmsg_args("$G a.b | q1 3", false).unwrap();
        assert_eq!(
            (queues.reply, queues.queues.as_slice()),
            (None, ["q1"].as_slice())
        );
        let headers = parse_rmsg_args("acc a | q1 12 20", true).unwrap();
        assert_eq!(
            (headers.header_len, headers.size, headers.queues.len()),
            (Some(12), 20, 1)
        );
        for bad in [
            "$G",
            "$G a",
            "$G a.* 3",
            "$G a x inbox 3",
            "$G a ? inbox q 3",
        ] {
            assert!(parse_rmsg_args(bad, false).is_err(), "{bad}");
        }
        assert!(parse_rmsg_args("$G a 30 12", true).is_err());
        assert_eq!(
            parse_rs_plus_args("$G a.b").unwrap(),
            ("$G", "a.b", None, 1)
        );
        assert_eq!(
            parse_rs_plus_args("$G a.b q 2").unwrap(),
            ("$G", "a.b", Some("q"), 2)
        );
        assert!(parse_rs_plus_args("$G a.b q").is_err());
        assert_eq!(
            parse_rs_minus_args("$G a.b q").unwrap(),
            ("$G", "a.b", Some("q"))
        );
        assert!(parse_rs_minus_args("$G").is_err());
    }

    #[test]
    fn leafnode_messages_and_interest_follow_the_nats_leaf_protocol() {
        let plain = parse_lmsg_args("a.b 3", false).unwrap();
        assert_eq!(
            (plain.subject, plain.reply, plain.size, plain.header_len),
            ("a.b", None, 3, None)
        );
        assert!(plain.queues.is_empty());

        let reply = parse_lmsg_args("a.b inbox 3", false).unwrap();
        assert_eq!(reply.reply, Some("inbox"));

        let both = parse_lmsg_args("a.b + inbox q1 q2 3", false).unwrap();
        assert_eq!(
            (both.reply, both.queues.as_slice()),
            (Some("inbox"), ["q1", "q2"].as_slice())
        );

        let queues = parse_lmsg_args("a.b | q1 3", false).unwrap();
        assert_eq!(
            (queues.reply, queues.queues.as_slice()),
            (None, ["q1"].as_slice())
        );

        let headers = parse_lmsg_args("a.b | q1 12 20", true).unwrap();
        assert_eq!(
            (headers.header_len, headers.size, headers.queues.as_slice()),
            (Some(12), 20, ["q1"].as_slice())
        );

        let headers_reply_q = parse_lmsg_args("a.b + inbox q1 12 20", true).unwrap();
        assert_eq!(
            (
                headers_reply_q.reply,
                headers_reply_q.queues.as_slice(),
                headers_reply_q.header_len,
                headers_reply_q.size
            ),
            (Some("inbox"), ["q1"].as_slice(), Some(12), 20)
        );

        for bad in [
            "",
            "a.b",
            "a.* 3",
            "a.b | 3",
            "a.b + inbox 3",
            "a.b x inbox 3",
            "a.b ? inbox q 3",
        ] {
            assert!(parse_lmsg_args(bad, false).is_err(), "{bad}");
        }
        assert!(parse_lmsg_args("a.b 30 12", true).is_err());
        assert!(parse_lmsg_args("a.b 10 20", true).is_err());

        assert_eq!(parse_ls_plus_args("a.b").unwrap(), ("a.b", None, 1));
        assert_eq!(parse_ls_plus_args("a.b q").unwrap(), ("a.b", Some("q"), 1));
        assert_eq!(
            parse_ls_plus_args("a.b q 3").unwrap(),
            ("a.b", Some("q"), 3)
        );
        assert_eq!(
            parse_ls_plus_args("a.b q 0").unwrap(),
            ("a.b", Some("q"), 0)
        );
        assert!(parse_ls_plus_args("").is_err());
        assert!(parse_ls_plus_args("a.b q notanumber").is_err());
        assert!(parse_ls_plus_args("a.b q 1 extra").is_err());

        assert_eq!(parse_ls_minus_args("a.b").unwrap(), ("a.b", None));
        assert_eq!(parse_ls_minus_args("a.b q").unwrap(), ("a.b", Some("q")));
        assert!(parse_ls_minus_args("").is_err());
        assert!(parse_ls_minus_args("a.b q extra").is_err());

        assert_eq!(leaf_interest_frame("a.b", None, 1), "LS+ a.b\r\n");
        assert_eq!(leaf_interest_frame("a.b", None, 0), "LS- a.b\r\n");
        assert_eq!(leaf_interest_frame("a.b", Some("q"), 2), "LS+ a.b q 2\r\n");
        assert_eq!(leaf_interest_frame("a.b", Some("q"), 0), "LS- a.b q\r\n");
    }

    #[test]
    fn fast_pub_and_rmsg_parsers_match_full_parsers() {
        for (input, expected) in [
            ("foo 0", ("foo", 0)),
            ("foo.bar.baz 1024", ("foo.bar.baz", 1024)),
            ("  a.b   42  ", ("a.b", 42)),
            ("$G.test 1048576", ("$G.test", 1_048_576)),
        ] {
            assert_eq!(try_parse_pub_simple(input.as_bytes()), Some(expected));
            let (subj, reply, size) = parse_pub_args(input).unwrap();
            assert_eq!((subj, reply, size), (expected.0, None, expected.1));
        }
        for fallback in [
            "",
            "foo",
            "foo reply 10",
            "foo.* 10",
            "foo.> 10",
            "foo\t10",
            "foo 10 extra",
            "foo -1",
            "foo 99999999999999999999999999999",
            "f\u{00e9}o 5",
        ] {
            assert_eq!(
                try_parse_pub_simple(fallback.as_bytes()),
                None,
                "{fallback}"
            );
        }

        for (input, expected) in [
            ("$G foo 0", ("$G", "foo", 0)),
            ("$G a.b.c 1024", ("$G", "a.b.c", 1024)),
            ("  acct   bench.1k   1024  ", ("acct", "bench.1k", 1024)),
        ] {
            assert_eq!(try_parse_rmsg_simple(input.as_bytes()), Some(expected));
            let parsed = parse_rmsg_args(input, false).unwrap();
            assert_eq!(
                (parsed.account, parsed.subject, parsed.reply, parsed.size),
                (expected.0, expected.1, None, expected.2)
            );
            assert!(parsed.queues.is_empty());
        }
        for fallback in [
            "",
            "$G foo",
            "$G foo reply 10",
            "$G foo | q1 10",
            "$G foo + inbox q1 10",
            "$G foo.* 10",
            "$G foo.> 10",
            "$G foo..bar 10",
            "$G .foo 10",
            "$G foo. 10",
            "$G\tfoo 10",
            "$G foo 10 extra",
            "$G foo 99999999999999999999999999999",
            "$G f\u{00e9}o 5",
        ] {
            assert_eq!(
                try_parse_rmsg_simple(fallback.as_bytes()),
                None,
                "{fallback}"
            );
        }
    }
}

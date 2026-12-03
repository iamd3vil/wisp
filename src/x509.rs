//! Minimal X.509 DER identity extractor and RFC 4514 DN matcher for TLS `verify_and_map`.
//! Only used on already-verified leaf client certificates returned by rustls.

const TAG_BOOLEAN: u8 = 0x01;
const TAG_OCTET_STRING: u8 = 0x04;
const TAG_OID: u8 = 0x06;
const TAG_UTF8_STRING: u8 = 0x0C;
const TAG_PRINTABLE_STRING: u8 = 0x13;
const TAG_TELETEX_STRING: u8 = 0x14;
const TAG_IA5_STRING: u8 = 0x16;
const TAG_VISIBLE_STRING: u8 = 0x1A;
const TAG_BMP_STRING: u8 = 0x1E;
const TAG_SEQUENCE: u8 = 0x30;
const TAG_SET: u8 = 0x31;

/// OID `2.5.29.17` (Subject Alternative Name).
const OID_SAN: &[u8] = &[0x55, 0x1D, 0x11];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttributeTypeAndValue {
    pub attr_type: String,
    pub value: String,
}

impl AttributeTypeAndValue {
    fn equal(&self, other: &Self) -> bool {
        self.attr_type.eq_ignore_ascii_case(&other.attr_type) && self.value == other.value
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelativeDn {
    pub attributes: Vec<AttributeTypeAndValue>,
}

impl RelativeDn {
    /// RFC 4517 4.2.15: same number of attributes, order-independent 1-to-1 match.
    fn equal(&self, other: &Self) -> bool {
        if self.attributes.len() != other.attributes.len() {
            return false;
        }
        let mut matched = vec![false; other.attributes.len()];
        for attr in &self.attributes {
            let Some(pos) = other
                .attributes
                .iter()
                .enumerate()
                .position(|(i, o)| !matched[i] && attr.equal(o))
            else {
                return false;
            };
            matched[pos] = true;
        }
        true
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DistinguishedName {
    pub rdns: Vec<RelativeDn>,
}

impl DistinguishedName {
    /// Exact RDN order match (RFC 4517 `distinguishedNameMatch`).
    pub fn equal(&self, other: &Self) -> bool {
        self.rdns.len() == other.rdns.len()
            && self.rdns.iter().zip(&other.rdns).all(|(a, b)| a.equal(b))
    }

    /// 1-to-1 RDN match regardless of RDN order (matches nats-server `RDNsMatch`).
    pub fn rdns_match(&self, other: &Self) -> bool {
        if self.rdns.len() != other.rdns.len() {
            return false;
        }
        let mut matched = vec![false; other.rdns.len()];
        for rdn in &self.rdns {
            let Some(pos) = other
                .rdns
                .iter()
                .enumerate()
                .position(|(i, o)| !matched[i] && rdn.equal(o))
            else {
                return false;
            };
            matched[pos] = true;
        }
        true
    }

    /// Format as an RFC 4514 string (e.g. `CN=alice,O=Acme`).
    pub fn to_rfc4514(&self) -> String {
        let mut out = String::new();
        for (i, rdn) in self.rdns.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            for (j, atv) in rdn.attributes.iter().enumerate() {
                if j > 0 {
                    out.push('+');
                }
                out.push_str(&atv.attr_type);
                out.push('=');
                escape_rfc4514_value(&atv.value, &mut out);
            }
        }
        out
    }
}

fn escape_rfc4514_value(value: &str, out: &mut String) {
    let bytes = value.as_bytes();
    for (idx, ch) in value.char_indices() {
        let is_first = idx == 0;
        let is_last = idx + ch.len_utf8() == bytes.len();
        if (is_first && matches!(ch, ' ' | '#'))
            || (is_last && ch == ' ')
            || matches!(ch, '"' | '+' | ',' | ';' | '<' | '>' | '\\')
        {
            out.push('\\');
        }
        out.push(ch);
    }
}

/// Extracted identity fields from a verified X.509 client certificate.
#[derive(Clone, Debug)]
pub struct ClientCertIdentity {
    pub emails: Vec<String>,
    pub dns_names: Vec<String>,
    pub uris: Vec<String>,
    pub subject_dn: Option<DistinguishedName>,
    pub subject_rfc4514: String,
}

impl ClientCertIdentity {
    pub fn from_der(der: &[u8]) -> Option<Self> {
        let (cert_body, rest) = expect_tlv(der, TAG_SEQUENCE)?;
        if !rest.is_empty() {
            return None;
        }
        let (mut tbs, _) = expect_tlv(cert_body, TAG_SEQUENCE)?;

        // Optional [0] EXPLICIT version (present in v2/v3 certificates).
        if tbs.first() == Some(&0xA0) {
            let (_, _, after_version) = read_tlv(tbs)?;
            tbs = after_version;
        }
        // Skip serialNumber, signature, issuer, validity.
        for _ in 0..4 {
            let (_, _, next) = read_tlv(tbs)?;
            tbs = next;
        }
        // Subject Name.
        let (subject_body, after_subject) = expect_tlv(tbs, TAG_SEQUENCE)?;
        let subject_dn = parse_der_subject(subject_body);
        let subject_rfc4514 = subject_dn
            .as_ref()
            .map(DistinguishedName::to_rfc4514)
            .unwrap_or_default();

        // Skip subjectPublicKeyInfo.
        let (_, _, mut tail) = read_tlv(after_subject)?;

        let mut emails = Vec::new();
        let mut dns_names = Vec::new();
        let mut uris = Vec::new();

        // Optional issuerUniqueID [1], subjectUniqueID [2], extensions [3].
        while !tail.is_empty() {
            let (tag, val, next) = read_tlv(tail)?;
            tail = next;
            if tag == 0xA3 {
                parse_extensions_for_san(val, &mut emails, &mut dns_names, &mut uris)?;
            }
        }

        Some(Self {
            emails,
            dns_names,
            uris,
            subject_dn,
            subject_rfc4514,
        })
    }
}

fn parse_extensions_for_san(
    ext_wrapper: &[u8],
    emails: &mut Vec<String>,
    dns_names: &mut Vec<String>,
    uris: &mut Vec<String>,
) -> Option<()> {
    let (mut exts, rest) = expect_tlv(ext_wrapper, TAG_SEQUENCE)?;
    if !rest.is_empty() {
        return None;
    }
    while !exts.is_empty() {
        let (ext_body, next_ext) = expect_tlv(exts, TAG_SEQUENCE)?;
        exts = next_ext;
        let (oid, mut ext_tail) = expect_tlv(ext_body, TAG_OID)?;
        if oid != OID_SAN {
            continue;
        }
        // Optional critical BOOLEAN.
        if ext_tail.first() == Some(&TAG_BOOLEAN) {
            let (_, _, after_bool) = read_tlv(ext_tail)?;
            ext_tail = after_bool;
        }
        let (san_octets, trailing) = expect_tlv(ext_tail, TAG_OCTET_STRING)?;
        if !trailing.is_empty() {
            return None;
        }
        let (mut names, san_trailing) = expect_tlv(san_octets, TAG_SEQUENCE)?;
        if !san_trailing.is_empty() {
            return None;
        }
        while !names.is_empty() {
            let (tag, val, next_name) = read_tlv(names)?;
            names = next_name;
            match tag {
                // [1] rfc822Name (IA5String)
                0x81 => {
                    if let Ok(s) = std::str::from_utf8(val) {
                        emails.push(s.to_owned());
                    }
                }
                // [2] dNSName (IA5String)
                0x82 => {
                    if let Ok(s) = std::str::from_utf8(val) {
                        dns_names.push(s.to_owned());
                    }
                }
                // [6] uniformResourceIdentifier (IA5String)
                0x86 => {
                    if let Ok(s) = std::str::from_utf8(val) {
                        uris.push(s.to_owned());
                    }
                }
                _ => {}
            }
        }
    }
    Some(())
}

fn parse_der_subject(mut body: &[u8]) -> Option<DistinguishedName> {
    let mut rdns = Vec::new();
    while !body.is_empty() {
        let (mut set_body, next_rdn) = expect_tlv(body, TAG_SET)?;
        body = next_rdn;
        let mut attrs = Vec::new();
        while !set_body.is_empty() {
            let (atv_body, next_atv) = expect_tlv(set_body, TAG_SEQUENCE)?;
            set_body = next_atv;
            let (oid_bytes, val_tlv) = expect_tlv(atv_body, TAG_OID)?;
            let (val_tag, val_bytes, trailing) = read_tlv(val_tlv)?;
            if !trailing.is_empty() {
                return None;
            }
            let attr_type = oid_to_name(oid_bytes)?;
            let value = decode_asn1_string(val_tag, val_bytes)?;
            attrs.push(AttributeTypeAndValue { attr_type, value });
        }
        if !attrs.is_empty() {
            attrs.reverse();
            rdns.push(RelativeDn { attributes: attrs });
        }
    }
    if rdns.is_empty() {
        return None;
    }
    // ASN.1 RDNSequence is root-to-leaf; RFC 4514 is leaf-to-root.
    rdns.reverse();
    Some(DistinguishedName { rdns })
}

fn oid_to_name(oid: &[u8]) -> Option<String> {
    let dotted = decode_oid(oid)?;
    let short = match dotted.as_str() {
        "2.5.4.3" => "CN",
        "2.5.4.5" => "SERIALNUMBER",
        "2.5.4.6" => "C",
        "2.5.4.7" => "L",
        "2.5.4.8" => "ST",
        "2.5.4.9" => "STREET",
        "2.5.4.10" => "O",
        "2.5.4.11" => "OU",
        "2.5.4.17" => "POSTALCODE",
        "0.9.2342.19200300.100.1.25" => "DC",
        "0.9.2342.19200300.100.1.1" => "UID",
        _ => return Some(dotted),
    };
    Some(short.to_owned())
}

fn decode_oid(bytes: &[u8]) -> Option<String> {
    let (&first, mut rest) = bytes.split_first()?;
    let (a, b) = if first < 40 {
        (0u32, u32::from(first))
    } else if first < 80 {
        (1u32, u32::from(first - 40))
    } else {
        (2u32, u32::from(first - 80))
    };
    let mut out = format!("{a}.{b}");
    while !rest.is_empty() {
        if rest[0] == 0x80 {
            return None; // Non-minimal VLQ encoding.
        }
        let mut val = 0u64;
        loop {
            let (&byte, next) = rest.split_first()?;
            rest = next;
            val = val.checked_shl(7)?.checked_add(u64::from(byte & 0x7F))?;
            if byte & 0x80 == 0 {
                break;
            }
        }
        out.push('.');
        out.push_str(&val.to_string());
    }
    Some(out)
}

fn decode_asn1_string(tag: u8, bytes: &[u8]) -> Option<String> {
    match tag {
        TAG_UTF8_STRING | TAG_PRINTABLE_STRING | TAG_IA5_STRING | TAG_VISIBLE_STRING => {
            std::str::from_utf8(bytes).ok().map(str::to_owned)
        }
        TAG_TELETEX_STRING => Some(bytes.iter().map(|&b| char::from(b)).collect()),
        TAG_BMP_STRING => {
            if !bytes.len().is_multiple_of(2) {
                return None;
            }
            let units: Vec<u16> = bytes
                .as_chunks::<2>()
                .0
                .iter()
                .map(|c| u16::from_be_bytes(*c))
                .collect();
            String::from_utf16(&units).ok()
        }
        _ => None,
    }
}

fn expect_tlv(input: &[u8], expected_tag: u8) -> Option<(&[u8], &[u8])> {
    let (tag, val, rest) = read_tlv(input)?;
    (tag == expected_tag).then_some((val, rest))
}

fn read_tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, mut rest) = input.split_first()?;
    // Handle multi-byte tag numbers if encountered when skipping unknown fields.
    if tag & 0x1F == 0x1F {
        loop {
            let (&b, next) = rest.split_first()?;
            rest = next;
            if b & 0x80 == 0 {
                break;
            }
        }
    }
    let (&len_byte, after_len_byte) = rest.split_first()?;
    let (len, content_start) = if len_byte < 0x80 {
        (usize::from(len_byte), after_len_byte)
    } else {
        let count = usize::from(len_byte & 0x7F);
        if count == 0 || count > 4 || after_len_byte.len() < count {
            return None;
        }
        let (len_bytes, next) = after_len_byte.split_at(count);
        if len_bytes[0] == 0 {
            return None; // Non-minimal DER length.
        }
        let mut len = 0usize;
        for &b in len_bytes {
            len = (len << 8) | usize::from(b);
        }
        if len < 0x80 {
            return None; // Should have used short form.
        }
        (len, next)
    };
    if content_start.len() < len {
        return None;
    }
    let (val, trailing) = content_start.split_at(len);
    Some((tag, val, trailing))
}

/// Parse an RFC 4514 Distinguished Name string (matching nats-server's LDAP DN parser).
pub fn parse_dn(input: &str) -> Option<DistinguishedName> {
    if input.is_empty() {
        return None;
    }
    let bytes = input.as_bytes();
    let mut rdns = Vec::new();
    let mut attrs = Vec::new();
    let mut attr_type: Option<String> = None;
    let mut buf: Vec<u8> = Vec::new();
    let mut trailing_spaces = 0usize;
    let mut i = 0;

    let take_string = |buf: &mut Vec<u8>, trailing: &mut usize| -> Option<String> {
        let end = buf.len().saturating_sub(*trailing);
        let s = std::str::from_utf8(&buf[..end]).ok()?.to_owned();
        buf.clear();
        *trailing = 0;
        Some(s)
    };

    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\\' => {
                trailing_spaces = 0;
                i += 1;
                if i >= bytes.len() {
                    return None;
                }
                let esc = bytes[i];
                if matches!(
                    esc,
                    b' ' | b'"' | b'#' | b'+' | b',' | b';' | b'<' | b'=' | b'>' | b'\\'
                ) {
                    buf.push(esc);
                    i += 1;
                } else {
                    if i + 1 >= bytes.len() {
                        return None;
                    }
                    let hi = hex_nibble(bytes[i])?;
                    let lo = hex_nibble(bytes[i + 1])?;
                    buf.push((hi << 4) | lo);
                    i += 2;
                }
            }
            b'=' if attr_type.is_none() => {
                let t = take_string(&mut buf, &mut trailing_spaces)?;
                if t.is_empty() {
                    return None;
                }
                attr_type = Some(t);
                // Reject BER-encoded `#...` values (unsupported, matching nats-server).
                if bytes.get(i + 1) == Some(&b'#') {
                    return None;
                }
                i += 1;
            }
            b',' | b'+' => {
                let t = attr_type.take()?;
                let v = take_string(&mut buf, &mut trailing_spaces)?;
                attrs.push(AttributeTypeAndValue {
                    attr_type: t,
                    value: v,
                });
                if b == b',' {
                    rdns.push(RelativeDn {
                        attributes: std::mem::take(&mut attrs),
                    });
                }
                i += 1;
            }
            b' ' if buf.is_empty() => {
                i += 1;
            }
            _ => {
                if b == b' ' {
                    trailing_spaces += 1;
                } else {
                    trailing_spaces = 0;
                }
                buf.push(b);
                i += 1;
            }
        }
    }

    if let Some(t) = attr_type {
        let v = take_string(&mut buf, &mut trailing_spaces)?;
        attrs.push(AttributeTypeAndValue {
            attr_type: t,
            value: v,
        });
        rdns.push(RelativeDn { attributes: attrs });
    } else if !buf.is_empty() || !attrs.is_empty() || rdns.is_empty() {
        return None;
    }

    Some(DistinguishedName { rdns })
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn der_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        if content.len() < 0x80 {
            out.push(content.len() as u8);
        } else if content.len() <= 0xFF {
            out.push(0x81);
            out.push(content.len() as u8);
        } else {
            out.push(0x82);
            out.extend_from_slice(&(content.len() as u16).to_be_bytes());
        }
        out.extend_from_slice(content);
        out
    }

    fn der_atv(oid: &[u8], val_tag: u8, val: &[u8]) -> Vec<u8> {
        let mut inner = der_tlv(TAG_OID, oid);
        inner.extend_from_slice(&der_tlv(val_tag, val));
        der_tlv(TAG_SEQUENCE, &inner)
    }

    fn der_rdn(atvs: &[Vec<u8>]) -> Vec<u8> {
        let mut inner = Vec::new();
        for a in atvs {
            inner.extend_from_slice(a);
        }
        der_tlv(TAG_SET, &inner)
    }

    fn build_test_cert(subject_rdns: &[Vec<u8>], san_entries: &[(u8, &[u8])]) -> Vec<u8> {
        let mut tbs = Vec::new();
        // [0] EXPLICIT version v3 (2)
        tbs.extend_from_slice(&der_tlv(0xA0, &der_tlv(0x02, &[0x02])));
        // serialNumber, signature, issuer, validity (minimal placeholders)
        tbs.extend_from_slice(&der_tlv(0x02, &[0x01]));
        tbs.extend_from_slice(&der_tlv(TAG_SEQUENCE, &[]));
        tbs.extend_from_slice(&der_tlv(TAG_SEQUENCE, &[]));
        tbs.extend_from_slice(&der_tlv(TAG_SEQUENCE, &[]));
        // subject
        let mut subj = Vec::new();
        for rdn in subject_rdns {
            subj.extend_from_slice(rdn);
        }
        tbs.extend_from_slice(&der_tlv(TAG_SEQUENCE, &subj));
        // subjectPublicKeyInfo
        tbs.extend_from_slice(&der_tlv(TAG_SEQUENCE, &[]));
        // [3] EXPLICIT extensions
        if !san_entries.is_empty() {
            let mut gns = Vec::new();
            for &(tag, val) in san_entries {
                gns.extend_from_slice(&der_tlv(tag, val));
            }
            let san_seq = der_tlv(TAG_SEQUENCE, &gns);
            let mut ext = der_tlv(TAG_OID, OID_SAN);
            ext.extend_from_slice(&der_tlv(TAG_OCTET_STRING, &san_seq));
            let exts = der_tlv(TAG_SEQUENCE, &der_tlv(TAG_SEQUENCE, &ext));
            tbs.extend_from_slice(&der_tlv(0xA3, &exts));
        }
        let mut cert = der_tlv(TAG_SEQUENCE, &tbs);
        cert.extend_from_slice(&der_tlv(TAG_SEQUENCE, &[]));
        cert.extend_from_slice(&der_tlv(0x03, &[0x00]));
        der_tlv(TAG_SEQUENCE, &cert)
    }

    #[test]
    fn extracts_subject_dn_and_sans_from_der_certificate() {
        let der = build_test_cert(
            &[
                // Root-to-leaf order in ASN.1: C=US, O=Acme, OU=Ops, CN=service-a
                der_rdn(&[der_atv(&[0x55, 0x04, 0x06], TAG_PRINTABLE_STRING, b"US")]),
                der_rdn(&[der_atv(&[0x55, 0x04, 0x0A], TAG_UTF8_STRING, b"Acme")]),
                der_rdn(&[der_atv(&[0x55, 0x04, 0x0B], TAG_UTF8_STRING, b"Ops")]),
                der_rdn(&[der_atv(&[0x55, 0x04, 0x03], TAG_UTF8_STRING, b"service-a")]),
            ],
            &[
                (0x81, b"svc@example.com"),
                (0x82, b"svc.example.com"),
                (0x86, b"spiffe://example.com/svc"),
            ],
        );
        let id = ClientCertIdentity::from_der(&der).unwrap();
        assert_eq!(id.emails, ["svc@example.com"]);
        assert_eq!(id.dns_names, ["svc.example.com"]);
        assert_eq!(id.uris, ["spiffe://example.com/svc"]);
        assert_eq!(id.subject_rfc4514, "CN=service-a,OU=Ops,O=Acme,C=US");
        let dn = id.subject_dn.unwrap();
        // Exact order with spaces and different attribute-type case matches.
        assert!(dn.equal(&parse_dn("cn=service-a, ou=Ops, o=Acme, c=US").unwrap()));
        // Reordered RDNs fail exact equal() but match rdns_match().
        let reordered = parse_dn("C=US,O=Acme,OU=Ops,CN=service-a").unwrap();
        assert!(!dn.equal(&reordered));
        assert!(dn.rdns_match(&reordered));
        // Wrong value fails both.
        let wrong = parse_dn("CN=other,OU=Ops,O=Acme,C=US").unwrap();
        assert!(!dn.equal(&wrong));
        assert!(!dn.rdns_match(&wrong));
    }

    #[test]
    fn dn_parser_handles_escapes_and_rejects_malformed_inputs() {
        let escaped = parse_dn(r"CN=Doe\, Jane, O=Acme \+ Co").unwrap();
        assert_eq!(escaped.rdns.len(), 2);
        assert_eq!(escaped.rdns[0].attributes[0].value, "Doe, Jane");
        assert_eq!(escaped.rdns[1].attributes[0].value, "Acme + Co");
        assert_eq!(escaped.to_rfc4514(), r"CN=Doe\, Jane,O=Acme \+ Co");

        let hex = parse_dn(r"CN=a\2cb").unwrap();
        assert_eq!(hex.rdns[0].attributes[0].value, "a,b");

        for bad in ["", "not-a-dn", "CN=a,bad", "CN=#0102", "CN=a\\", "=val"] {
            assert!(parse_dn(bad).is_none(), "{bad}");
        }
    }
}

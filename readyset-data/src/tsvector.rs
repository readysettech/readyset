//! Wire binary and canonical text codecs for PostgreSQL's `tsvector` type.
//!
//! A [`DfValue`](crate::DfValue) holds a `tsvector` value in PostgreSQL's canonical `tsvectorout`
//! text form (for example, `'brown':3 'dog':9A,12B`, or `""` when empty). Logical replication
//! (`pgoutput`) emits that exact text form, while `COPY ... BINARY` snapshots and binary-mode
//! client connections use PostgreSQL's `tsvectorsend` wire layout.

use std::fmt::Write as _;

use bytes::{Buf, BufMut, BytesMut};
use readyset_errors::{ReadySetError, ReadySetResult};

// The binary input limits, which admit values the text input rejects: a 2047-byte or empty
// lexeme, and position 0.
const MAX_LEXEME_BYTES: usize = 2047;
const MAX_POSITIONS_PER_LEXEME: usize = 256;
const MAX_ENTRY_POS: u16 = 16_383;
const WEIGHT_SUFFIX: [Option<char>; 4] = [None, Some('C'), Some('B'), Some('A')];

/// Decodes a PostgreSQL binary `tsvectorsend` payload into canonical `tsvectorout` text.
pub fn tsvector_from_wire_bytes(mut raw: &[u8]) -> ReadySetResult<String> {
    let nentries = raw
        .try_get_i32()
        .map_err(|_| bytes_err("truncated tsvector entry count"))?;
    let nentries = usize::try_from(nentries)
        .map_err(|_| bytes_err(format!("negative tsvector entry count: {nentries}")))?;

    let mut out = String::with_capacity(raw.len());
    for entry_idx in 0..nentries {
        if entry_idx > 0 {
            out.push(' ');
        }

        let Some(nul_pos) = raw.iter().position(|&b| b == 0) else {
            return Err(bytes_err("unterminated tsvector lexeme"));
        };
        if nul_pos > MAX_LEXEME_BYTES {
            return Err(bytes_err(format!(
                "invalid tsvector lexeme byte length: {nul_pos}"
            )));
        }
        let lexeme = std::str::from_utf8(&raw[..nul_pos])
            .map_err(|e| bytes_err(format!("invalid UTF-8 in tsvector lexeme: {e}")))?;
        raw = &raw[nul_pos + 1..];

        out.push('\'');
        for part in lexeme.split_inclusive(['\'', '\\']) {
            out.push_str(part);
            if let Some(c @ ('\'' | '\\')) = part.chars().next_back() {
                out.push(c);
            }
        }
        out.push('\'');

        let npos = raw
            .try_get_u16()
            .map_err(|_| bytes_err("truncated tsvector position count"))?;
        let npos = usize::from(npos);
        if npos > MAX_POSITIONS_PER_LEXEME {
            return Err(bytes_err(format!("too many tsvector positions: {npos}")));
        }
        let Some((pos_bytes, after_positions)) = raw.split_at_checked(npos * 2) else {
            return Err(bytes_err("truncated tsvector position array"));
        };
        raw = after_positions;

        for (pos_idx, &pair) in pos_bytes.as_chunks::<2>().0.iter().enumerate() {
            out.push(if pos_idx == 0 { ':' } else { ',' });
            let wep = u16::from_be_bytes(pair);
            let _ = write!(out, "{}", wep & MAX_ENTRY_POS);
            if let Some(weight) = WEIGHT_SUFFIX[usize::from(wep >> 14)] {
                out.push(weight);
            }
        }
    }

    if !raw.is_empty() {
        return Err(bytes_err("trailing bytes after tsvector payload"));
    }

    Ok(out)
}

/// Encodes canonical `tsvectorout` text into PostgreSQL's binary `tsvectorsend` wire format.
pub fn tsvector_to_wire_bytes(s: &str, out: &mut BytesMut) -> ReadySetResult<()> {
    let mut rest = s.trim_ascii();
    let count_offset = out.len();
    out.put_i32(0);
    let mut nentries: i32 = 0;

    while !rest.is_empty() {
        rest = rest.trim_start_matches(' ');
        let Some(after_open) = rest.strip_prefix('\'') else {
            return Err(text_err(format!(
                "expected quoted lexeme in canonical tsvector: {s:?}"
            )));
        };

        let lexeme_start = out.len();
        let bytes = after_open.as_bytes();
        let mut idx = 0;
        loop {
            let run_end = bytes[idx..]
                .iter()
                .position(|b| matches!(b, b'\'' | b'\\' | 0))
                .map_or(bytes.len(), |n| idx + n);
            out.extend_from_slice(&bytes[idx..run_end]);
            idx = run_end;
            match bytes.get(idx).copied() {
                Some(b @ (b'\'' | b'\\')) if bytes.get(idx + 1) == Some(&b) => {
                    out.put_u8(b);
                    idx += 2;
                }
                Some(b'\'') => {
                    idx += 1;
                    break;
                }
                Some(0) => return Err(text_err("NUL byte in tsvector lexeme")),
                Some(b) => {
                    out.put_u8(b);
                    idx += 1;
                }
                None => return Err(text_err(format!("unclosed quote in tsvector: {s:?}"))),
            }
        }

        let lexeme_len = out.len() - lexeme_start;
        if lexeme_len > MAX_LEXEME_BYTES {
            return Err(text_err(format!(
                "invalid tsvector lexeme byte length: {lexeme_len}"
            )));
        }
        out.put_u8(0);
        rest = &after_open[idx..];

        if let Some(after_colon) = rest.strip_prefix(':') {
            let (pos_list, tail) =
                after_colon.split_at(after_colon.find(' ').unwrap_or(after_colon.len()));
            if pos_list.is_empty() {
                return Err(text_err("empty position list in tsvector"));
            }
            rest = tail;

            let npos = pos_list.split(',').count();
            if npos > MAX_POSITIONS_PER_LEXEME {
                return Err(text_err(format!("too many tsvector positions: {npos}")));
            }
            out.put_u16(npos as u16);
            for item in pos_list.split(',') {
                let (digits, weight) = match item.as_bytes().last().map(u8::to_ascii_uppercase) {
                    Some(w @ b'A'..=b'D') => (&item[..item.len() - 1], u16::from(b'D' - w)),
                    _ => (item, 0),
                };
                let pos: u16 = digits
                    .parse()
                    .map_err(|_| text_err(format!("invalid tsvector position: {item:?}")))?;
                if pos > MAX_ENTRY_POS {
                    return Err(text_err(format!("tsvector position out of range: {pos}")));
                }
                out.put_u16((weight << 14) | pos);
            }
        } else if !rest.is_empty() && !rest.starts_with(' ') {
            return Err(text_err(format!(
                "unexpected trailing characters after lexeme in tsvector: {rest:?}"
            )));
        } else {
            out.put_u16(0);
        }

        nentries = nentries
            .checked_add(1)
            .ok_or_else(|| text_err("tsvector entry count overflow"))?;
    }

    out[count_offset..count_offset + 4].copy_from_slice(&nentries.to_be_bytes());
    Ok(())
}

fn bytes_err(details: impl Into<String>) -> ReadySetError {
    conv_err("bytes", details)
}

fn text_err(details: impl Into<String>) -> ReadySetError {
    conv_err("text", details)
}

fn conv_err(src_type: &str, details: impl Into<String>) -> ReadySetError {
    ReadySetError::DfValueConversionError {
        src_type: src_type.into(),
        target_type: "tsvector".into(),
        details: details.into(),
    }
}

#[cfg(test)]
mod tests {
    use tokio_postgres::types::{FromSql, ToSql, Type};

    use super::*;
    use crate::{Array, DfValue};

    #[test]
    fn empty_tsvector_round_trips() {
        let mut buf = BytesMut::new();
        tsvector_to_wire_bytes("", &mut buf).unwrap();
        assert_eq!(&buf[..], &[0, 0, 0, 0]);
        assert_eq!(tsvector_from_wire_bytes(&buf).unwrap(), "");
    }

    #[test]
    fn canonical_text_and_wire_bytes_round_trip() {
        for canonical in [
            "'alpha' 'beta'",
            "'brown':3 'dog':9 'fox':4 'jump':5 'lazi':8 'quick':2",
            "'a':1A,2B,3C,4,16383A",
            "'a\\\\b':2 'don''t':1 'quote\\\\''mix':3B",
            "'caf\u{00e9}':1A '\u{65e5}\u{672c}\u{8a9e}':2C",
            "''",
            "'':1",
            "'a':0",
            &format!("'{}'", "x".repeat(MAX_LEXEME_BYTES)),
        ] {
            let mut buf = BytesMut::new();
            tsvector_to_wire_bytes(canonical, &mut buf).unwrap();
            let decoded = tsvector_from_wire_bytes(&buf).unwrap();
            assert_eq!(decoded, canonical);

            let df = DfValue::from_sql(&Type::TS_VECTOR, &buf).unwrap();
            assert_eq!(df, DfValue::from(canonical));

            let mut df_buf = BytesMut::new();
            df.to_sql(&Type::TS_VECTOR, &mut df_buf).unwrap();
            assert_eq!(df_buf, buf);
        }
    }

    #[test]
    fn wire_layout_matches_postgres_tsvectorsend() {
        let expected: &[u8] = &[
            0, 0, 0, 1, b'f', b'o', b'x', 0, 0, 2, 0xC0, 0x01, 0x00, 0x04,
        ];
        assert_eq!(tsvector_from_wire_bytes(expected).unwrap(), "'fox':1A,4");

        let mut encoded = BytesMut::new();
        tsvector_to_wire_bytes("'fox':1A,4", &mut encoded).unwrap();
        assert_eq!(&encoded[..], expected);

        // `tsvectorsend` output for values only the binary input admits.
        for (canonical, wire) in [
            (
                "'a':0A,3",
                &[0, 0, 0, 1, b'a', 0, 0, 2, 0xC0, 0x00, 0x00, 0x03][..],
            ),
            ("'' 'b'", &[0, 0, 0, 2, 0, 0, 0, b'b', 0, 0, 0][..]),
        ] {
            assert_eq!(tsvector_from_wire_bytes(wire).unwrap(), canonical);
            let mut encoded = BytesMut::new();
            tsvector_to_wire_bytes(canonical, &mut encoded).unwrap();
            assert_eq!(&encoded[..], wire);
        }
    }

    #[test]
    fn binary_tsvector_array_round_trips() {
        let arr = Array::from(vec![
            DfValue::from("'cat':1A 'fat':2"),
            DfValue::None,
            DfValue::from(""),
        ]);
        let mut buf = BytesMut::new();
        arr.to_sql(&Type::TS_VECTOR_ARRAY, &mut buf).unwrap();
        let decoded = Array::from_sql(&Type::TS_VECTOR_ARRAY, &buf).unwrap();
        assert_eq!(decoded, arr);
    }

    #[test]
    fn rejects_malformed_wire_bytes() {
        for bad in [
            &[][..],
            &[0, 0, 0][..],
            &[0xFF, 0xFF, 0xFF, 0xFF][..],
            &[0, 0, 0, 0, 1][..],
            &[0, 0, 0, 1, b'a'][..],
            &[0, 0, 0, 1, b'a', 0, 0][..],
            &[0, 0, 0, 1, b'a', 0, 0, 1, 0][..],
        ] {
            assert!(tsvector_from_wire_bytes(bad).is_err(), "{bad:?}");
        }
        let mut too_long = vec![0, 0, 0, 1];
        too_long.extend(std::iter::repeat_n(b'x', MAX_LEXEME_BYTES + 1));
        too_long.extend([0, 0, 0]);
        assert!(tsvector_from_wire_bytes(&too_long).is_err());
    }

    #[test]
    fn rejects_malformed_canonical_text() {
        for bad in [
            "unquoted",
            "'unclosed",
            "'lex':",
            "'lex':16384",
            "'lex':1X",
            "'lex':1*",
            &format!("'{}'", "x".repeat(MAX_LEXEME_BYTES + 1)),
        ] {
            let mut buf = BytesMut::new();
            assert!(tsvector_to_wire_bytes(bad, &mut buf).is_err(), "{bad:?}");
        }
    }
}

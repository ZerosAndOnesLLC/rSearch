//! Order-preserving key encoding for redb tables.
//!
//! Every table key is a byte string built from typed parts so that
//! byte-wise ordering equals the logical tuple ordering SQL used to give:
//! - `u64` is big-endian;
//! - `i64` is big-endian with the sign bit flipped, so negatives sort first;
//! - strings escape `0x00` as `0x00 0xFF` and end with `0x00 0x01`.
//!
//! The string encoding keeps prefix order: `"ab"` sorts before `"abc"`. Its
//! escaped bytes without the terminator are also a usable range prefix for
//! "keys starting with".

/// Builder for an encoded key.
#[derive(Debug, Default, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct KeyBuf(Vec<u8>);

const STR_END: [u8; 2] = [0x00, 0x01];
const STR_ESC: [u8; 2] = [0x00, 0xFF];

impl KeyBuf {
    pub(crate) fn new() -> Self {
        Self(Vec::with_capacity(32))
    }

    pub(crate) fn u64(mut self, v: u64) -> Self {
        self.0.extend_from_slice(&v.to_be_bytes());
        self
    }

    pub(crate) fn i64(mut self, v: i64) -> Self {
        self.0.extend_from_slice(&((v as u64) ^ (1 << 63)).to_be_bytes());
        self
    }

    /// Descending order: larger values sort first.
    pub(crate) fn i64_desc(mut self, v: i64) -> Self {
        self.0
            .extend_from_slice(&(!((v as u64) ^ (1 << 63))).to_be_bytes());
        self
    }

    pub(crate) fn u8(mut self, v: u8) -> Self {
        self.0.push(v);
        self
    }

    pub(crate) fn str(mut self, s: &str) -> Self {
        push_escaped(&mut self.0, s);
        self.0.extend_from_slice(&STR_END);
        self
    }

    /// The escaped bytes of `s` without a terminator: a range prefix that
    /// matches every key whose next string part starts with `s`.
    pub(crate) fn str_prefix(mut self, s: &str) -> Self {
        push_escaped(&mut self.0, s);
        self
    }

    pub(crate) fn into_vec(self) -> Vec<u8> {
        self.0
    }
}

fn push_escaped(out: &mut Vec<u8>, s: &str) {
    for &b in s.as_bytes() {
        if b == 0 {
            out.extend_from_slice(&STR_ESC);
        } else {
            out.push(b);
        }
    }
}

/// Smallest byte string greater than every string with prefix `p`, i.e.
/// the exclusive upper bound of a prefix scan. `None` = unbounded.
pub(crate) fn prefix_end(p: &[u8]) -> Option<Vec<u8>> {
    let mut end = p.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xFF {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

/// Decoder over an encoded key.
pub(crate) struct KeyReader<'a> {
    buf: &'a [u8],
}

/// A key that does not match the expected layout: storage corruption or a
/// table/codec mismatch. Surfaced as an I/O-class error.
#[derive(Debug, thiserror::Error)]
#[error("malformed metastore key")]
pub(crate) struct BadKey;

impl<'a> KeyReader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    pub(crate) fn u64(&mut self) -> Result<u64, BadKey> {
        let (head, rest) = self.buf.split_first_chunk::<8>().ok_or(BadKey)?;
        self.buf = rest;
        Ok(u64::from_be_bytes(*head))
    }

    pub(crate) fn i64(&mut self) -> Result<i64, BadKey> {
        Ok((self.u64()? ^ (1 << 63)) as i64)
    }

    pub(crate) fn str(&mut self) -> Result<String, BadKey> {
        let mut out = Vec::new();
        let mut i = 0;
        loop {
            let b = *self.buf.get(i).ok_or(BadKey)?;
            if b == 0 {
                match self.buf.get(i + 1) {
                    Some(0x01) => {
                        self.buf = &self.buf[i + 2..];
                        return String::from_utf8(out).map_err(|_| BadKey);
                    }
                    Some(0xFF) => {
                        out.push(0);
                        i += 2;
                    }
                    _ => return Err(BadKey),
                }
            } else {
                out.push(b);
                i += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn i64_orders_negatives_first() {
        let vals = [i64::MIN, -5, -1, 0, 1, 7, i64::MAX];
        let enc: Vec<Vec<u8>> = vals.iter().map(|v| KeyBuf::new().i64(*v).into_vec()).collect();
        let mut sorted = enc.clone();
        sorted.sort();
        assert_eq!(enc, sorted);
        for (v, e) in vals.iter().zip(&enc) {
            assert_eq!(KeyReader::new(e).i64().unwrap(), *v);
        }
    }

    #[test]
    fn strings_keep_tuple_order_and_round_trip() {
        let pairs = [("a", 2u64), ("a", 10), ("a\0b", 1), ("ab", 0), ("b", 0)];
        let enc: Vec<Vec<u8>> = pairs
            .iter()
            .map(|(s, n)| KeyBuf::new().str(s).u64(*n).into_vec())
            .collect();
        let mut sorted = enc.clone();
        sorted.sort();
        assert_eq!(enc, sorted);
        for ((s, n), e) in pairs.iter().zip(&enc) {
            let mut r = KeyReader::new(e);
            assert_eq!(r.str().unwrap(), *s);
            assert_eq!(r.u64().unwrap(), *n);
        }
    }

    #[test]
    fn str_prefix_bounds_a_scan() {
        let p = KeyBuf::new().str_prefix("streams/a").into_vec();
        let end = prefix_end(&p).unwrap();
        let inside = KeyBuf::new().str("streams/abc").into_vec();
        let outside = KeyBuf::new().str("streams/b").into_vec();
        assert!(inside.as_slice() >= p.as_slice() && inside < end);
        assert!(outside >= end);
    }
}

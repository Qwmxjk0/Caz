//! RESP request parsing and reply encoding.
//!
//! The parser never copies: arguments are returned as spans into the
//! connection's read buffer, which shards then read directly.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    pub start: u32,
    pub end: u32,
}

impl Span {
    #[inline]
    pub fn of<'a>(&self, buf: &'a [u8]) -> &'a [u8] {
        &buf[self.start as usize..self.end as usize]
    }
}

pub const MAX_BULK: usize = 512 * 1024 * 1024;
pub const MAX_ARGS: usize = 1024 * 1024;
const MAX_INLINE: usize = 64 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum Parsed {
    /// One command was read; it ends at this offset. `args` may be empty.
    Command(usize),
    /// More bytes are needed: at least this many in the buffer in total.
    Incomplete(usize),
    Error(&'static str),
}

/// Finds the CRLF at or after `pos`, returning the offset of the `\r`.
#[inline]
fn line_end(buf: &[u8], pos: usize) -> Option<usize> {
    // Header lines are a few bytes long, so a plain loop beats a SIMD search.
    let mut i = pos;
    while i + 1 < buf.len() {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' {
            return Some(i);
        }
        i += 1;
    }
    None
}

#[inline]
fn number(digits: &[u8]) -> Option<i64> {
    if digits.len() == 1 {
        let d = digits[0].wrapping_sub(b'0');
        return (d <= 9).then_some(d as i64);
    }
    parse_i64(digits)
}

/// Strict integer parsing with Redis' rules: no `+`, spaces or leading zeros.
pub fn parse_i64(s: &[u8]) -> Option<i64> {
    let (neg, digits) = match s.first()? {
        b'-' => (true, &s[1..]),
        _ => (false, s),
    };
    if digits.is_empty() || digits.len() > 19 {
        return None;
    }
    if digits[0] == b'0' && (digits.len() > 1 || neg) {
        return None;
    }
    let mut n: u64 = 0;
    for &c in digits {
        let d = c.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        n = n * 10 + d as u64; // at most 19 digits: cannot overflow u64
    }
    if neg { (n <= 1 << 63).then(|| (n as i64).wrapping_neg()) } else { (n <= i64::MAX as u64).then_some(n as i64) }
}

/// Parses one command starting at `pos`, replacing the contents of `args`.
pub fn parse(buf: &[u8], pos: usize, args: &mut Vec<Span>) -> Parsed {
    args.clear();
    if pos >= buf.len() {
        return Parsed::Incomplete(pos + 1);
    }
    if buf[pos] != b'*' {
        return parse_inline(buf, pos, args);
    }
    let Some(end) = line_end(buf, pos + 1) else {
        return if buf.len() - pos > 32 {
            Parsed::Error("invalid multibulk length")
        } else {
            Parsed::Incomplete(buf.len() + 1)
        };
    };
    let count = match number(&buf[pos + 1..end]) {
        Some(n) if n <= MAX_ARGS as i64 => n.max(0) as usize,
        _ => return Parsed::Error("invalid multibulk length"),
    };
    let mut p = end + 2;
    for i in 0..count {
        if p >= buf.len() {
            // Every remaining argument takes at least "$0\r\n\r\n".
            return Parsed::Incomplete(p + (count - i) * 6);
        }
        if buf[p] != b'$' {
            return Parsed::Error("expected '$'");
        }
        let Some(end) = line_end(buf, p + 1) else {
            return if buf.len() - p > 32 {
                Parsed::Error("invalid bulk length")
            } else {
                Parsed::Incomplete(buf.len() + 1)
            };
        };
        let len = match number(&buf[p + 1..end]) {
            Some(n) if (0..=MAX_BULK as i64).contains(&n) => n as usize,
            _ => return Parsed::Error("invalid bulk length"),
        };
        let start = end + 2;
        let stop = start + len;
        if stop + 2 > buf.len() {
            return Parsed::Incomplete(stop + 2);
        }
        if &buf[stop..stop + 2] != b"\r\n" {
            return Parsed::Error("expected CRLF after bulk string");
        }
        if stop > u32::MAX as usize {
            return Parsed::Error("request too large");
        }
        args.push(Span { start: start as u32, end: stop as u32 });
        p = stop + 2;
    }
    Parsed::Command(p)
}

/// Space-separated commands, as typed into telnet or nc. No quoting.
fn parse_inline(buf: &[u8], pos: usize, args: &mut Vec<Span>) -> Parsed {
    let Some(nl) = buf[pos..].iter().position(|&c| c == b'\n') else {
        return if buf.len() - pos > MAX_INLINE {
            Parsed::Error("too big inline request")
        } else {
            Parsed::Incomplete(buf.len() + 1)
        };
    };
    let end = pos + nl;
    let mut i = pos;
    while i < end {
        while i < end && buf[i].is_ascii_whitespace() {
            i += 1;
        }
        let start = i;
        while i < end && !buf[i].is_ascii_whitespace() {
            i += 1;
        }
        if i > start {
            args.push(Span { start: start as u32, end: i as u32 });
        }
    }
    Parsed::Command(end + 1)
}

#[inline]
fn digits(mut n: u64, tmp: &mut [u8; 20]) -> &[u8] {
    let mut i = tmp.len();
    loop {
        i -= 1;
        tmp[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            return &tmp[i..];
        }
    }
}

pub fn put_i64(out: &mut Vec<u8>, n: i64) {
    if n < 0 {
        out.push(b'-');
    }
    out.extend_from_slice(digits(n.unsigned_abs(), &mut [0; 20]));
}

#[inline]
pub fn put_header(out: &mut Vec<u8>, kind: u8, n: usize) {
    out.push(kind);
    out.extend_from_slice(digits(n as u64, &mut [0; 20]));
    out.extend_from_slice(b"\r\n");
}

#[inline]
pub fn put_bulk(out: &mut Vec<u8>, data: &[u8]) {
    out.reserve(data.len() + 32);
    put_header(out, b'$', data.len());
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
}

#[inline]
pub fn put_int(out: &mut Vec<u8>, n: i64) {
    out.push(b':');
    put_i64(out, n);
    out.extend_from_slice(b"\r\n");
}

#[inline]
pub fn put_null(out: &mut Vec<u8>, resp3: bool) {
    out.extend_from_slice(if resp3 { b"_\r\n" } else { b"$-1\r\n" });
}

pub fn put_error(out: &mut Vec<u8>, msg: &str) {
    out.push(b'-');
    out.extend_from_slice(msg.as_bytes());
    out.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(buf: &[u8]) -> Vec<Vec<u8>> {
        let mut args = vec![];
        assert_eq!(parse(buf, 0, &mut args), Parsed::Command(buf.len()));
        args.iter().map(|a| a.of(buf).to_vec()).collect()
    }

    #[test]
    fn parses_arrays_and_inline() {
        assert_eq!(words(b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"), [&b"GET"[..], b"k"]);
        assert_eq!(words(b"  GET   k \r\n"), [&b"GET"[..], b"k"]);
        assert!(words(b"\r\n").is_empty());
        assert!(words(b"*0\r\n").is_empty());
    }

    #[test]
    fn every_prefix_is_incomplete_and_hint_never_overshoots() {
        let full = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$11\r\nhello\r\nworl\r\n";
        for cut in 0..full.len() {
            match parse(&full[..cut], 0, &mut vec![]) {
                Parsed::Incomplete(need) => assert!(need > cut && need <= full.len()),
                other => panic!("cut {cut}: {other:?}"),
            }
        }
        assert_eq!(parse(full, 0, &mut vec![]), Parsed::Command(full.len()));
    }

    #[test]
    fn rejects_malformed() {
        for bad in [&b"*x\r\n"[..], b"*1\r\n:3\r\n", b"*1\r\n$-1\r\n", b"*1\r\n$1\r\nabc\r\n", b"*9999999\r\n"] {
            assert!(matches!(parse(bad, 0, &mut vec![]), Parsed::Error(_)), "{bad:?}");
        }
    }

    #[test]
    fn integers_follow_redis_rules() {
        assert_eq!(parse_i64(b"-9223372036854775808"), Some(i64::MIN));
        assert_eq!(parse_i64(b"9223372036854775807"), Some(i64::MAX));
        for bad in [&b""[..], b"-", b"-0", b"01", b"+1", b" 1", b"1.0", b"9223372036854775808"] {
            assert_eq!(parse_i64(bad), None, "{bad:?}");
        }
        let mut out = vec![];
        put_i64(&mut out, i64::MIN);
        assert_eq!(out, b"-9223372036854775808");
    }
}

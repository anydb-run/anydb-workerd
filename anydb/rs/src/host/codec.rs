use std::cell::RefCell;
use std::str::from_utf8;

const SCRATCH_INIT_CAP: usize = 4096;
const SCRATCH_MAX_RETAIN: usize = 1024 * 1024;

thread_local! {
  static SCRATCH: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(SCRATCH_INIT_CAP));
}

/// Runs `f` against a reusable thread-local byte buffer, shrinking overly large buffers on exit.
pub(crate) fn with_scratch<R>(f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
    SCRATCH.with(|cell| {
        let mut buf = cell.borrow_mut();
        buf.clear();
        let res = f(&mut buf);
        buf.clear();
        if buf.capacity() > SCRATCH_MAX_RETAIN {
            buf.shrink_to(SCRATCH_INIT_CAP);
        }
        res
    })
}

/// Appends a JSON-escaped string literal (including surrounding quotes) to `out`.
pub(crate) fn push_json_str(out: &mut String, s: &str) {
    out.push('"');
    if s.is_ascii() {
        for byte in s.bytes() {
            push_escaped_ascii(out, byte);
        }
    } else {
        for ch in s.chars() {
            if ch.is_ascii() {
                push_escaped_ascii(out, ch as u8);
            } else {
                out.push(ch);
            }
        }
    }
    out.push('"');
}

fn push_escaped_ascii(out: &mut String, byte: u8) {
    match byte {
        b'"' => out.push_str("\\\""),
        b'\\' => out.push_str("\\\\"),
        b'\x08' => out.push_str("\\b"),
        b'\x0c' => out.push_str("\\f"),
        b'\n' => out.push_str("\\n"),
        b'\r' => out.push_str("\\r"),
        b'\t' => out.push_str("\\t"),
        b if b < 0x20 => {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.push_str("\\u00");
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
        b => out.push(b as char),
    }
}

/// Zero-copy cursor over a little-endian length-prefixed binary frame.
pub(crate) struct FrameReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> FrameReader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    pub(crate) fn read_u8(&mut self) -> Result<u8, &'static str> {
        let b = *self.buf.get(self.pos).ok_or("truncated u8 frame")?;
        self.pos += 1;
        Ok(b)
    }

    pub(crate) fn read_u32_le(&mut self) -> Result<u32, &'static str> {
        let slice = self.read_bytes(4)?;
        let arr: [u8; 4] = slice.try_into().map_err(|_| "invalid u32 frame")?;
        Ok(u32::from_le_bytes(arr))
    }

    pub(crate) fn read_i64_le(&mut self) -> Result<i64, &'static str> {
        let slice = self.read_bytes(8)?;
        let arr: [u8; 8] = slice.try_into().map_err(|_| "invalid i64 frame")?;
        Ok(i64::from_le_bytes(arr))
    }

    pub(crate) fn read_u64_le(&mut self) -> Result<u64, &'static str> {
        let slice = self.read_bytes(8)?;
        let arr: [u8; 8] = slice.try_into().map_err(|_| "invalid u64 frame")?;
        Ok(u64::from_le_bytes(arr))
    }

    pub(crate) fn read_bytes(&mut self, len: usize) -> Result<&'a [u8], &'static str> {
        let end = self.pos.checked_add(len).ok_or("frame length overflow")?;
        let slice = self.buf.get(self.pos..end).ok_or("truncated frame bytes")?;
        self.pos = end;
        Ok(slice)
    }

    pub(crate) fn read_len_bytes(&mut self) -> Result<&'a [u8], &'static str> {
        let len = self.read_u32_le()? as usize;
        self.read_bytes(len)
    }

    pub(crate) fn read_len_str(&mut self) -> Result<&'a str, &'static str> {
        let bytes = self.read_len_bytes()?;
        from_utf8(bytes).map_err(|_| "frame string is not utf8")
    }
}

/// Appends little-endian length-prefixed binary primitives into a reusable byte buffer.
pub(crate) struct FrameWriter<'a> {
    buf: &'a mut Vec<u8>,
}

impl<'a> FrameWriter<'a> {
    pub(crate) fn new(buf: &'a mut Vec<u8>) -> Self {
        Self { buf }
    }

    pub(crate) fn write_u8(&mut self, v: u8) {
        self.buf.push(v);
    }

    pub(crate) fn write_u32_le(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub(crate) fn write_i64_le(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub(crate) fn write_u64_le(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub(crate) fn write_len_bytes(&mut self, data: &[u8]) {
        let len = u32::try_from(data.len()).unwrap_or(u32::MAX);
        self.write_u32_le(len);
        self.buf.extend_from_slice(&data[..len as usize]);
    }

    pub(crate) fn write_len_str(&mut self, s: &str) {
        self.write_len_bytes(s.as_bytes());
    }
}

#[derive(Debug)]
pub enum CodecError {
    UnexpectedEof,
    InvalidData,
}

impl std::fmt::Display for CodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CodecError::UnexpectedEof => write!(f, "unexpected end of buffer"),
            CodecError::InvalidData  => write!(f, "invalid data"),
        }
    }
}

impl std::error::Error for CodecError {}

impl From<CodecError> for std::io::Error {
    fn from(e: CodecError) -> Self {
        std::io::Error::new(std::io::ErrorKind::InvalidData, e)
    }
}

type Result<T> = std::result::Result<T, CodecError>;

pub struct KafkaReader<'a> {
    pub src: &'a [u8],
    pub pos: usize,
}

impl<'a> KafkaReader<'a> {
    pub fn new(src: &'a [u8]) -> Self {
        KafkaReader {
            src,
            pos: 0
        }
    }

    fn read_bytes<const N: usize>(&mut self) -> Result<[u8; N]> {
        if self.pos + N > self.src.len() {
            return Err(CodecError::UnexpectedEof);
        }
        let bytes = self.src[self.pos..self.pos + N].try_into().unwrap();
        self.pos += N;
        Ok(bytes)
    }

    pub fn read_i16(&mut self) -> Result<i16> {
        Ok(i16::from_be_bytes(self.read_bytes()?))
    }

    pub fn read_i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.read_bytes()?))
    }

    pub fn read_i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.read_bytes()?))
    }

    pub fn read_u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.read_bytes()?))
    }

    pub fn read_u8(&mut self) -> Result<u8> {
        Ok(u8::from_be_bytes(self.read_bytes()?))
    }

    pub fn read_varint(&mut self) -> Result<i64> {
        let mut result: i64 = 0;
        let mut shift = 0;
        loop {
            let byte = self.read_u8()? as i64;
            result |= (byte & 0x7F) << shift;
            if byte & 0x80 == 0 {
                break;
            }
            shift += 7;
        }
        Ok(result)
    }

    pub fn read_zigzag_varint(&mut self) -> Result<i64> {
        let n = self.read_varint()?;
        Ok((n >> 1) ^ -(n & 1))
    }

    pub fn read_string_of_length(&mut self, length: usize) -> Result<String> {
        let bytes = self.src[self.pos..self.pos + length].try_into().unwrap();
        self.pos += length;
        Ok(String::from_utf8(bytes).unwrap())
    }

    pub fn read_compact_string(&mut self) -> Result<String> {
        let length = self.read_varint()? as usize;
        if length == 0 {
            return Ok(String::new());
        }
        self.read_string_of_length(length - 1)
    }

    pub fn read_compact_nullable_string(&mut self) -> Result<Option<String>> {
        let length = self.read_varint()? as usize;
        match length {
            0 => Ok(None),
            1 => Ok(Some(String::new())),
            n => Ok(Some(self.read_string_of_length(n - 1)?)),
        }
    }

    pub fn read_string(&mut self) -> Result<String> {
        let length = self.read_i16()? as usize;
        self.read_string_of_length(length)
    }

    pub fn read_compact_array<T, F>(&mut self, decode_fn: F) -> Result<Vec<T>>
    where F: Fn(&mut Self) -> Result<T> {
        let count = self.read_varint()? as usize;
        let actual = if count == 0 { 0 } else { count - 1 };
        (0..actual).map(|_| decode_fn(self)).collect()
    }

    pub fn read_uuid(&mut self) -> Result<[u8; 16]> {
        self.read_bytes::<16>()
    }

    pub fn pos(&self) -> usize {
        self.pos
    }
}

pub struct KafkaWriter {
    buf: Vec<u8>,
}

impl KafkaWriter {
    pub fn new() -> Self {
        KafkaWriter {
            buf: Vec::new()
        }
    }

    pub fn write_i32(&mut self,  v: i32) {
        self.buf.extend(v.to_be_bytes());
    }

    pub fn write_i16(&mut self,  v: i16) {
        self.buf.extend(v.to_be_bytes());
    }

    pub fn write_i64(&mut self, v: i64) {
        self.buf.extend(v.to_be_bytes());
    }

    pub fn write_u8(&mut self, v: u8) {
        self.buf.extend(v.to_be_bytes())
    }

    pub fn write_u32(&mut self, v: u32) {
        self.buf.extend(v.to_be_bytes());
    }

    pub fn write_zigzag_varint(&mut self, v: i64) {
        let encoded = ((v << 1) ^ (v >> 63)) as u64;
        let mut n = encoded;
        loop {
            let byte = (n & 0x7F) as u8;
            n >>= 7;
            if n == 0 {
                self.buf.push(byte);
                break;
            } else {
                self.buf.push(byte | 0x80);
            }
        }
    }

    pub fn write_nullable_bytes(&mut self, bytes: &Option<Vec<u8>>) {
        match bytes {
            None => self.write_zigzag_varint(-1),
            Some(b) => {
                self.write_zigzag_varint(b.len() as i64);
                self.write_bytes(b);
            }
        }
    }

    pub fn write_varint(&mut self, v: i64) {
        let mut val = v;
        loop {
            let byte = (val & 0x7F) as u8;
            val >>= 7;
            if val == 0 {
                self.buf.push(byte);
                break;
            } else {
                self.buf.push(byte | 0x80);
            }
        }
    }

    pub fn write_compact_bytes(&mut self, bytes: &[u8]) {
        self.write_varint(bytes.len() as i64 + 1);
        self.buf.extend_from_slice(bytes);
    }

    pub fn write_compact_string(&mut self, string: String) {
        self.write_varint((string.len() + 1) as i64);
        self.write_bytes(string.as_bytes())
    }

    pub fn write_compact_nullable_string(&mut self, string: Option<String>) {
        match string {
            Some(s) => {
                self.write_compact_string(s)
            }
            None => {
                self.write_u8(0x00)
            }
        }
    }

    pub fn write_bytes(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub fn finish(self) -> Vec<u8> {
        self.buf
    }
}
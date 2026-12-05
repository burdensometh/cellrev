use crate::error::{CellRevError, Result};
use crate::types::{DataType, Schema, Value};
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub const NULL_CODE: u32 = u32::MAX;

pub fn checksum(bytes: &[u8]) -> u64 {
    let mut state = 0xcbf29ce484222325u64;
    for byte in bytes {
        state ^= u64::from(*byte);
        state = state.wrapping_mul(0x100000001b3);
    }
    state
}

/// Streaming counterpart of [`checksum`]: it produces the same FNV-1a digest
/// while bytes are written incrementally, so a flushed frame never has to be
/// fully buffered again just to be checksummed.
pub struct ChecksumWriter<W> {
    inner: W,
    state: u64,
    written: u64,
}

impl<W: Write> ChecksumWriter<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            state: 0xcbf29ce484222325u64,
            written: 0,
        }
    }

    pub fn checksum(&self) -> u64 {
        self.state
    }

    pub fn bytes_written(&self) -> u64 {
        self.written
    }

    /// Restarts the running checksum and byte counter, e.g. at the start of a
    /// new checksummed frame.
    pub fn reset(&mut self) {
        self.state = 0xcbf29ce484222325u64;
        self.written = 0;
    }

    #[allow(dead_code)]
    pub fn get_ref(&self) -> &W {
        &self.inner
    }

    pub fn get_mut(&mut self) -> &mut W {
        &mut self.inner
    }

    #[allow(dead_code)]
    pub fn into_inner(self) -> W {
        self.inner
    }
}

impl<W: Write> Write for ChecksumWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let count = self.inner.write(buf)?;
        for byte in &buf[..count] {
            self.state ^= u64::from(*byte);
            self.state = self.state.wrapping_mul(0x100000001b3);
        }
        self.written = self.written.saturating_add(count as u64);
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

pub fn read_file(path: &Path) -> Result<Vec<u8>> {
    let mut file = File::open(path).map_err(|error| CellRevError::io(path, error))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| CellRevError::io(path, error))?;
    Ok(bytes)
}

pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| CellRevError::InvalidFormat("output path has no parent".into()))?;
    fs::create_dir_all(parent).map_err(|error| CellRevError::io(parent, error))?;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("cellrev");
    let temporary = parent.join(format!(".{file_name}.{nonce}.tmp"));
    {
        let mut file =
            File::create(&temporary).map_err(|error| CellRevError::io(&temporary, error))?;
        file.write_all(bytes)
            .map_err(|error| CellRevError::io(&temporary, error))?;
        file.sync_all()
            .map_err(|error| CellRevError::io(&temporary, error))?;
    }
    fs::rename(&temporary, path).map_err(|error| CellRevError::io(path, error))?;
    if let Ok(directory) = File::open(parent) {
        let _ = directory.sync_all();
    }
    Ok(())
}

#[derive(Default)]
pub struct Encoder {
    bytes: Vec<u8>,
}

impl Encoder {
    pub fn new() -> Self {
        Self { bytes: Vec::new() }
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    pub fn raw(&mut self, bytes: &[u8]) {
        self.bytes.extend_from_slice(bytes);
    }

    pub fn u8(&mut self, value: u8) {
        self.bytes.push(value);
    }

    pub fn u16(&mut self, value: u16) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    pub fn u32(&mut self, value: u32) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    pub fn u64(&mut self, value: u64) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    pub fn i64(&mut self, value: i64) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    pub fn string(&mut self, value: &str) -> Result<()> {
        let length = u32::try_from(value.len())
            .map_err(|_| CellRevError::InvalidFormat("string exceeds u32 length".into()))?;
        self.u32(length);
        self.raw(value.as_bytes());
        Ok(())
    }

    pub fn bytes(&mut self, value: &[u8]) -> Result<()> {
        let length = u64::try_from(value.len())
            .map_err(|_| CellRevError::InvalidFormat("section exceeds u64 length".into()))?;
        self.u64(length);
        self.raw(value);
        Ok(())
    }

    pub fn schema(&mut self, schema: &Schema) -> Result<()> {
        self.u32(schema.len() as u32);
        for column in schema.columns() {
            self.string(&column.name)?;
            self.u8(column.data_type.tag());
            self.u8(u8::from(column.nullable));
        }
        Ok(())
    }

    pub fn value(&mut self, value: &Value) -> Result<()> {
        match value {
            Value::Null => self.u8(0),
            Value::Int64(number) => {
                self.u8(1);
                self.i64(*number);
            }
            Value::Utf8(text) => {
                self.u8(2);
                self.string(text)?;
            }
            Value::Bool(flag) => {
                self.u8(3);
                self.u8(u8::from(*flag));
            }
        }
        Ok(())
    }
}

pub struct Decoder<'a> {
    bytes: &'a [u8],
    offset: usize,
    label: String,
}

impl<'a> Decoder<'a> {
    pub fn new(bytes: &'a [u8], label: impl Into<String>) -> Self {
        Self {
            bytes,
            offset: 0,
            label: label.into(),
        }
    }

    pub fn offset(&self) -> usize {
        self.offset
    }

    pub fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.offset)
    }

    pub fn finish(&self) -> Result<()> {
        if self.remaining() != 0 {
            return Err(CellRevError::InvalidFormat(format!(
                "{} has {} trailing bytes",
                self.label,
                self.remaining()
            )));
        }
        Ok(())
    }

    pub fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self.offset.checked_add(length).ok_or_else(|| {
            CellRevError::InvalidFormat(format!("{} offset overflow", self.label))
        })?;
        if end > self.bytes.len() {
            return Err(CellRevError::InvalidFormat(format!(
                "{} truncated at byte {} while reading {} bytes",
                self.label, self.offset, length
            )));
        }
        let value = &self.bytes[self.offset..end];
        self.offset = end;
        Ok(value)
    }

    pub fn expect(&mut self, expected: &[u8]) -> Result<()> {
        let actual = self.take(expected.len())?;
        if actual != expected {
            return Err(CellRevError::InvalidFormat(format!(
                "{} magic mismatch: expected {:?}, got {:?}",
                self.label, expected, actual
            )));
        }
        Ok(())
    }

    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub fn u16(&mut self) -> Result<u16> {
        let mut value = [0u8; 2];
        value.copy_from_slice(self.take(2)?);
        Ok(u16::from_le_bytes(value))
    }

    pub fn u32(&mut self) -> Result<u32> {
        let mut value = [0u8; 4];
        value.copy_from_slice(self.take(4)?);
        Ok(u32::from_le_bytes(value))
    }

    pub fn u64(&mut self) -> Result<u64> {
        let mut value = [0u8; 8];
        value.copy_from_slice(self.take(8)?);
        Ok(u64::from_le_bytes(value))
    }

    pub fn i64(&mut self) -> Result<i64> {
        let mut value = [0u8; 8];
        value.copy_from_slice(self.take(8)?);
        Ok(i64::from_le_bytes(value))
    }

    pub fn string(&mut self) -> Result<String> {
        let length = self.u32()? as usize;
        let bytes = self.take(length)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| {
            CellRevError::InvalidFormat(format!("{} contains invalid UTF-8", self.label))
        })
    }

    pub fn section(&mut self) -> Result<&'a [u8]> {
        let length = usize::try_from(self.u64()?)
            .map_err(|_| CellRevError::InvalidFormat("section length exceeds usize".into()))?;
        self.take(length)
    }

    pub fn schema(&mut self) -> Result<Schema> {
        let count = self.u32()? as usize;
        let mut columns = Vec::with_capacity(count);
        for _ in 0..count {
            let name = self.string()?;
            let data_type = DataType::from_tag(self.u8()?)?;
            let nullable = match self.u8()? {
                0 => false,
                1 => true,
                value => {
                    return Err(CellRevError::InvalidFormat(format!(
                        "invalid nullable flag {value}"
                    )))
                }
            };
            columns.push(crate::types::Column::new(name, data_type, nullable));
        }
        Schema::new(columns)
    }

    pub fn value(&mut self) -> Result<Value> {
        match self.u8()? {
            0 => Ok(Value::Null),
            1 => Ok(Value::Int64(self.i64()?)),
            2 => Ok(Value::Utf8(self.string()?)),
            3 => match self.u8()? {
                0 => Ok(Value::Bool(false)),
                1 => Ok(Value::Bool(true)),
                other => Err(CellRevError::InvalidFormat(format!(
                    "invalid bool tag {other}"
                ))),
            },
            other => Err(CellRevError::InvalidFormat(format!(
                "invalid value tag {other}"
            ))),
        }
    }
}

/// Encoder that streams directly into a writer (typically a file) while
/// maintaining a running checksum, instead of accumulating a whole payload in
/// memory. `StreamFrame::begin` reserves the frame header, the caller writes
/// the payload, and `end` seeks back to fill in length and checksum.
pub struct StreamEncoder<W> {
    writer: ChecksumWriter<W>,
}

impl<W: Write + Seek> StreamEncoder<W> {
    pub fn new(writer: W) -> Self {
        Self {
            writer: ChecksumWriter::new(writer),
        }
    }

    pub fn write_u8(&mut self, value: u8) -> Result<()> {
        self.writer
            .write_all(&[value])
            .map_err(|error| CellRevError::io_unscoped(error))
    }

    #[allow(dead_code)]
    pub fn write_u16(&mut self, value: u16) -> Result<()> {
        self.write_bytes(&value.to_le_bytes())
    }

    pub fn write_u32(&mut self, value: u32) -> Result<()> {
        self.write_bytes(&value.to_le_bytes())
    }

    pub fn write_u64(&mut self, value: u64) -> Result<()> {
        self.write_bytes(&value.to_le_bytes())
    }

    pub fn write_i64(&mut self, value: i64) -> Result<()> {
        self.write_bytes(&value.to_le_bytes())
    }

    pub fn write_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        self.writer
            .write_all(bytes)
            .map_err(CellRevError::io_unscoped)
    }

    pub fn write_string(&mut self, value: &str) -> Result<()> {
        let length = u32::try_from(value.len())
            .map_err(|_| CellRevError::InvalidFormat("string exceeds u32 length".into()))?;
        self.write_u32(length)?;
        self.write_bytes(value.as_bytes())
    }

    pub fn write_value(&mut self, value: &crate::types::Value) -> Result<()> {
        use crate::types::Value;
        match value {
            Value::Null => self.write_u8(0),
            Value::Int64(number) => {
                self.write_u8(1)?;
                self.write_i64(*number)
            }
            Value::Utf8(text) => {
                self.write_u8(2)?;
                self.write_string(text)
            }
            Value::Bool(flag) => {
                self.write_u8(3)?;
                self.write_u8(u8::from(*flag))
            }
        }
    }

    pub fn write_schema(&mut self, schema: &crate::types::Schema) -> Result<()> {
        self.write_u32(schema.len() as u32)?;
        for column in schema.columns() {
            self.write_string(&column.name)?;
            self.write_u8(column.data_type.tag())?;
            self.write_u8(u8::from(column.nullable))?;
        }
        Ok(())
    }

    /// Begins an independently checksummed frame by reserving its 16-byte
    /// header, returning a handle used to finalize it.
    pub fn begin_frame(&mut self) -> Result<FrameHandle> {
        let offset = self.position()?;
        self.write_u64(0)?; // payload length, patched later
        self.write_u64(0)?; // payload checksum, patched later
        self.writer.reset();
        Ok(FrameHandle {
            offset,
            header_bytes: 16,
        })
    }

    /// Finalizes a frame: patches its length/checksum header and returns the
    /// total frame size including the header.
    pub fn end_frame(&mut self, handle: FrameHandle) -> Result<u64> {
        let payload_checksum = self.writer.checksum();
        let payload_len = self.writer.bytes_written();
        let end = self.position()?;
        self.writer
            .get_mut()
            .seek(SeekFrom::Start(handle.offset))
            .map_err(CellRevError::io_unscoped)?;
        self.writer
            .get_mut()
            .write_all(&payload_len.to_le_bytes())
            .map_err(CellRevError::io_unscoped)?;
        self.writer
            .get_mut()
            .write_all(&payload_checksum.to_le_bytes())
            .map_err(CellRevError::io_unscoped)?;
        self.writer
            .get_mut()
            .seek(SeekFrom::Start(end))
            .map_err(CellRevError::io_unscoped)?;
        Ok(handle.header_bytes + payload_len)
    }

    #[allow(dead_code)]
    pub fn into_inner(self) -> W {
        self.writer.into_inner()
    }

    /// Current byte position in the underlying writer.
    pub fn position(&mut self) -> Result<u64> {
        self.writer
            .get_mut()
            .stream_position()
            .map_err(CellRevError::io_unscoped)
    }

    pub fn inner_file_mut(&mut self) -> &mut W {
        self.writer.get_mut()
    }
}

pub struct FrameHandle {
    offset: u64,
    header_bytes: u64,
}

pub fn temporary_sibling(path: &Path, suffix: &str) -> PathBuf {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("cellrev");
    parent.join(format!(".{name}.{suffix}"))
}

/// Fsyncs a directory so that a recent create, rename or unlink inside it
/// survives a power loss. Best-effort on platforms that cannot open a
/// directory for writing.
pub fn sync_directory(path: &Path) -> Result<()> {
    match File::open(path) {
        Ok(directory) => directory
            .sync_all()
            .map_err(|error| CellRevError::io(path, error)),
        Err(error) => Err(CellRevError::io(path, error)),
    }
}

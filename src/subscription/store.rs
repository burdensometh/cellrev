use super::model::SubscriptionCursor;
use crate::error::{CellRevError, Result};
use crate::segment::codec::{atomic_write, checksum, read_file, Decoder, Encoder};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

const SUBSCRIPTION_MAGIC: &[u8; 4] = b"CRSB";
const SUBSCRIPTION_VERSION: u16 = 1;

/// Durable state of one subscriber. Each subscriber owns exactly one file so
/// confirming one subscriber can never move another subscriber's cursor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SubscriptionState {
    pub subscriber_id: String,
    pub segment_id: String,
    pub schema_fingerprint: u64,
    pub projection: Vec<usize>,
    pub cursor: SubscriptionCursor,
}

impl SubscriptionState {
    pub fn validate(&self) -> Result<()> {
        validate_subscriber_id(&self.subscriber_id)?;
        if self.segment_id.is_empty() {
            return Err(CellRevError::Manifest(
                "subscription requires a segment id".into(),
            ));
        }
        if self.projection.is_empty() {
            return Err(CellRevError::Schema(
                "subscription projection must contain at least one column".into(),
            ));
        }
        let mut seen = BTreeSet::new();
        for column in &self.projection {
            if !seen.insert(*column) {
                return Err(CellRevError::Schema(format!(
                    "subscription projection repeats column {column}"
                )));
            }
        }
        Ok(())
    }

    pub fn write(&self, path: impl AsRef<Path>) -> Result<()> {
        self.validate()?;
        let payload = encode_payload(self);
        let mut output = Encoder::new();
        output.raw(SUBSCRIPTION_MAGIC);
        output.u16(SUBSCRIPTION_VERSION);
        output.u64(payload.len() as u64);
        output.u64(checksum(&payload));
        output.raw(&payload);
        atomic_write(path.as_ref(), &output.into_bytes())
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let bytes = read_file(path)?;
        let mut input = Decoder::new(&bytes, "subscription state");
        input.expect(SUBSCRIPTION_MAGIC)?;
        let version = input.u16()?;
        if version != SUBSCRIPTION_VERSION {
            return Err(CellRevError::UnsupportedVersion {
                kind: "subscription state",
                version,
            });
        }
        let length = input.u64()? as usize;
        let expected = input.u64()?;
        let payload = input.take(length)?;
        input.finish()?;
        let actual = checksum(payload);
        if expected != actual {
            return Err(CellRevError::ChecksumMismatch {
                section: "subscription-payload".into(),
                expected,
                actual,
            });
        }
        let state = decode_payload(payload)?;
        state.validate()?;
        Ok(state)
    }
}

fn encode_payload(state: &SubscriptionState) -> Vec<u8> {
    let mut output = Encoder::new();
    output.string(&state.subscriber_id).expect("validated id");
    output.string(&state.segment_id).expect("validated id");
    output.u64(state.schema_fingerprint);
    output.u32(state.projection.len() as u32);
    for column in &state.projection {
        output.u32(*column as u32);
    }
    output.u64(state.cursor.generation);
    output.u64(state.cursor.sequence);
    output.into_bytes()
}

fn decode_payload(bytes: &[u8]) -> Result<SubscriptionState> {
    let mut input = Decoder::new(bytes, "subscription payload");
    let subscriber_id = input.string()?;
    let segment_id = input.string()?;
    let schema_fingerprint = input.u64()?;
    let projection_count = input.u32()? as usize;
    if projection_count == 0 {
        return Err(CellRevError::InvalidFormat(
            "subscription has an empty projection".into(),
        ));
    }
    let mut projection = Vec::with_capacity(projection_count);
    let mut previous = None;
    for _ in 0..projection_count {
        let column = input.u32()? as usize;
        if previous.map(|value| value >= column).unwrap_or(false) {
            return Err(CellRevError::InvalidFormat(
                "subscription projection is not ordered".into(),
            ));
        }
        previous = Some(column);
        projection.push(column);
    }
    let cursor = SubscriptionCursor {
        generation: input.u64()?,
        sequence: input.u64()?,
    };
    input.finish()?;
    Ok(SubscriptionState {
        subscriber_id,
        segment_id,
        schema_fingerprint,
        projection,
        cursor,
    })
}

/// Restrict subscriber ids to safe file-name characters; the id is used as a
/// file name inside the catalog, so path separators and traversal are rejected.
pub fn validate_subscriber_id(subscriber_id: &str) -> Result<()> {
    if subscriber_id.is_empty() || subscriber_id.len() > 64 {
        return Err(CellRevError::Schema(
            "subscriber id must contain between 1 and 64 bytes".into(),
        ));
    }
    let valid = subscriber_id
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'));
    if !valid || subscriber_id == "." || subscriber_id == ".." {
        return Err(CellRevError::Schema(format!(
            "subscriber id {subscriber_id:?} contains unsupported characters"
        )));
    }
    Ok(())
}

pub fn subscription_path(root: &Path, subscriber_id: &str) -> PathBuf {
    root.join("subscriptions")
        .join(format!("{subscriber_id}.crsub"))
}

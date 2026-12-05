use super::{SlowInterpreter, Verifier};
use crate::delta::DeltaBuilder;
use crate::error::{CellRevError, Result};
use crate::scan::{CompareOp, Predicate, ScanOptions, Scanner};
use crate::segment::{Segment, SegmentBuilder};
use crate::types::{Column, DataType, Row, Schema, Value};
use crate::visibility::Catalog;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkloadSpec {
    pub rows: usize,
    pub page_size: u32,
    pub generations: usize,
    pub updates_per_generation: usize,
    pub deletes_per_generation: usize,
    pub seed: u64,
}

impl Default for WorkloadSpec {
    fn default() -> Self {
        Self {
            rows: 10_000,
            page_size: 128,
            generations: 8,
            updates_per_generation: 250,
            deletes_per_generation: 20,
            seed: 0x00c3_11e5_5eed,
        }
    }
}

impl WorkloadSpec {
    pub fn validate(&self) -> Result<()> {
        if self.rows == 0 {
            return Err(CellRevError::Schema(
                "workload rows must be positive".into(),
            ));
        }
        if self.page_size == 0 {
            return Err(CellRevError::Schema(
                "workload page size must be positive".into(),
            ));
        }
        if self.generations == 0 {
            return Err(CellRevError::Delta(
                "workload needs at least one generation".into(),
            ));
        }
        if self.rows > u32::MAX as usize {
            return Err(CellRevError::Row(
                "workload row count exceeds generator range".into(),
            ));
        }
        if self.updates_per_generation > self.rows || self.deletes_per_generation > self.rows {
            return Err(CellRevError::Delta(
                "per-generation operations cannot exceed row count".into(),
            ));
        }
        let total_deletes = self
            .generations
            .checked_mul(self.deletes_per_generation)
            .ok_or_else(|| CellRevError::Delta("workload delete count overflows usize".into()))?;
        if total_deletes >= self.rows {
            return Err(CellRevError::Delta(
                "workload must leave at least one live row across all generations".into(),
            ));
        }
        if self.updates_per_generation + self.deletes_per_generation > self.rows - total_deletes {
            return Err(CellRevError::Delta(
                "workload per-generation operations exceed the minimum live population".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct DifferentialCase {
    pub name: String,
    pub predicate: Predicate,
    pub optimized_rows: usize,
    pub reference_rows: usize,
    pub optimized_duration: Duration,
    pub reference_duration: Duration,
    pub pages_considered: u64,
    pub pages_skipped: u64,
    pub equal: bool,
}

#[derive(Clone, Debug)]
pub struct DifferentialRun {
    pub root: PathBuf,
    pub revision: u64,
    pub base_rows: usize,
    pub live_rows: usize,
    pub vectors: usize,
    pub cases: Vec<DifferentialCase>,
}

impl DifferentialRun {
    pub fn is_correct(&self) -> bool {
        self.cases.iter().all(|case| case.equal)
    }

    pub fn total_optimized_duration(&self) -> Duration {
        self.cases.iter().fold(Duration::ZERO, |total, case| {
            total + case.optimized_duration
        })
    }

    pub fn total_reference_duration(&self) -> Duration {
        self.cases.iter().fold(Duration::ZERO, |total, case| {
            total + case.reference_duration
        })
    }
}

pub struct Workload;

impl Workload {
    pub fn create(root: impl AsRef<Path>, spec: &WorkloadSpec) -> Result<Catalog> {
        spec.validate()?;
        let root = root.as_ref();
        if root.exists()
            && fs::read_dir(root)
                .map_err(|error| CellRevError::io(root, error))?
                .next()
                .is_some()
        {
            return Err(CellRevError::Conflict(format!(
                "workload directory {} is not empty",
                root.display()
            )));
        }
        fs::create_dir_all(root).map_err(|error| CellRevError::io(root, error))?;
        let segment = generate_segment(spec)?;
        let segment_path = root.join("workload-base.crs");
        segment.write(&segment_path)?;
        let catalog = Catalog::create(root, &segment_path)?;
        let mut random = Random::new(spec.seed ^ 0xd311_a5e5);
        let mut deleted = vec![false; spec.rows];
        for generation in 1..=spec.generations {
            let mut builder = DeltaBuilder::new(
                &segment,
                generation as u64,
                format!("workload-generation-{generation:04}"),
            )?;
            let mut updates = 0;
            let mut selected = BTreeMap::new();
            while updates < spec.updates_per_generation {
                let row_id = random.index(spec.rows) as u64;
                if deleted[row_id as usize] || selected.contains_key(&row_id) {
                    continue;
                }
                let next = random.range_i64(-50_000, 50_000);
                selected.insert(row_id, next);
                builder = builder.update_named(row_id, "measure", Value::Int64(next))?;
                updates += 1;
            }
            let mut deletes = 0;
            while deletes < spec.deletes_per_generation {
                let row_id = random.index(spec.rows);
                if deleted[row_id] || selected.contains_key(&(row_id as u64)) {
                    continue;
                }
                deleted[row_id] = true;
                builder = builder.delete(row_id as u64)?;
                deletes += 1;
            }
            let vector = builder.build()?;
            let path = root.join(format!("workload-{generation:04}.crd"));
            vector.write(&path)?;
            catalog.append_vector(&path, Some(generation as u64))?;
        }
        Ok(catalog)
    }

    pub fn run(root: impl AsRef<Path>, spec: &WorkloadSpec) -> Result<DifferentialRun> {
        let root = root.as_ref();
        let catalog = Self::create(root, spec)?;
        let view = catalog.pin()?;
        Verifier::compare_materialization(&view)?;
        let predicates =
            vec![
                (
                    "negative-range",
                    Predicate::compare(1, CompareOp::Lt, Value::Int64(-20_000)),
                ),
                (
                    "narrow-center",
                    Predicate::compare(1, CompareOp::Ge, Value::Int64(-100))
                        .and(Predicate::compare(1, CompareOp::Le, Value::Int64(100))),
                ),
                (
                    "category-and-live",
                    Predicate::compare(2, CompareOp::Eq, Value::Utf8("c3".into()))
                        .and(Predicate::compare(3, CompareOp::Eq, Value::Bool(true))),
                ),
                ("nullable-tag", Predicate::IsNull { column: 4 }),
                (
                    "not-equal",
                    Predicate::compare(2, CompareOp::Eq, Value::Utf8("c7".into())).negate(),
                ),
                (
                    "not-range",
                    Predicate::compare(1, CompareOp::Ge, Value::Int64(-30_000))
                        .and(Predicate::compare(1, CompareOp::Le, Value::Int64(30_000)))
                        .negate(),
                ),
                (
                    "not-tag-eq",
                    Predicate::IsNotNull { column: 4 }.negate(),
                ),
                (
                    "or-range-or-null",
                    Predicate::compare(1, CompareOp::Gt, Value::Int64(80_000))
                        .or(Predicate::IsNull { column: 4 }),
                ),
                (
                    "or-not-category",
                    Predicate::compare(2, CompareOp::Eq, Value::Utf8("c0".into()))
                        .or(Predicate::compare(3, CompareOp::Eq, Value::Bool(false)).negate()),
                ),
            ];
        let mut cases = Vec::new();
        for (name, predicate) in predicates {
            let optimized_start = Instant::now();
            let optimized = Scanner::scan(
                &view,
                ScanOptions {
                    predicate: predicate.clone(),
                    ..ScanOptions::default()
                },
            )?;
            let optimized_duration = optimized_start.elapsed();
            let reference_start = Instant::now();
            let reference = Scanner::scan(
                &view,
                ScanOptions {
                    predicate: predicate.clone(),
                    enable_pruning: false,
                    ..ScanOptions::default()
                },
            )?;
            let reference_duration = reference_start.elapsed();
            let equal = optimized.rows == reference.rows;
            cases.push(DifferentialCase {
                name: name.into(),
                predicate,
                optimized_rows: optimized.rows.len(),
                reference_rows: reference.rows.len(),
                optimized_duration,
                reference_duration,
                pages_considered: optimized.metrics.pages_considered,
                pages_skipped: optimized.metrics.pages_skipped,
                equal,
            });
        }
        let reference_rows = SlowInterpreter::materialize(&view)?;
        Ok(DifferentialRun {
            root: root.to_path_buf(),
            revision: view.revision(),
            base_rows: view.segment().row_count(),
            live_rows: reference_rows.len(),
            vectors: view.vectors().len(),
            cases,
        })
    }
}

fn generate_segment(spec: &WorkloadSpec) -> Result<Segment> {
    let schema = Schema::new(vec![
        Column::new("key", DataType::Utf8, false),
        Column::new("measure", DataType::Int64, false),
        Column::new("category", DataType::Utf8, false),
        Column::new("enabled", DataType::Bool, false),
        Column::new("tag", DataType::Utf8, true),
    ])?;
    let mut random = Random::new(spec.seed);
    let mut rows = Vec::with_capacity(spec.rows);
    for row_id in 0..spec.rows {
        let measure = random.range_i64(-100_000, 100_000);
        let category = format!("c{}", random.index(16));
        let enabled = random.next_u64() & 1 == 0;
        let tag = if random.next_u64() % 5 == 0 {
            Value::Null
        } else {
            Value::Utf8(format!("t{}", random.index(32)))
        };
        rows.push(Row::new(
            row_id as u64,
            vec![
                Value::Utf8(format!("k{row_id:012}")),
                Value::Int64(measure),
                Value::Utf8(category),
                Value::Bool(enabled),
                tag,
            ],
        ));
    }
    SegmentBuilder::new(format!("workload-{:016x}", spec.seed), schema)
        .page_size(spec.page_size)
        .extend(rows)
        .build()
}

#[derive(Clone, Debug)]
struct Random {
    state: u64,
}

impl Random {
    fn new(seed: u64) -> Self {
        Self { state: seed.max(1) }
    }

    fn next_u64(&mut self) -> u64 {
        let mut value = self.state;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        self.state = value;
        value
    }

    fn index(&mut self, length: usize) -> usize {
        (self.next_u64() % length as u64) as usize
    }

    fn range_i64(&mut self, minimum: i64, maximum: i64) -> i64 {
        let width = (maximum - minimum) as u64;
        minimum + (self.next_u64() % width) as i64
    }
}

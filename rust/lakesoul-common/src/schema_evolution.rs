// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The schema-evolution rule every LakeSoul writer applies to a table's
//! current schema.
//!
//! LakeSoul keeps one current schema per table and never rewrites old files:
//! every reader infers each file's schema, matches columns **by name**, casts
//! them to the table type and fills the columns a file lacks with NULL. A
//! change is therefore safe only when every file written under the old schema
//! still reads correctly under the new one:
//!
//! * a **nullable** column appended at the end reads as NULL in old files;
//! * a column whose type is **widened** (`Int16 -> Int32 | Int64`,
//!   `Int32 -> Int64`, `Float32 -> Float64`, a decimal that keeps every
//!   integer and fraction digit) casts losslessly;
//! * `DROP NOT NULL` on a non-key column only relaxes a constraint.
//!
//! Everything else - dropping or renaming a column (old data would read as
//! NULL), narrowing or changing a type, `SET NOT NULL` (old rows cannot be
//! proved to satisfy it), or touching a primary-key, range-partition or CDC
//! column (the physical layout depends on them) - is refused.

use std::fmt;
use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef, Schema};

/// One column change to apply to a table's current schema.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnChange {
    /// Append a column. It must be nullable.
    Add(Field),
    /// Change a column's type to a wider one.
    Widen {
        /// The column to widen.
        name: String,
        /// Its new type.
        to: DataType,
    },
    /// Change a column's type while preserving/validating PostgreSQL field
    /// metadata (length, precision, time unit, semantic type).
    SetField { name: String, to: Field },
    /// Make a non-key column nullable.
    DropNotNull(String),
}

/// The columns a table's physical layout depends on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableLayout {
    /// Primary-key (hash-bucket) columns.
    pub primary_keys: Vec<String>,
    /// Range-partition columns.
    pub range_partitions: Vec<String>,
    /// The CDC change column, when the table is a CDC table.
    pub cdc_column: Option<String>,
}

impl TableLayout {
    /// Layout from `table_info.partitions` (`"<range,...>;<hash,...>"`) and the
    /// CDC change column, if any.
    pub fn from_partitions(partitions: &str, cdc_column: Option<String>) -> Self {
        let (range, hash) = partitions.split_once(';').unwrap_or((partitions, ""));
        let split = |list: &str| {
            list.split(',')
                .filter(|name| !name.is_empty())
                .map(str::to_string)
                .collect::<Vec<_>>()
        };
        Self {
            primary_keys: split(hash),
            range_partitions: split(range),
            cdc_column,
        }
    }

    fn role(&self, name: &str) -> Option<ColumnRole> {
        if self.primary_keys.iter().any(|key| key == name) {
            Some(ColumnRole::PrimaryKey)
        } else if self.range_partitions.iter().any(|key| key == name) {
            Some(ColumnRole::RangePartition)
        } else if self.cdc_column.as_deref() == Some(name) {
            Some(ColumnRole::CdcChange)
        } else {
            None
        }
    }
}

/// Why a layout column cannot change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnRole {
    /// The column is part of the primary key, which also decides its hash
    /// bucket.
    PrimaryKey,
    /// The column's value names the partition directory.
    RangePartition,
    /// The column carries the CDC row kind every engine reads as text.
    CdcChange,
}

impl fmt::Display for ColumnRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::PrimaryKey => "primary-key",
            Self::RangePartition => "range-partition",
            Self::CdcChange => "CDC change",
        })
    }
}

/// A refused change.
#[derive(Debug, Clone, PartialEq)]
pub enum EvolutionError {
    /// The added column already exists. `same_type` tells an
    /// `ADD COLUMN IF NOT EXISTS` whether it may be a no-op.
    DuplicateColumn { name: String, same_type: bool },
    /// The changed column does not exist.
    UndefinedColumn(String),
    /// The change touches a column the physical layout depends on.
    LayoutColumn { name: String, role: ColumnRole },
    /// The change is not one the rule allows.
    Unsupported(String),
}

impl fmt::Display for EvolutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateColumn { name, .. } => {
                write!(f, "column \"{name}\" already exists")
            }
            Self::UndefinedColumn(name) => write!(f, "column \"{name}\" does not exist"),
            Self::LayoutColumn { name, role } => write!(
                f,
                "column \"{name}\" is a {role} column: the table's physical layout \
                 depends on it, so it cannot be changed"
            ),
            Self::Unsupported(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for EvolutionError {}

/// Apply `change` to `current` and return the new schema.
///
/// A change that leaves the schema as it is (widening to the same type,
/// `DROP NOT NULL` on a nullable column) returns `current` unchanged, the way
/// PostgreSQL treats it.
pub fn check_evolution(
    current: &Schema,
    change: &ColumnChange,
    layout: &TableLayout,
) -> Result<Schema, EvolutionError> {
    match change {
        ColumnChange::Add(field) => add_column(current, field),
        ColumnChange::Widen { name, to } => {
            let (index, field) = existing(current, name)?;
            if field.data_type() == to {
                return Ok(current.clone());
            }
            if let Some(role) = layout.role(name) {
                return Err(EvolutionError::LayoutColumn {
                    name: name.clone(),
                    role,
                });
            }
            if !can_widen(field.data_type(), to) {
                return Err(EvolutionError::Unsupported(format!(
                    "cannot change column \"{name}\" from {} to {to}: only lossless \
                     widenings are supported (smallint -> integer/bigint, integer -> \
                     bigint, real -> double precision, and numeric(p,s) -> \
                     numeric(p',s') keeping every integer and fraction digit), \
                     because existing files keep their old type and are cast on read",
                    field.data_type()
                )));
            }
            Ok(replace(
                current,
                index,
                field.as_ref().clone().with_data_type(to.clone()),
            ))
        }
        ColumnChange::SetField { name, to } => {
            let (index, field) = existing(current, name)?;
            if field.as_ref() == to {
                return Ok(current.clone());
            }
            if let Some(role) = layout.role(name) {
                return Err(EvolutionError::LayoutColumn {
                    name: name.clone(),
                    role,
                });
            }
            if !can_widen_field(field, to) {
                return Err(EvolutionError::Unsupported(format!(
                    "cannot change column \"{name}\" from {:?} to {:?}: only \
                     lossless widenings that keep the semantic type are supported",
                    field, to
                )));
            }
            // Keep field metadata that is not part of the type marker, most
            // importantly the cross-engine `spark_comment`; the new type's
            // own keys overwrite the old values.
            let mut metadata = field.metadata().clone();
            metadata.extend(to.metadata().clone());
            let mut replacement = to.clone().with_metadata(metadata);
            replacement = replacement.with_nullable(field.is_nullable());
            Ok(replace(current, index, replacement))
        }
        ColumnChange::DropNotNull(name) => {
            let (index, field) = existing(current, name)?;
            if field.is_nullable() {
                return Ok(current.clone());
            }
            if let Some(role) = layout.role(name) {
                return Err(EvolutionError::LayoutColumn {
                    name: name.clone(),
                    role,
                });
            }
            Ok(replace(
                current,
                index,
                field.as_ref().clone().with_nullable(true),
            ))
        }
    }
}

/// Whether two column names would resolve to the same column in an engine
/// that matches names case-insensitively, so a table must not hold both.
///
/// Spark resolves names with Java `String.equalsIgnoreCase` (by default) and
/// checks duplicates with `toLowerCase(Locale.ROOT)`; both apply Unicode
/// case mappings, so `ä` and `Ä` (or `σ`, `ς` and `Σ`) collide, not only
/// ASCII letters. The names collide when either comparison says so:
///
/// * per character, equal after simple upper-casing, or after lower-casing
///   that (`equalsIgnoreCase`);
/// * equal after full lower-casing (`toLowerCase`).
///
/// Erring towards a collision only refuses a name; missing one would make
/// references ambiguous in every case-insensitive reader.
pub fn column_names_collide(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    if left.is_ascii() && right.is_ascii() {
        return left.eq_ignore_ascii_case(right);
    }
    left.to_lowercase() == right.to_lowercase() || equals_ignore_case(left, right)
}

/// Java `String.equalsIgnoreCase`, by code point.
fn equals_ignore_case(left: &str, right: &str) -> bool {
    let mut left = left.chars();
    let mut right = right.chars();
    loop {
        match (left.next(), right.next()) {
            (None, None) => return true,
            (Some(l), Some(r)) => {
                if l == r {
                    continue;
                }
                let (l, r) = (simple_upper(l), simple_upper(r));
                if l != r && simple_lower(l) != simple_lower(r) {
                    return false;
                }
            }
            _ => return false,
        }
    }
}

/// `Character.toUpperCase`: the one-character mapping, or the character
/// itself when its upper case is several characters (`ß`).
fn simple_upper(c: char) -> char {
    single(c.to_uppercase()).unwrap_or(c)
}

/// `Character.toLowerCase`, see [`simple_upper`].
fn simple_lower(c: char) -> char {
    single(c.to_lowercase()).unwrap_or(c)
}

fn single(mut mapped: impl Iterator<Item = char>) -> Option<char> {
    match (mapped.next(), mapped.next()) {
        (Some(c), None) => Some(c),
        _ => None,
    }
}

fn add_column(current: &Schema, field: &Field) -> Result<Schema, EvolutionError> {
    // Readers match columns by name, and Spark and Flink resolve them
    // case-insensitively: a column that differs only in case would be
    // ambiguous there, whatever the script (see [`column_names_collide`]).
    if let Some(existing) = current
        .fields()
        .iter()
        .find(|existing| column_names_collide(existing.name(), field.name()))
    {
        return Err(EvolutionError::DuplicateColumn {
            name: existing.name().clone(),
            same_type: existing.name() == field.name()
                && existing.data_type() == field.data_type(),
        });
    }
    if !field.is_nullable() {
        return Err(EvolutionError::Unsupported(format!(
            "cannot add NOT NULL column \"{}\": rows in existing files read the new \
             column as NULL",
            field.name()
        )));
    }
    if is_nested(field.data_type()) {
        return Err(EvolutionError::Unsupported(format!(
            "cannot add column \"{}\" of nested type {}",
            field.name(),
            field.data_type()
        )));
    }
    let mut fields: Vec<FieldRef> = current.fields().iter().cloned().collect();
    fields.push(Arc::new(field.clone()));
    Ok(Schema::new_with_metadata(
        fields,
        current.metadata().clone(),
    ))
}

fn existing<'a>(
    current: &'a Schema,
    name: &str,
) -> Result<(usize, &'a FieldRef), EvolutionError> {
    current
        .fields()
        .iter()
        .enumerate()
        .find(|(_, field)| field.name() == name)
        .ok_or_else(|| EvolutionError::UndefinedColumn(name.to_string()))
}

fn replace(current: &Schema, index: usize, field: Field) -> Schema {
    let mut fields: Vec<FieldRef> = current.fields().iter().cloned().collect();
    fields[index] = Arc::new(field);
    Schema::new_with_metadata(fields, current.metadata().clone())
}

fn is_nested(data_type: &DataType) -> bool {
    // List columns are ordinary LakeSoul columns (Arrow Java writes their
    // child field). Struct/Map/Union still need a layout every writer agrees
    // on and are not accepted by the metadata path.
    matches!(
        data_type,
        DataType::Struct(_) | DataType::Map(..) | DataType::Union(..)
    )
}

/// Whether every value of `from` is represented exactly by `to`.
pub fn can_widen(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return true;
    }
    match (from, to) {
        (DataType::Int16, DataType::Int32 | DataType::Int64)
        | (DataType::Int32, DataType::Int64)
        | (DataType::Float32, DataType::Float64) => true,
        (
            DataType::Decimal128(from_precision, from_scale),
            DataType::Decimal128(to_precision, to_scale),
        )
        | (
            DataType::Decimal128(from_precision, from_scale),
            DataType::Decimal256(to_precision, to_scale),
        )
        | (
            DataType::Decimal256(from_precision, from_scale),
            DataType::Decimal256(to_precision, to_scale),
        ) => decimal_accepts(*to_precision, *to_scale, *from_precision, *from_scale),
        _ => false,
    }
}

/// Metadata-aware widening used by `ALTER COLUMN ... TYPE` and by writers that
/// carry PostgreSQL semantic markers. Physical types must still be losslessly
/// castable; additionally, a marker (varchar length, numeric precision,
/// timestamp precision, UUID/money/array kind) may only stay the same or widen.
pub fn can_widen_field(from: &Field, to: &Field) -> bool {
    if from == to {
        return true;
    }
    let from_kind = from.metadata().get("pg.type").map(String::as_str);
    let to_kind = to.metadata().get("pg.type").map(String::as_str);
    match (from_kind, to_kind) {
        (Some(left), Some(right)) if left == right => match left {
            "numeric" => match (
                numeric_typmod_parts(from.metadata().get("pg.typmod")),
                numeric_typmod_parts(to.metadata().get("pg.typmod")),
            ) {
                (Some((fp, fs)), Some((tp, ts))) => decimal_accepts(tp, ts, fp, fs),
                (None, _) => true,
                (_, None) => false,
            },
            "varchar" | "bpchar" => {
                let from_len = char_typmod_length(from.metadata().get("pg.typmod"));
                let to_len = char_typmod_length(to.metadata().get("pg.typmod"));
                match (from_len, to_len) {
                    (None, None) => true,
                    (None, Some(_)) => false,
                    (Some(_), None) => true,
                    (Some(from), Some(to)) => to >= from,
                }
            }
            "timestamp" | "timestamptz" | "time" => {
                let from_precision =
                    time_typmod_precision(from.metadata().get("pg.typmod"));
                let to_precision = time_typmod_precision(to.metadata().get("pg.typmod"));
                to_precision >= from_precision
            }
            "uuid" | "money" | "interval" => same_type_metadata(from, to),
            _ => can_widen(from.data_type(), to.data_type()),
        },
        (None, Some("numeric")) => can_widen(from.data_type(), to.data_type()),
        (None, None) => match (from.data_type(), to.data_type()) {
            (DataType::List(from_inner), DataType::List(to_inner)) => {
                can_widen_field(from_inner, to_inner)
            }
            (DataType::LargeList(from_inner), DataType::LargeList(to_inner)) => {
                can_widen_field(from_inner, to_inner)
            }
            _ => can_widen(from.data_type(), to.data_type()),
        },
        _ => false,
    }
}

/// Compare the metadata that describes a type, ignoring presentation-only
/// keys such as a column comment. Comments are stored by every engine in
/// Arrow field metadata and must not make an otherwise unchanged type look
/// like a different one.
fn same_type_metadata(from: &Field, to: &Field) -> bool {
    let without_comment = |metadata: &std::collections::HashMap<String, String>| {
        metadata
            .iter()
            .filter(|(key, _)| key.as_str() != "spark_comment")
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<std::collections::HashMap<_, _>>()
    };
    without_comment(from.metadata()) == without_comment(to.metadata())
}

fn numeric_typmod_parts(typmod: Option<&String>) -> Option<(u8, i8)> {
    let typmod: i32 = typmod?.parse().ok()?;
    if typmod < 4 {
        return None;
    }
    let packed = typmod - 4;
    let precision = ((packed >> 16) & 0xffff) as u8;
    let mut scale = (packed & 0x7ff) as i16;
    if scale & 0x400 != 0 {
        scale -= 0x800;
    }
    Some((precision, scale as i8))
}

fn char_typmod_length(typmod: Option<&String>) -> Option<i32> {
    let typmod: i32 = typmod?.parse().ok()?;
    (typmod >= 4).then_some(typmod - 4)
}

fn time_typmod_precision(typmod: Option<&String>) -> i32 {
    typmod
        .and_then(|value| value.parse::<i32>().ok())
        .filter(|value| *value >= 0)
        .unwrap_or(6)
}

/// Whether `decimal(target_precision, target_scale)` holds every value of
/// `decimal(source_precision, source_scale)`: no fraction digit and no integer
/// digit is lost.
pub fn decimal_accepts(
    target_precision: u8,
    target_scale: i8,
    source_precision: u8,
    source_scale: i8,
) -> bool {
    target_scale >= source_scale
        && i16::from(target_precision) - i16::from(target_scale)
            >= i16::from(source_precision) - i16::from(source_scale)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("part", DataType::Int32, false),
            Field::new("qty", DataType::Int32, false),
            Field::new("price", DataType::Decimal128(10, 2), true),
            Field::new("rowKinds", DataType::Utf8, true),
        ])
    }

    fn layout() -> TableLayout {
        TableLayout::from_partitions("part;id", Some("rowKinds".to_string()))
    }

    #[test]
    fn layout_parses_range_and_hash_columns() {
        let layout = TableLayout::from_partitions("a,b;c", None);
        assert_eq!(layout.range_partitions, ["a", "b"]);
        assert_eq!(layout.primary_keys, ["c"]);
        let layout = TableLayout::from_partitions(";", None);
        assert!(layout.range_partitions.is_empty() && layout.primary_keys.is_empty());
        let layout = TableLayout::from_partitions("", None);
        assert!(layout.range_partitions.is_empty() && layout.primary_keys.is_empty());
    }

    #[test]
    fn add_appends_a_nullable_column() {
        let added = check_evolution(
            &schema(),
            &ColumnChange::Add(Field::new("note", DataType::Utf8, true)),
            &layout(),
        )
        .unwrap();
        assert_eq!(added.fields().len(), 6);
        assert_eq!(added.field(5).name(), "note");
        assert!(added.field(5).is_nullable());
    }

    #[test]
    fn add_refuses_not_null_nested_and_duplicates() {
        let error = check_evolution(
            &schema(),
            &ColumnChange::Add(Field::new("note", DataType::Utf8, false)),
            &layout(),
        )
        .unwrap_err();
        assert!(matches!(error, EvolutionError::Unsupported(_)), "{error}");

        let list = DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
        let added = check_evolution(
            &schema(),
            &ColumnChange::Add(Field::new("tags", list, true)),
            &layout(),
        )
        .unwrap();
        assert_eq!(added.field(5).name(), "tags");

        let nested =
            DataType::Struct(vec![Field::new("x", DataType::Int32, true)].into());
        let error = check_evolution(
            &schema(),
            &ColumnChange::Add(Field::new("nested", nested, true)),
            &layout(),
        )
        .unwrap_err();
        assert!(matches!(error, EvolutionError::Unsupported(_)), "{error}");

        let error = check_evolution(
            &schema(),
            &ColumnChange::Add(Field::new("qty", DataType::Int32, true)),
            &layout(),
        )
        .unwrap_err();
        assert_eq!(
            error,
            EvolutionError::DuplicateColumn {
                name: "qty".to_string(),
                same_type: true
            }
        );
        let error = check_evolution(
            &schema(),
            &ColumnChange::Add(Field::new("qty", DataType::Int64, true)),
            &layout(),
        )
        .unwrap_err();
        assert_eq!(
            error,
            EvolutionError::DuplicateColumn {
                name: "qty".to_string(),
                same_type: false
            }
        );
        // A case-only difference is ambiguous to case-insensitive engines.
        let error = check_evolution(
            &schema(),
            &ColumnChange::Add(Field::new("rowkinds", DataType::Utf8, true)),
            &layout(),
        )
        .unwrap_err();
        assert_eq!(
            error,
            EvolutionError::DuplicateColumn {
                name: "rowKinds".to_string(),
                same_type: false
            }
        );
        // So is one outside ASCII.
        let unicode = Schema::new(vec![Field::new("Ä", DataType::Int32, true)]);
        let error = check_evolution(
            &unicode,
            &ColumnChange::Add(Field::new("ä", DataType::Int32, true)),
            &TableLayout::default(),
        )
        .unwrap_err();
        assert_eq!(
            error,
            EvolutionError::DuplicateColumn {
                name: "Ä".to_string(),
                same_type: false
            }
        );
    }

    #[test]
    fn column_names_collide_like_case_insensitive_engines() {
        for (left, right) in [
            ("qty", "qty"),
            ("rowKinds", "ROWKINDS"),
            ("Ä", "ä"),
            ("straße", "STRAßE"),
            ("Σίσυφος", "σίσυφοσ"),
            ("ς", "Σ"),
            ("ς", "σ"),
            ("ǅ", "ǆ"),
            ("Ǆ", "ǅ"),
            ("К", "к"),
            ("ᾼ", "ᾳ"),
            ("İ", "i\u{307}"),
            ("K", "\u{212a}"),
        ] {
            assert!(column_names_collide(left, right), "{left} vs {right}");
            assert!(column_names_collide(right, left), "{right} vs {left}");
        }
        for (left, right) in [
            ("qty", "qtx"),
            ("a", "ä"),
            ("straße", "strasse"),
            ("ä", "äa"),
            ("x", ""),
        ] {
            assert!(!column_names_collide(left, right), "{left} vs {right}");
            assert!(!column_names_collide(right, left), "{right} vs {left}");
        }
    }

    #[test]
    fn widen_follows_the_lossless_list() {
        let widened = check_evolution(
            &schema(),
            &ColumnChange::Widen {
                name: "qty".to_string(),
                to: DataType::Int64,
            },
            &layout(),
        )
        .unwrap();
        assert_eq!(widened.field(2).data_type(), &DataType::Int64);
        assert!(!widened.field(2).is_nullable(), "nullability is kept");

        let widened = check_evolution(
            &schema(),
            &ColumnChange::Widen {
                name: "price".to_string(),
                to: DataType::Decimal128(12, 3),
            },
            &layout(),
        )
        .unwrap();
        assert_eq!(widened.field(3).data_type(), &DataType::Decimal128(12, 3));

        for to in [
            DataType::Int16,
            DataType::Utf8,
            DataType::Float64,
            DataType::Decimal128(38, 0),
        ] {
            let error = check_evolution(
                &schema(),
                &ColumnChange::Widen {
                    name: "qty".to_string(),
                    to: to.clone(),
                },
                &layout(),
            )
            .unwrap_err();
            assert!(
                matches!(error, EvolutionError::Unsupported(_)),
                "{to}: {error}"
            );
        }
        // Losing a fraction digit or an integer digit is not a widening.
        for to in [DataType::Decimal128(11, 1), DataType::Decimal128(10, 3)] {
            assert!(
                check_evolution(
                    &schema(),
                    &ColumnChange::Widen {
                        name: "price".to_string(),
                        to: to.clone(),
                    },
                    &layout(),
                )
                .is_err(),
                "{to}"
            );
        }
    }

    #[test]
    fn same_type_and_nullable_changes_are_no_ops() {
        let current = schema();
        assert_eq!(
            check_evolution(
                &current,
                &ColumnChange::Widen {
                    name: "id".to_string(),
                    to: DataType::Int64,
                },
                &layout(),
            )
            .unwrap(),
            current
        );
        assert_eq!(
            check_evolution(
                &current,
                &ColumnChange::DropNotNull("price".to_string()),
                &layout(),
            )
            .unwrap(),
            current
        );
    }

    #[test]
    fn layout_columns_cannot_change() {
        for (name, role) in [
            ("id", ColumnRole::PrimaryKey),
            ("part", ColumnRole::RangePartition),
        ] {
            let error = check_evolution(
                &schema(),
                &ColumnChange::DropNotNull(name.to_string()),
                &layout(),
            )
            .unwrap_err();
            assert_eq!(
                error,
                EvolutionError::LayoutColumn {
                    name: name.to_string(),
                    role
                }
            );
        }
        let error = check_evolution(
            &schema(),
            &ColumnChange::Widen {
                name: "id".to_string(),
                to: DataType::Decimal128(38, 0),
            },
            &layout(),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            EvolutionError::LayoutColumn {
                role: ColumnRole::PrimaryKey,
                ..
            }
        ));
        let error = check_evolution(
            &schema(),
            &ColumnChange::Widen {
                name: "rowKinds".to_string(),
                to: DataType::LargeUtf8,
            },
            &layout(),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            EvolutionError::LayoutColumn {
                role: ColumnRole::CdcChange,
                ..
            }
        ));
    }

    #[test]
    fn drop_not_null_relaxes_a_value_column() {
        let relaxed = check_evolution(
            &schema(),
            &ColumnChange::DropNotNull("qty".to_string()),
            &layout(),
        )
        .unwrap();
        assert!(relaxed.field(2).is_nullable());
    }

    #[test]
    fn unknown_columns_are_reported() {
        let error = check_evolution(
            &schema(),
            &ColumnChange::DropNotNull("missing".to_string()),
            &layout(),
        )
        .unwrap_err();
        assert_eq!(
            error,
            EvolutionError::UndefinedColumn("missing".to_string())
        );
    }

    fn pg_field(
        name: &str,
        data_type: DataType,
        kind: &str,
        typmod: Option<i32>,
    ) -> Field {
        let mut metadata = std::collections::HashMap::new();
        metadata.insert("pg.type".to_string(), kind.to_string());
        if let Some(typmod) = typmod {
            metadata.insert("pg.typmod".to_string(), typmod.to_string());
        }
        Field::new(name, data_type, true).with_metadata(metadata)
    }

    #[test]
    fn semantic_field_widening_keeps_the_declared_range() {
        // varchar(n) may only grow, and an unbounded source may not acquire a
        // bound: old values could be longer than the new limit.
        let varchar = |length: Option<i32>| {
            pg_field("v", DataType::Utf8, "varchar", length.map(|l| l + 4))
        };
        assert!(can_widen_field(&varchar(Some(5)), &varchar(Some(10))));
        assert!(can_widen_field(&varchar(Some(5)), &varchar(None)));
        assert!(!can_widen_field(&varchar(None), &varchar(Some(10))));
        assert!(!can_widen_field(&varchar(Some(10)), &varchar(Some(5))));

        // numeric(p,s) must keep every integer and fraction digit.
        let numeric = |precision: u8, scale: i8| {
            let data_type = if precision <= 38 {
                DataType::Decimal128(precision, scale)
            } else {
                DataType::Decimal256(precision, scale)
            };
            pg_field(
                "n",
                data_type,
                "numeric",
                Some(((precision as i32) << 16 | scale as u16 as i32) + 4),
            )
        };
        assert!(can_widen_field(&numeric(10, 2), &numeric(38, 2)));
        assert!(can_widen_field(&numeric(38, 2), &numeric(50, 2)));
        assert!(!can_widen_field(&numeric(50, 2), &numeric(38, 2)));
        assert!(!can_widen_field(&numeric(10, 2), &numeric(10, 1)));

        // timestamp(p) represents finer values; a coarser unit loses digits.
        let timestamp = |precision: i32| {
            let unit = match precision {
                0 => arrow_schema::TimeUnit::Second,
                3 => arrow_schema::TimeUnit::Millisecond,
                _ => arrow_schema::TimeUnit::Microsecond,
            };
            pg_field(
                "ts",
                DataType::Timestamp(unit, None),
                "timestamp",
                Some(precision),
            )
        };
        assert!(can_widen_field(&timestamp(0), &timestamp(3)));
        assert!(!can_widen_field(&timestamp(3), &timestamp(0)));

        // Dropping the semantic marker would change how the column reports
        // itself even when the physical type is unchanged.
        assert!(!can_widen_field(
            &pg_field("u", DataType::Utf8, "uuid", None),
            &Field::new("u", DataType::Utf8, true),
        ));
    }
}

// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Names for the columns a DML planner adds next to a table's own columns.

use arrow::datatypes::Schema;

/// `base`, with underscores appended until no column of `schema` has that
/// name, ignoring ASCII case.
///
/// The upsert, UPDATE and keyed DELETE planners project such a column (a
/// match marker, a row order, a CDC version, a partition tag) beside the
/// table's columns, so it must neither duplicate nor shadow one of them.
pub(crate) fn hidden_column(schema: &Schema, base: &str) -> String {
    let mut name = base.to_string();
    while schema
        .fields()
        .iter()
        .any(|field| field.name().eq_ignore_ascii_case(&name))
    {
        name.push('_');
    }
    name
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field};

    use super::*;

    fn schema(names: &[&str]) -> Schema {
        Schema::new(
            names
                .iter()
                .map(|name| Field::new(*name, DataType::Int64, true))
                .collect::<Vec<_>>(),
        )
    }

    #[test]
    fn a_free_base_is_kept() {
        assert_eq!(
            hidden_column(&schema(&["id", "val"]), "__marker"),
            "__marker"
        );
    }

    #[test]
    fn a_taken_name_gets_underscores_until_free_in_any_case() {
        let taken = schema(&["id", "__MARKER", "__marker_"]);
        assert_eq!(hidden_column(&taken, "__marker"), "__marker__");
    }
}

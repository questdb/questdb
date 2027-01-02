use std::mem::size_of;
use std::sync::Arc;

use parquet_format_safe::SchemaElement;

use crate::{
    error::Error,
    schema::{io_message::from_message, types::ParquetType, Repetition, MAX_SCHEMA_DEPTH},
};
use crate::{error::Result, schema::types::FieldInfo};

use super::column_descriptor::{ColumnDescriptor, Descriptor};

#[cfg(feature = "serde_types")]
use serde::{Deserialize, Serialize};

/// A schema descriptor. This encapsulates the top-level schemas for all the columns,
/// as well as all descriptors for all the primitive columns.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde_types", derive(Deserialize, Serialize))]
pub struct SchemaDescriptor {
    name: String,
    // The top-level schema (the "message" type).
    fields: Vec<ParquetType>,

    // All the descriptors for primitive columns in this schema, constructed from
    // `schema` in DFS order.
    leaves: Vec<ColumnDescriptor>,
}

/// Lower bound on duplicated ancestor path bytes for small files.
const MIN_DUPLICATED_PATH_BYTES: usize = 512 * 1024;
/// Upper bound on duplicated ancestor path bytes across leaf descriptors.
const MAX_DUPLICATED_PATH_BYTES: usize = 4 * 1024 * 1024;

impl SchemaDescriptor {
    /// Creates new schema descriptor from Parquet schema.
    pub fn new(name: String, fields: Vec<ParquetType>) -> Self {
        Self::try_new(name, fields).expect("Parquet schema nesting depth exceeds maximum")
    }

    /// Creates new schema descriptor from Parquet schema, failing if nesting depth
    /// exceeds [`MAX_SCHEMA_DEPTH`] or expanded ancestor path allocations exceed the limit.
    pub fn try_new(name: String, fields: Vec<ParquetType>) -> Result<Self> {
        Self::try_new_with_limit(name, fields, MAX_DUPLICATED_PATH_BYTES)
    }

    fn try_new_with_limit(
        name: String,
        fields: Vec<ParquetType>,
        max_duplicated_path_bytes: usize,
    ) -> Result<Self> {
        let mut leaves = vec![];
        let mut duplicated_path_bytes = 0usize;
        for f in &fields {
            let base_tp = Arc::new(f.clone());
            let mut path = vec![];
            build_tree(
                f,
                &base_tp,
                0,
                0,
                1,
                &mut leaves,
                &mut path,
                &mut duplicated_path_bytes,
                max_duplicated_path_bytes,
            )?;
        }

        Ok(Self {
            name,
            fields,
            leaves,
        })
    }

    /// The [`ColumnDescriptor`] (leafs) of this schema.
    ///
    /// Note that, for nested fields, this may contain more entries than the number of fields
    /// in the file - e.g. a struct field may have two columns.
    pub fn columns(&self) -> &[ColumnDescriptor] {
        &self.leaves
    }

    /// The schemas' name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The schemas' fields.
    pub fn fields(&self) -> &[ParquetType] {
        &self.fields
    }

    pub(crate) fn into_thrift(self) -> Vec<SchemaElement> {
        ParquetType::GroupType {
            field_info: FieldInfo {
                name: self.name,
                repetition: Repetition::Optional,
                id: None,
            },
            logical_type: None,
            converted_type: None,
            fields: self.fields,
        }
        .to_thrift()
    }

    fn try_from_type(type_: ParquetType, max_duplicated_path_bytes: usize) -> Result<Self> {
        match type_ {
            ParquetType::GroupType {
                field_info, fields, ..
            } => Self::try_new_with_limit(field_info.name, fields, max_duplicated_path_bytes),
            _ => Err(Error::oos("The parquet schema MUST be a group type")),
        }
    }

    pub(crate) fn try_from_thrift(elements: &[SchemaElement]) -> Result<Self> {
        let schema = ParquetType::try_from_thrift(elements)?;
        Self::try_from_type(schema, MAX_DUPLICATED_PATH_BYTES)
    }

    pub(crate) fn try_from_thrift_with_limit(
        elements: &[SchemaElement],
        max_size: usize,
    ) -> Result<Self> {
        let schema = ParquetType::try_from_thrift(elements)?;
        let limit = max_size.clamp(MIN_DUPLICATED_PATH_BYTES, MAX_DUPLICATED_PATH_BYTES);
        Self::try_from_type(schema, limit)
    }

    /// Creates a schema from
    pub fn try_from_message(message: &str) -> Result<Self> {
        let schema = from_message(message)?;
        Self::try_from_type(schema, MAX_DUPLICATED_PATH_BYTES)
    }
}

#[allow(clippy::too_many_arguments)]
fn build_tree<'a>(
    tp: &'a ParquetType,
    base_tp: &Arc<ParquetType>,
    mut max_rep_level: i16,
    mut max_def_level: i16,
    depth: usize,
    leaves: &mut Vec<ColumnDescriptor>,
    path_so_far: &mut Vec<(&'a str, bool)>,
    duplicated_path_bytes: &mut usize,
    max_duplicated_path_bytes: usize,
) -> Result<()> {
    if depth > MAX_SCHEMA_DEPTH {
        return Err(Error::oos(format!(
            "Parquet schema nesting depth exceeds maximum of {}",
            MAX_SCHEMA_DEPTH
        )));
    }
    path_so_far.push((tp.name(), false));
    match tp.get_field_info().repetition {
        Repetition::Optional => {
            max_def_level += 1;
        }
        Repetition::Repeated => {
            max_def_level += 1;
            max_rep_level += 1;
        }
        _ => {}
    }

    match tp {
        ParquetType::PrimitiveType(p) => {
            for (seg, seen) in path_so_far.iter_mut() {
                if *seen {
                    *duplicated_path_bytes = duplicated_path_bytes
                        .saturating_add(seg.len().saturating_add(size_of::<String>()));
                    if *duplicated_path_bytes > max_duplicated_path_bytes {
                        return Err(Error::oos(
                            "Parquet schema expanded path bytes exceed limit",
                        ));
                    }
                } else {
                    *seen = true;
                }
            }
            let path_in_schema = path_so_far
                .iter()
                .map(|(seg, _)| String::from(*seg))
                .collect();
            leaves.push(ColumnDescriptor::new(
                Descriptor {
                    primitive_type: p.clone(),
                    max_def_level,
                    max_rep_level,
                },
                path_in_schema,
                Arc::clone(base_tp),
            ));
        }
        ParquetType::GroupType { ref fields, .. } => {
            for f in fields {
                build_tree(
                    f,
                    base_tp,
                    max_rep_level,
                    max_def_level,
                    depth + 1,
                    leaves,
                    path_so_far,
                    duplicated_path_bytes,
                    max_duplicated_path_bytes,
                )?;
                path_so_far.pop();
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::types::PhysicalType;

    #[test]
    fn test_schema_descriptor_rejects_excessive_depth() {
        let mut node = ParquetType::try_from_primitive(
            "leaf".to_string(),
            PhysicalType::Int32,
            Repetition::Optional,
            None,
            None,
            None,
        )
        .unwrap();
        for i in 0..MAX_SCHEMA_DEPTH {
            node = ParquetType::GroupType {
                field_info: FieldInfo {
                    name: format!("g{i}"),
                    repetition: Repetition::Optional,
                    id: None,
                },
                logical_type: None,
                converted_type: None,
                fields: vec![node],
            };
        }
        // `node` has depth MAX_SCHEMA_DEPTH groups + 1 leaf = MAX_SCHEMA_DEPTH + 1
        let err = SchemaDescriptor::try_new("root".to_string(), vec![node]).unwrap_err();
        assert!(
            err.to_string().contains("nesting depth exceeds maximum"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_wide_group_shares_base_type_arc() {
        const LEAF_COUNT: usize = 5_000;
        let leaves: Vec<ParquetType> = (0..LEAF_COUNT)
            .map(|i| {
                ParquetType::try_from_primitive(
                    format!("c{i}"),
                    PhysicalType::Int64,
                    Repetition::Optional,
                    None,
                    None,
                    None,
                )
                .unwrap()
            })
            .collect();
        let wide_group = ParquetType::GroupType {
            field_info: FieldInfo {
                name: "wide".to_string(),
                repetition: Repetition::Optional,
                id: None,
            },
            logical_type: None,
            converted_type: None,
            fields: leaves,
        };
        let descr = SchemaDescriptor::try_new("root".to_string(), vec![wide_group]).unwrap();
        assert_eq!(descr.columns().len(), LEAF_COUNT);
        let first_base = &descr.columns()[0].base_type;
        for col in descr.columns() {
            assert!(Arc::ptr_eq(first_base, &col.base_type));
        }
        assert_eq!(Arc::strong_count(first_base), LEAF_COUNT);

        // Round-trip through Thrift metadata deserialization (both lazy and eager).
        let thrift_schema = descr.into_thrift();
        let thrift_meta = parquet_format_safe::FileMetaData {
            version: 2,
            schema: thrift_schema,
            num_rows: 0,
            row_groups: vec![],
            key_value_metadata: None,
            created_by: None,
            column_orders: None,
            encryption_algorithm: None,
            footer_signing_key_metadata: None,
        };
        let mut buf = Vec::new();
        {
            use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
            use parquet_format_safe::thrift::protocol::TSerializable;
            let mut prot = TCompactOutputProtocol::new(&mut buf);
            thrift_meta.write_to_out_protocol(&mut prot).unwrap();
        }
        let parsed = crate::read::deserialize_metadata_lazy(
            Arc::from(buf.into_boxed_slice()),
            64 * 1024 * 1024,
        )
        .unwrap();
        assert_eq!(parsed.schema_descr.columns().len(), LEAF_COUNT);
        let parsed_base = &parsed.schema_descr.columns()[0].base_type;
        for col in parsed.schema_descr.columns() {
            assert!(Arc::ptr_eq(parsed_base, &col.base_type));
        }
    }

    #[test]
    fn test_schema_descriptor_bounds_expanded_path_bytes() {
        let long_group_name = "g".repeat(16 * 1024);
        let leaves: Vec<ParquetType> = (0..512)
            .map(|i| {
                ParquetType::try_from_primitive(
                    format!("c{i}"),
                    PhysicalType::Int32,
                    Repetition::Optional,
                    None,
                    None,
                    None,
                )
                .unwrap()
            })
            .collect();
        let wide_group = ParquetType::GroupType {
            field_info: FieldInfo {
                name: long_group_name,
                repetition: Repetition::Optional,
                id: None,
            },
            logical_type: None,
            converted_type: None,
            fields: leaves,
        };
        let err = SchemaDescriptor::try_new("root".to_string(), vec![wide_group]).unwrap_err();
        assert!(
            err.to_string().contains("expanded path bytes exceed limit"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_schema_descriptor_allows_wide_flat_schema() {
        let fields: Vec<ParquetType> = (0..20_000)
            .map(|i| {
                ParquetType::try_from_primitive(
                    format!("column_name_{i:05}"),
                    PhysicalType::Int64,
                    Repetition::Optional,
                    None,
                    None,
                    None,
                )
                .unwrap()
            })
            .collect();
        let descr = SchemaDescriptor::try_new("root".to_string(), fields).unwrap();
        assert_eq!(descr.columns().len(), 20_000);
    }
}

use parquet_format_safe::SchemaElement;

use crate::{
    error::{Error, Result},
    schema::{types::FieldInfo, MAX_SCHEMA_DEPTH},
};

use super::super::types::ParquetType;

/// Iteratively validates schema nesting depth and child counts before building
/// the recursive [`ParquetType`] tree so deeply nested hostile files fail in
/// O(N) time and O(MAX_SCHEMA_DEPTH) stack space instead of overflowing the
/// call stack.
fn validate_thrift_schema_depth(elements: &[SchemaElement]) -> Result<()> {
    let mut stack: Vec<usize> = Vec::new();
    for element in elements {
        if stack.len() > MAX_SCHEMA_DEPTH {
            return Err(Error::oos(format!(
                "Parquet schema nesting depth exceeds maximum of {}",
                MAX_SCHEMA_DEPTH
            )));
        }
        match element.num_children {
            Some(n) if n < 0 => {
                return Err(Error::oos(format!(
                    "Negative num_children {} on SchemaElement",
                    n
                )));
            }
            Some(n) if n > 0 => {
                if stack.len() >= MAX_SCHEMA_DEPTH {
                    return Err(Error::oos(format!(
                        "Parquet schema nesting depth exceeds maximum of {}",
                        MAX_SCHEMA_DEPTH
                    )));
                }
                stack.push(n as usize);
            }
            _ => {
                while let Some(remaining) = stack.last_mut() {
                    *remaining -= 1;
                    if *remaining == 0 {
                        stack.pop();
                    } else {
                        break;
                    }
                }
            }
        }
    }
    Ok(())
}

impl ParquetType {
    /// Method to convert from Thrift.
    pub fn try_from_thrift(elements: &[SchemaElement]) -> Result<ParquetType> {
        validate_thrift_schema_depth(elements)?;
        let mut index = 0;
        let mut schema_nodes = Vec::new();
        while index < elements.len() {
            let t = from_thrift_helper(elements, index, 0)?;
            index = t.0;
            schema_nodes.push(t.1);
        }
        if schema_nodes.len() != 1 {
            return Err(Error::oos(format!(
                "Expected exactly one root node, but found {}",
                schema_nodes.len()
            )));
        }

        Ok(schema_nodes.remove(0))
    }
}

/// Constructs a new Type from the `elements`, starting at index `index`.
/// The first result is the starting index for the next Type after this one. If it is
/// equal to `elements.len()`, then this Type is the last one.
/// The second result is the result Type.
fn from_thrift_helper(
    elements: &[SchemaElement],
    index: usize,
    depth: usize,
) -> Result<(usize, ParquetType)> {
    if depth > MAX_SCHEMA_DEPTH {
        return Err(Error::oos(format!(
            "Parquet schema nesting depth exceeds maximum of {}",
            MAX_SCHEMA_DEPTH
        )));
    }
    // Whether or not the current node is root (message type).
    // There is only one message type node in the schema tree.
    let is_root_node = index == 0;

    let element = elements
        .get(index)
        .ok_or_else(|| Error::oos(format!("index {} on SchemaElement is not valid", index)))?;
    let name = element.name.clone();
    let converted_type = element.converted_type;

    let id = element.field_id;
    match element.num_children {
        // From parquet-format:
        //   The children count is used to construct the nested relationship.
        //   This field is not set when the element is a primitive type
        // Sometimes parquet-cpp sets num_children field to 0 for primitive types, so we
        // have to handle this case too.
        None | Some(0) => {
            // primitive type
            let repetition = element
                .repetition_type
                .ok_or_else(|| Error::oos("Repetition level must be defined for a primitive type"))?
                .try_into()?;
            let physical_type = element
                .type_
                .ok_or_else(|| Error::oos("Physical type must be defined for a primitive type"))?;

            let converted_type = converted_type
                .map(|converted_type| {
                    let maybe_decimal = match (element.precision, element.scale) {
                        (Some(precision), Some(scale)) => Some((precision, scale)),
                        (None, None) => None,
                        _ => {
                            return Err(Error::oos(
                                "When precision or scale are defined, both must be defined",
                            ))
                        }
                    };
                    (converted_type, maybe_decimal).try_into()
                })
                .transpose()?;

            let logical_type = element
                .logical_type
                .clone()
                .map(|x| x.try_into())
                .transpose()?;

            let tp = ParquetType::try_from_primitive(
                name,
                (physical_type, element.type_length).try_into()?,
                repetition,
                converted_type,
                logical_type,
                id,
            )?;

            Ok((index + 1, tp))
        }
        Some(n) if n < 0 => Err(Error::oos(format!(
            "Negative num_children {} on SchemaElement",
            n
        ))),
        Some(n) => {
            let mut fields = vec![];
            let mut next_index = index + 1;
            for _ in 0..n {
                let child_result = from_thrift_helper(elements, next_index, depth + 1)?;
                next_index = child_result.0;
                fields.push(child_result.1);
            }

            let tp = if is_root_node {
                ParquetType::new_root(name, fields)
            } else {
                let repetition = if let Some(repetition) = element.repetition_type {
                    repetition.try_into()?
                } else {
                    return Err(Error::oos(
                        "The repetition level of a non-root must be non-null",
                    ));
                };

                let converted_type = converted_type.map(|x| x.try_into()).transpose()?;

                let logical_type = element
                    .logical_type
                    .clone()
                    .map(|x| x.try_into())
                    .transpose()?;

                ParquetType::GroupType {
                    field_info: FieldInfo {
                        name,
                        repetition,
                        id,
                    },
                    fields,
                    converted_type,
                    logical_type,
                }
            };
            Ok((next_index, tp))
        }
    }
}

#[cfg(test)]
mod tests {
    use parquet_format_safe::{FieldRepetitionType, SchemaElement, Type};

    use super::*;

    fn build_nested_thrift_schema(group_depth: usize) -> Vec<SchemaElement> {
        let mut elements = Vec::with_capacity(group_depth + 1);
        // Root element (depth 0)
        elements.push(SchemaElement {
            type_: None,
            type_length: None,
            repetition_type: None,
            name: "root".to_string(),
            num_children: Some(1),
            converted_type: None,
            scale: None,
            precision: None,
            field_id: None,
            logical_type: None,
        });
        // Intermediate groups (depths 1..group_depth)
        for i in 1..group_depth {
            elements.push(SchemaElement {
                type_: None,
                type_length: None,
                repetition_type: Some(FieldRepetitionType::OPTIONAL),
                name: format!("g{i}"),
                num_children: Some(1),
                converted_type: None,
                scale: None,
                precision: None,
                field_id: None,
                logical_type: None,
            });
        }
        // Primitive leaf (depth = group_depth)
        elements.push(SchemaElement {
            type_: Some(Type::INT32),
            type_length: None,
            repetition_type: Some(FieldRepetitionType::OPTIONAL),
            name: "leaf".to_string(),
            num_children: None,
            converted_type: None,
            scale: None,
            precision: None,
            field_id: None,
            logical_type: None,
        });
        elements
    }

    #[test]
    fn test_thrift_schema_depth_within_limit_succeeds() {
        let elements = build_nested_thrift_schema(MAX_SCHEMA_DEPTH);
        assert!(ParquetType::try_from_thrift(&elements).is_ok());
    }

    #[test]
    fn test_thrift_schema_depth_exceeding_limit_fails_cleanly() {
        let elements = build_nested_thrift_schema(MAX_SCHEMA_DEPTH + 1);
        let err = ParquetType::try_from_thrift(&elements).unwrap_err();
        assert!(
            err.to_string().contains("nesting depth exceeds maximum"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_thrift_schema_deeply_nested_hostile_2500_levels_does_not_overflow_stack() {
        let elements = build_nested_thrift_schema(2_500);
        let err = ParquetType::try_from_thrift(&elements).unwrap_err();
        assert!(
            err.to_string().contains("nesting depth exceeds maximum"),
            "unexpected error: {err}"
        );
    }
}

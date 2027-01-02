use std::io::Write;

use parquet_format_safe::BoundaryOrder;

use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;

use crate::error::Result;

use crate::write::page::PageWriteSpec;

use super::serialize::{serialize_column_index, serialize_offset_index};

pub fn write_column_index<W: Write>(
    writer: &mut W,
    pages: &[PageWriteSpec],
    boundary_order: BoundaryOrder,
) -> Result<u64> {
    let index = serialize_column_index(pages, boundary_order)?;
    let mut protocol = TCompactOutputProtocol::new(writer);
    Ok(index.write_to_out_protocol(&mut protocol)? as u64)
}

pub fn write_offset_index<W: Write>(writer: &mut W, pages: &[PageWriteSpec]) -> Result<u64> {
    let index = serialize_offset_index(pages)?;
    let mut protocol = TCompactOutputProtocol::new(&mut *writer);
    Ok(index.write_to_out_protocol(&mut protocol)? as u64)
}

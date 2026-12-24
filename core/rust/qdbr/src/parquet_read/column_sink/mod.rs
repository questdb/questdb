use crate::parquet::error::ParquetResult;

pub mod var;

pub trait Pushable {
    fn reserve(&mut self, count: usize) -> ParquetResult<()>;
    fn push(&mut self) -> ParquetResult<()>;
    fn push_slice(&mut self, count: usize) -> ParquetResult<()>;
    fn push_null(&mut self) -> ParquetResult<()>;
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()>;
    /// Moves past `count` rows that no reader reads. A sink whose rows have a fixed size leaves
    /// them as they are, so that a sparse filter does not write, and fault in, the whole column.
    fn push_gap(&mut self, count: usize) -> ParquetResult<()> {
        self.push_nulls(count)
    }
    fn skip(&mut self, count: usize) -> ParquetResult<()>;
}

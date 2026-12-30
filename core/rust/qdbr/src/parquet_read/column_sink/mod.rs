use crate::parquet::error::ParquetResult;
use crate::parquet_read::decode::rows_at;
use crate::parquet_read::page::ValuePosition;

pub mod rows;
pub mod var;

/// Rows some of which have a value: those whose bits are set in `bits`, from bit `offset` on.
#[derive(Clone, Copy)]
pub struct SparseRows<'a> {
    pub bits: &'a [u8],
    pub offset: usize,
    pub len: usize,
    /// How many of the rows have a value.
    pub values: usize,
}

/// Values of a page that a sink pushes.
#[derive(Clone, Copy)]
pub enum Values<'a> {
    /// As many as this, from the value on that the sink reads next.
    Next(usize),
    /// Those with these numbers, which ascend. The value that the sink reads next has the number
    /// `next`, and it then stands behind the last one pushed.
    Numbers { numbers: &'a [i64], next: i64 },
}

impl Values<'_> {
    /// Takes the first `count` of them, of which there are as many.
    fn take(&mut self, count: usize) -> Self {
        match self {
            Values::Next(left) => {
                *left -= count;
                Values::Next(count)
            }
            Values::Numbers { numbers, next } => {
                let (first, others) = numbers.split_at(count);
                let taken = Values::Numbers { numbers: first, next: *next };
                *next = first.last().map_or(*next, |last| last + 1);
                *numbers = others;
                taken
            }
        }
    }

    /// How many values they are.
    pub fn count(&self) -> usize {
        match self {
            Values::Next(count) => *count,
            Values::Numbers { numbers, .. } => numbers.len(),
        }
    }
}

pub trait Pushable {
    /// Whether [`Pushable::push_sparse`] costs less than the pushes of the runs, where they are short.
    const SPREADS: bool = false;

    fn reserve(&mut self, count: usize) -> ParquetResult<()>;

    /// Makes room for `output_rows` output rows of which at most `value_rows` carry non-null
    /// values drawn from `page_rows` remaining rows of the page. Defaults to [`Self::reserve`].
    fn reserve_partial(
        &mut self,
        output_rows: usize,
        value_rows: usize,
        page_rows: usize,
    ) -> ParquetResult<()> {
        let _ = (value_rows, page_rows);
        self.reserve(output_rows)
    }
    fn push(&mut self) -> ParquetResult<()>;
    fn push_slice(&mut self, count: usize) -> ParquetResult<()>;
    fn push_null(&mut self) -> ParquetResult<()>;
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()>;
    fn skip(&mut self, count: usize) -> ParquetResult<()>;

    fn push_values(&mut self, values: Values<'_>) -> ParquetResult<()> {
        let (mut numbers, mut next) = match values {
            Values::Next(count) => return self.push_slice(count),
            Values::Numbers { numbers, next } => (numbers, next),
        };
        while let Some((&number, others)) = numbers.split_first() {
            self.skip((number - next) as usize)?;
            if others.first() != Some(&(number + 1)) {
                // a slice of one value costs a copy of any length
                self.push()?;
                (numbers, next) = (others, number + 1);
                continue;
            }
            let count = numbers
                .iter()
                .zip(number..)
                .take_while(|&(&number, follower)| number == follower)
                .count();
            self.push_slice(count)?;
            (numbers, next) = (&numbers[count..], number + count as i64);
        }
        Ok(())
    }

    /// Pushes `rows`: those that have a value with `values`, in order, and NULL for the others.
    fn push_sparse(&mut self, rows: SparseRows<'_>, mut values: Values<'_>) -> ParquetResult<()> {
        let end = rows.offset + rows.len;
        let mut pos = rows.offset;
        while pos < end {
            let (mut word, mut left) = rows_at(rows.bits, pos, end);
            pos += left;
            while left > 0 {
                let nulls = (word.trailing_zeros() as usize).min(left);
                if nulls > 0 {
                    self.push_nulls(nulls)?;
                }
                word = word.unbounded_shr(nulls as u32);
                let set = word.trailing_ones() as usize;
                if set > 0 {
                    self.push_values(values.take(set))?;
                }
                word = word.unbounded_shr(set as u32);
                left -= nulls + set;
            }
        }
        Ok(())
    }

    /// Where another decode of the values can start that wants none of the `read` values that the
    /// sink is behind: at the first value, unless passing over them takes work.
    fn position(&self, _read: usize) -> ValuePosition {
        ValuePosition::default()
    }

    /// Moves a sink that has read nothing to `at`, a position of a sink of the same values.
    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.skip(at.values)
    }
}

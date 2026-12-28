/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

//! The limit that the texts of a column have together.
//!
//! The results of `string_agg` over STRING may only take so many bytes, those of all groups
//! together. Where groups go out while others are still computed, drivers find them side by side,
//! some of them behind the last one that the query needs. So a stream over the groups adds up
//! their texts: the query fails when it needs the first one that passes the limit, however many
//! drivers there are and whichever of them is the fastest.

use crate::allocator::QdbAllocator;
use crate::kernel::agg::fail_cell;
use crate::kernel::agg::sequence::beyond_limit;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::view::View;
use crate::kernel::window::create::Call;
use crate::kernel::window::failures::Failures;
use crate::kernel::window::stream::{put, size_of_state, Batch, Step};

/// The bytes that the texts take up to each row. The first row with more than the limit fails.
pub struct TextLimit {
    ty: SqlType,
    max_bytes: i64,
    /// Where the query has the call whose results the texts are.
    position: i32,
    failures: Failures,
    allocator: QdbAllocator,
}

impl TextLimit {
    pub fn new(call: &Call, allocator: &QdbAllocator) -> KernelResult<Self> {
        let (&[ty], &[max_bytes], SqlType::LONG) = (call.args, call.params, call.result) else {
            return Err(KernelError::invalid("a limit of something else than texts"));
        };
        if !matches!(ty, SqlType::STRING | SqlType::VARCHAR) {
            return Err(KernelError::invalid("a limit of something else than texts"));
        }
        Ok(Self {
            ty,
            max_bytes,
            position: call.position,
            failures: Failures::new(allocator),
            allocator: allocator.clone(),
        })
    }

    #[cold]
    fn fail(&self, row: usize) -> KernelResult<()> {
        let mut errors = CellErrors::new(self.allocator.clone());
        let message = beyond_limit(self.max_bytes);
        fail_cell(&mut errors, 0, self.position, &message)?;
        for &error in errors.records() {
            // SAFETY: the errors outlive the call.
            unsafe { self.failures.push([row], error) }?;
        }
        Ok(())
    }
}

impl Step for TextLimit {
    fn state_size(&self) -> usize {
        size_of_state::<i64>()
    }

    unsafe fn begin(&self, state: *mut u8) {
        // SAFETY: forwarded to the caller.
        unsafe { put(state, 0i64) };
    }

    unsafe fn run(&mut self, batch: &Batch) -> KernelResult<()> {
        let texts = batch.arguments[0];
        let mut failed = None;
        let sum = |row, bytes: &mut i64| {
            // SAFETY: forwarded to the caller, here and below.
            let text: View = unsafe { texts.read(row) };
            *bytes = bytes.saturating_add(i64::try_from(text.size(self.ty)).unwrap_or(i64::MAX));
            unsafe { batch.results.write(row, *bytes) };
            if *bytes > self.max_bytes && failed.is_none() {
                failed = Some(row);
            }
            Ok(())
        };
        unsafe { batch.states.for_each(batch.rows, sum) }?;
        failed.map_or(Ok(()), |row| self.fail(row))
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        Some(&mut self.failures)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::view::Utf8;
    use crate::kernel::window::create::Family;
    use crate::kernel::window::frame::Frame;
    use crate::kernel::window::memory::Cells;
    use crate::kernel::window::stream::States;

    #[test]
    fn text_limit_saturates_near_i64_max_instead_of_wrapping() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let max_bytes = i64::MAX - 1;
        let params = [max_bytes];
        let call = Call {
            family: Family::TextLimit,
            args: &[SqlType::VARCHAR],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_partitioned: false,
            is_ignoring_nulls: false,
            params: &params,
            position: 42,
        };
        let mut step = TextLimit::new(&call, &allocator).unwrap();
        let mut state = i64::MAX - 2;
        let text = b"hello";
        let views = [View::text::<Utf8>(text, true).unwrap()];
        let mut results = [0i64];
        let arguments = [Cells::column(views.as_ptr() as u64, size_of::<View>())];
        let batch = Batch {
            rows: 1,
            states: States::One((&mut state as *mut i64) as usize),
            is_first_peer: &[],
            times: None,
            arguments: &arguments,
            results: Cells::column(results.as_mut_ptr() as u64, size_of::<i64>()),
            failed: None,
        };
        // SAFETY: `state`, `views`, and `results` hold one valid element each.
        unsafe { step.run(&batch) }.unwrap();
        assert_eq!(state, i64::MAX);
        assert_eq!(results[0], i64::MAX);
        let failures = step.failures().unwrap();
        let err = failures
            .first(0..1)
            .expect("must fail instead of wrapping negative");
        assert_eq!(err.error.position, 42);
    }

    #[test]
    fn text_limit_rejects_non_text_argument_types() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let params = [1024i64];
        for ty in [
            SqlType::LONG,
            SqlType::INT,
            SqlType::DOUBLE,
            SqlType::SYMBOL,
            SqlType::BINARY,
        ] {
            let args = [ty];
            let call = Call {
                family: Family::TextLimit,
                args: &args,
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_partitioned: false,
                is_ignoring_nulls: false,
                params: &params,
                position: 7,
            };
            assert!(
                TextLimit::new(&call, &allocator).is_err(),
                "TextLimit must reject non-text argument type {ty}"
            );
        }
        for ty in [SqlType::STRING, SqlType::VARCHAR] {
            let args = [ty];
            let call = Call {
                family: Family::TextLimit,
                args: &args,
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_partitioned: false,
                is_ignoring_nulls: false,
                params: &params,
                position: 7,
            };
            assert!(
                TextLimit::new(&call, &allocator).is_ok(),
                "TextLimit must accept text argument type {ty}"
            );
        }
    }
}

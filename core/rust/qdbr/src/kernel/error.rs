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

//! The error type of the compute kernels.
//!
//! Kernels do not reuse `ParquetError`. That type carries parquet2, arrow and
//! parquet-metadata causes and a context stack shaped for decoding files, and
//! building on it would tie every engine kernel to the parquet module. A
//! kernel fails for only three reasons: memory ran out (the allocator refused,
//! usually because the query hit its memory limit), Java handed it input that
//! breaks the call's contract, or the data of the query passed a limit of a
//! function. [`KernelError`] names exactly those, keeps
//! the allocator's diagnostic, and tells whether memory ran out, which Java's
//! `CairoException` tells in turn.

use crate::allocator::{take_last_alloc_error, AllocFailure};
use std::alloc::AllocError;
use std::backtrace::{Backtrace, BacktraceStatus};
use std::collections::TryReserveError;
use std::fmt::{Debug, Display, Formatter};
use std::sync::Arc;

/// Why a kernel call failed.
#[derive(Debug, Clone)]
pub enum KernelErrorKind {
    /// An allocation failed. Holds the allocator's diagnostic when the
    /// allocator recorded one (memory limit breach or system out of memory).
    OutOfMemory(Option<AllocFailure>),

    /// The caller broke the call's contract: a null pointer, a width out of
    /// range, a row index outside the batch, a call made in the wrong phase.
    InvalidArgument,

    /// The data of the query passed a limit of a function, such as the bytes of a
    /// text it builds. The message is the one its user reads.
    Query,

    /// No failure: the rows before the one of the error took the work of a call already. They
    /// evaluate again as a piece of their own, see
    /// [`State::evaluate_into`](crate::kernel::expr::state::State::evaluate_into).
    Cut,
}

/// A failed kernel call. Construction is cold: it happens once per failed
/// query, never per row. The box keeps a [`KernelResult`] as small as its
/// value, so that a call that succeeds returns it in registers.
#[derive(Clone)]
pub struct KernelError(Box<Failure>);

#[derive(Clone)]
struct Failure {
    kind: KernelErrorKind,
    message: String,
    /// The position in the text of the query, 0 when no part of it is to blame.
    position: i32,
    /// The row of the batch whose value is to blame, if that is known.
    row: Option<usize>,
    backtrace: Arc<Backtrace>,
}

pub type KernelResult<T> = Result<T, KernelError>;

impl KernelError {
    /// An invalid-argument error with the given message.
    #[cold]
    #[inline(never)]
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(KernelErrorKind::InvalidArgument, message.into())
    }

    /// The error of a query whose data passed a limit of a function.
    #[cold]
    #[inline(never)]
    pub fn query(message: impl Into<String>) -> Self {
        Self::new(KernelErrorKind::Query, message.into())
    }

    /// Ends a piece of a batch before `row`.
    #[cold]
    #[inline(never)]
    pub fn cut(row: usize) -> Self {
        Self(Box::new(Failure {
            kind: KernelErrorKind::Cut,
            message: "a piece takes too long".to_string(),
            position: 0,
            row: Some(row),
            // no failure, so nobody reads where it came from, and to find that out takes a lock
            // that all threads share
            backtrace: Backtrace::disabled().into(),
        }))
    }

    /// An out-of-memory error carrying the allocator's last recorded failure
    /// on this thread, if any.
    #[cold]
    #[inline(never)]
    pub fn out_of_memory() -> Self {
        Self::out_of_memory_with(take_last_alloc_error())
    }

    /// An out-of-memory error carrying an already-captured [`AllocFailure`].
    #[cold]
    #[inline(never)]
    pub(crate) fn out_of_memory_with(failure: Option<AllocFailure>) -> Self {
        let message = match &failure {
            Some(failure) => failure.to_string(),
            None => "memory allocation failed".to_string(),
        };
        Self::new(KernelErrorKind::OutOfMemory(failure), message)
    }

    fn new(kind: KernelErrorKind, message: String) -> Self {
        #[cfg(test)]
        tests::MADE.with(|made| made.set(made.get() + 1));
        Self(Box::new(Failure {
            kind,
            message,
            position: 0,
            row: None,
            backtrace: Backtrace::capture().into(),
        }))
    }

    pub fn kind(&self) -> &KernelErrorKind {
        &self.0.kind
    }

    pub fn is_out_of_memory(&self) -> bool {
        matches!(self.0.kind, KernelErrorKind::OutOfMemory(_))
    }

    pub fn is_query(&self) -> bool {
        matches!(self.0.kind, KernelErrorKind::Query)
    }

    /// Whether a piece of `rows` rows is to evaluate again up to the row of the error alone.
    pub fn cuts(&self, rows: usize) -> Option<usize> {
        self.row()
            .filter(|row| matches!(self.0.kind, KernelErrorKind::Cut) && (1..rows).contains(row))
    }

    pub fn message(&self) -> &str {
        &self.0.message
    }

    /// Prefixes the message with what the kernel was doing, for example
    /// `"could not build join key set"`.
    #[cold]
    pub fn with_context(mut self, context: &str) -> Self {
        self.0.message = format!("{context}: {}", self.0.message);
        self
    }

    /// Points at the part of the query whose computation failed.
    #[cold]
    pub fn at(mut self, position: i32) -> Self {
        self.0.position = position;
        self
    }

    pub fn position(&self) -> i32 {
        self.0.position
    }

    /// Names the row of the batch whose value is to blame. Who adds rows in another order
    /// than theirs finds the first one that fails by it.
    #[cold]
    pub fn at_row(mut self, row: usize) -> Self {
        self.0.row = Some(row);
        self
    }

    pub fn row(&self) -> Option<usize> {
        self.0.row
    }

    pub fn backtrace(&self) -> &Backtrace {
        &self.0.backtrace
    }
}

impl Display for KernelError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.message)
    }
}

impl Debug for KernelError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        writeln!(
            f,
            "KernelError\n    Kind: {:?}\n    Message: {}",
            self.0.kind, self.0.message
        )?;
        if self.0.backtrace.status() == BacktraceStatus::Captured {
            writeln!(f, "    Backtrace:\n{}", self.0.backtrace)?;
        }
        Ok(())
    }
}

impl std::error::Error for KernelError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.0.kind {
            KernelErrorKind::OutOfMemory(Some(failure)) => Some(failure),
            _ => None,
        }
    }
}

impl From<AllocError> for KernelError {
    fn from(_: AllocError) -> Self {
        Self::out_of_memory()
    }
}

impl From<TryReserveError> for KernelError {
    fn from(_: TryReserveError) -> Self {
        Self::out_of_memory()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::allocator::{AcVec, TestAllocatorState};
    use std::cell::Cell;

    thread_local! {
        pub(super) static MADE: Cell<usize> = const { Cell::new(0) };
    }

    /// The errors that this thread made, those that nobody returned too: each takes a backtrace,
    /// and with it a lock of the process, so a call that succeeds makes none.
    pub(crate) fn errors_made() -> usize {
        MADE.get()
    }

    #[test]
    fn the_end_of_a_piece_is_no_error() {
        let before = errors_made();
        let cut = KernelError::cut(3);
        assert!(matches!(cut.kind(), KernelErrorKind::Cut));
        assert_eq!((cut.row(), errors_made()), (Some(3), before));
        KernelError::invalid("bad");
        assert_eq!(errors_made(), before + 1);
    }

    #[test]
    fn invalid_argument_keeps_message_and_kind() {
        let err = KernelError::invalid("bad width [width=65]").with_context("join key set");
        assert!(!err.is_out_of_memory());
        assert!(matches!(err.kind(), KernelErrorKind::InvalidArgument));
        assert_eq!(err.to_string(), "join key set: bad width [width=65]");
        assert_eq!(
            (err.position(), err.at(7).with_context("sort").position()),
            (0, 7)
        );
        let err = KernelError::invalid("bad width");
        assert!(std::error::Error::source(&err).is_none());
    }

    #[test]
    fn debug_format_names_kind_and_message() {
        let err = KernelError::invalid("bad");
        let text = format!("{err:?}");
        assert!(
            text.starts_with("KernelError\n    Kind: InvalidArgument\n    Message: bad\n"),
            "{text}"
        );
    }

    #[test]
    fn out_of_memory_carries_allocator_failure() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(1024);
        let mut v: AcVec<u8> = AcVec::new_in(tas.allocator());
        let err: KernelError = v.reserve(4096).unwrap_err().into();
        assert!(err.is_out_of_memory());
        assert!(
            err.message().starts_with("query memory limit exceeded [workload=QUERY, queryId=0, scope=query, limit=1024, used=0, size=4096, memoryTag="),
            "{}",
            err.message()
        );
        assert!(std::error::Error::source(&err).is_some());
        assert_eq!(tas.tracker_used(), 0);
    }

    #[test]
    fn out_of_memory_without_diagnostic() {
        let _ = take_last_alloc_error();
        let err: KernelError = AllocError.into();
        assert!(err.is_out_of_memory());
        assert!(matches!(err.kind(), KernelErrorKind::OutOfMemory(None)));
        assert_eq!(err.message(), "memory allocation failed");
    }
}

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
//! kernel fails for only two reasons: memory ran out (the allocator refused,
//! usually because the query hit its memory limit), or Java handed it input
//! that breaks the call's contract. [`KernelError`] names exactly those, keeps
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

    /// An out-of-memory error carrying the allocator's last recorded failure
    /// on this thread, if any.
    #[cold]
    #[inline(never)]
    pub fn out_of_memory() -> Self {
        let failure = take_last_alloc_error();
        let message = match &failure {
            Some(failure) => failure.to_string(),
            None => "memory allocation failed".to_string(),
        };
        Self::new(KernelErrorKind::OutOfMemory(failure), message)
    }

    fn new(kind: KernelErrorKind, message: String) -> Self {
        Self(Box::new(Failure {
            kind,
            message,
            backtrace: Backtrace::capture().into(),
        }))
    }

    pub fn kind(&self) -> &KernelErrorKind {
        &self.0.kind
    }

    pub fn is_out_of_memory(&self) -> bool {
        matches!(self.0.kind, KernelErrorKind::OutOfMemory(_))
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
mod tests {
    use super::*;
    use crate::allocator::{AcVec, TestAllocatorState};

    #[test]
    fn invalid_argument_keeps_message_and_kind() {
        let err = KernelError::invalid("bad width [width=65]").with_context("join key set");
        assert!(!err.is_out_of_memory());
        assert!(matches!(err.kind(), KernelErrorKind::InvalidArgument));
        assert_eq!(err.to_string(), "join key set: bad width [width=65]");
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
            err.message()
                .starts_with("query memory limit exceeded when allocating 4096"),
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

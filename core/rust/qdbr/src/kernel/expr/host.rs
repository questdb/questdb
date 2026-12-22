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

//! What a kernel reaches besides its operands: the random sequence of the
//! execution, and the host.
//!
//! The host is the server the engine runs in. A few functions exist for what
//! they do to it, such as cancelling a query or printing the stacks of its
//! threads: they act on objects of Java, so no kernel can compute them. A
//! program calls the host for these alone, with the operation `HOST`, whose
//! last immediate is the number the lowering gave the function. The engine
//! evaluates the operands and everything around the call; the host receives
//! the operands of the rows that the call evaluates on, in order, and returns
//! the column of their results, once per batch. See [`HostCall`] for the
//! contract, and `ops/host.rs` for the kernel.

use crate::kernel::error::KernelResult;
use crate::kernel::expr::random::Rnd;
use std::cell::Cell;
use std::mem::size_of;

/// What the kernels of an evaluation share. A part that is absent is one
/// nothing in the program needs.
#[derive(Copy, Clone)]
pub struct Services<'a> {
    pub random: Option<&'a Cell<Rnd>>,
    pub host: Option<&'a dyn Host>,
    /// The row of the host's batch that row 0 of the evaluation is.
    pub first_row: usize,
}

impl Services<'_> {
    pub const NONE: Self = Self { random: None, host: None, first_row: 0 };
}

/// The server the engine runs in.
pub trait Host {
    /// Computes the results of `call`, as its fields say.
    fn call(&self, call: &mut HostCall) -> KernelResult<()>;
}

/// The call of a function of the host for the rows of a batch that evaluate
/// it, as Java reads it.
///
/// The host computes the results one after another, as many as it can: the
/// first that throws ends the call, as it ends the query when Java evaluates
/// row by row.
///
/// Either side writes its columns as it does everywhere else: the engine an
/// operand as an output of an evaluation, and the host the results as a column
/// of a batch.
#[repr(C)]
#[derive(Debug, Default)]
pub struct HostCall {
    /// The number of the function.
    pub function: i32,
    /// The number of results to compute, at least one.
    pub count: i32,
    /// The address of the rows of the batch the call evaluates on, `count`
    /// INTs in ascending order.
    pub rows: u64,
    /// The address of the [`OutputDesc`](crate::kernel::expr::output::OutputDesc)
    /// of each operand, which has `count` values, or 1 that every row shares.
    pub args: u64,
    /// The address of the [`ColumnDesc`](crate::kernel::expr::input::ColumnDesc)
    /// the host fills in, whose row `i` is result `i`. Its values stay as they
    /// are until the function's next call.
    pub results: u64,
    /// The host sets the number of results it computed, `count` unless the
    /// next one threw.
    pub computed: i64,
    /// What the host makes of the exception, which the error of the cell hands
    /// back to it.
    pub error: i64,
}

/// The size Java reads for each [`HostCall`].
pub const HOST_CALL_SIZE: usize = size_of::<HostCall>();

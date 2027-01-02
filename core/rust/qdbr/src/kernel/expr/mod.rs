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

//! The expression engine of the batch query engine.
//!
//! Java lowers a bound SQL expression into a [`program::Program`]: a flat
//! list of typed instructions that form one tree per output (a root). Rust
//! evaluates the program over the rows of a batch, column at a time, and
//! writes each root into an output column in the layout Java's `ColumnView`
//! reads. The design note `griffin/batch/rust-expressions.md` describes the
//! whole engine; this module follows the kernel contract of
//! [`crate::kernel`].
//!
//! # Evaluation
//!
//! [`eval`] walks each tree with an explicit stack, so a deep expression
//! cannot overflow the thread's stack. Every instruction evaluates over a
//! selection of the batch's rows:
//!
//! - CASE, AND, OR and the other operations that choose between their
//!   operands narrow the selection of each operand to the rows that read it,
//!   as Java's per-row kernels do. A vector holds a value only at the rows
//!   of the selection it was computed for; no reader looks at the others.
//! - A kernel computes the rows of its selection, so its cost follows the
//!   rows that read it. A kernel that cannot fail computes every row of the
//!   batch when its selection covers most of them, which costs less than
//!   picking them out, and gathers the rows of a sparse selection.
//! - A kernel that can fail computes only the rows of its selection, so a
//!   row whose value no reader needs never raises an error.
//!
//! The program assigns each instruction a place for its values: the output of a root, or
//! a register, which other instructions share as soon as no one reads the values, see
//! [`registers`]. What holds for an execution computes once for each.
//!
//! A batch whose values between the columns and the outputs would take more than
//! their share of memory evaluates in pieces, see [`pieces`]. The outputs own
//! what they hold, see [`output`], and the state the rest.
//!
//! # Vector code
//!
//! Kernels are explicit vector code over `std::simd`: a formula maps vectors
//! of [`ops::kernels::LANES`] operands to a vector of results, with masks
//! and selects for NULL, and the loops around it load, gather, scatter and
//! store whole vectors. The state picks the instruction set of the CPU once
//! ([`crate::kernel::simd::Tier`]), and every loop runs compiled for it:
//! AVX-512 or AVX2 on x86-64, NEON on AArch64. Only formulas with no vector
//! instructions, such as integer division and the `StrictMath` functions,
//! compute lane by lane inside the vector loop. The selections, the merges
//! of CASE and COALESCE, and AND and OR are vector code too, see [`rows`].
//!
//! A failing cell does not stop the batch. The kernel records the row and
//! the error's kind and arguments, see [`errors`]; the row's value becomes
//! the type's NULL; nothing else evaluates on that row; and Java turns the
//! record into the exception its own kernel raises for it.
//!
//! # Symbols
//!
//! A SYMBOL is a key into a dictionary, see [`symbols`]. What depends on one
//! SYMBOL column and nothing else that changes from row to row computes once
//! per key, whatever its operations are, and a row then reads the value of its
//! key, see [`keyed`].
//!
//! # Exactness
//!
//! Every operation reproduces Java's functions bit for bit: values,
//! NULL handling, wrapping, the floating-point tolerance, and which operand a
//! row reads first, since that decides which error a row raises. The
//! differences are listed in `griffin/batch/rust-expressions.md`. The Java
//! tests evaluate every operation both ways and compare the results.

mod adaptive;
pub mod arena;
pub mod array;
pub mod cse;
mod draws;
pub mod errors;
pub mod eval;
pub mod filter;
pub mod input;
pub mod keyed;
pub(crate) mod ops;
pub mod order;
pub mod output;
pub mod pieces;
pub mod prepared;
pub mod program;
pub mod random;
mod registers;
pub mod registry;
pub mod rows;
pub mod services;
pub mod slots;
pub mod state;
pub mod symbols;
pub mod types;
pub mod vector;
pub mod view;

pub(in crate::kernel) use ops::equal_bytes;

#[cfg(feature = "jni-exports")]
mod ffi;

#[cfg(test)]
pub(crate) mod tests;

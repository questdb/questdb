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

//! The output columns of an evaluation, as Java publishes them.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::Failures;
use crate::kernel::expr::input::layout;
use crate::kernel::expr::types::{null_bytes, SqlType};
use crate::kernel::expr::vector::Vector;
use std::mem::size_of;

/// One output column, which Java publishes as a `ColumnView` of `layout`
/// over the addresses, mapped as the identity when `rows` is the batch's
/// and as a constant when it is 1 for a batch of more rows.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct OutputDesc {
    pub layout: i32,
    /// The rows of values: the batch's, or 1 for a value every row shares.
    pub rows: i32,
    pub data: u64,
    pub data_size: u64,
    pub aux: u64,
    pub aux_size: u64,
}

/// The size Java reads for each [`OutputDesc`].
pub const OUTPUT_DESC_SIZE: usize = size_of::<OutputDesc>();

/// Completes the output of the root whose value `vector` holds: writes the
/// type's NULL at each row of the root that failed, and describes the
/// values.
pub fn complete(
    vector: &mut Vector,
    ty: SqlType,
    rows: usize,
    failures: &mut Failures,
) -> KernelResult<OutputDesc> {
    let width = vector.width();
    if failures.has_root_failures() {
        let null = null_bytes(ty)
            .ok_or_else(|| KernelError::invalid(format!("{ty} has no NULL value")))?;
        let null = &null[..width];
        vector.materialize(rows)?;
        let bytes = vector.dense_bytes(rows)?;
        for row in failures.root_rows() {
            let at = row * width;
            if let Some(slot) = bytes.get_mut(at..at + width) {
                slot.copy_from_slice(null);
            }
        }
    }
    let values = vector.bytes();
    Ok(OutputDesc {
        layout: layout::FIXED,
        rows: vector.rows() as i32,
        data: values.as_ptr() as u64,
        data_size: values.len() as u64,
        aux: 0,
        aux_size: 0,
    })
}

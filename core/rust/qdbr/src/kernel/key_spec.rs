/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! The key columns of an input whose rows a kernel brings together by key.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_columns::{KeyPart, KeyReader, KeyShape, SymbolKeys};
use crate::kernel::row_store::RowLayout;
use crate::kernel::simd::Tier;

/// What every row has in place of a key without columns.
static NO_KEY: u8 = 0;

/// A key where NULL equals NULL. All rows have the same one when it has no columns.
pub struct KeySpec {
    pub shape: KeyShape,
    /// The columns of a batch.
    pub columns: AcVec<u32>,
    /// The rows that hold keys, see [`KeyShape::layout`].
    pub layout: RowLayout,
    /// The field indexes of the key columns in `layout`: `0..columns.len()`.
    pub fields: AcVec<u32>,
}

impl KeySpec {
    /// `columns` has the place of each key column in a batch, and its type.
    pub fn new(columns: &[(u32, SqlType)], allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut parts = AcVec::with_capacity_in(columns.len().max(1), allocator.clone())?;
        let mut own = AcVec::with_capacity_in(columns.len(), allocator.clone())?;
        for &(column, ty) in columns {
            if ty.vector_width().is_none() {
                return Err(KernelError::invalid(format!("no key is a {ty}")));
            }
            parts.push(KeyPart { ty, is_null_equal: true })?;
            own.push(column)?;
        }
        if columns.is_empty() {
            parts.push(KeyPart { ty: SqlType::BYTE, is_null_equal: true })?;
        }
        let shape = KeyShape::of(parts)?;
        let mut fields = AcVec::with_capacity_in(columns.len(), allocator.clone())?;
        fields.extend(0..columns.len() as u32)?;
        Ok(Self {
            layout: shape.layout(allocator)?,
            shape,
            columns: own,
            fields,
        })
    }

    /// Reads the keys of the `rows` rows of a batch, see [`KeyReader::read`].
    ///
    /// # Safety
    /// As for [`KeyReader::read`].
    pub unsafe fn read(
        &self,
        reader: &mut KeyReader,
        columns: &[ColumnDesc],
        rows: usize,
        tier: Tier,
    ) -> KernelResult<Option<CellError>> {
        let no_key = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::BYTE.code(),
            data: &raw const NO_KEY as u64,
            data_size: 1,
            ..ColumnDesc::default()
        };
        let (columns, own) = match &*self.columns {
            [] => (&[no_key][..], &[0][..]),
            own => (columns, own),
        };
        // SAFETY: forwarded to the caller, and without an index and a step every row reads
        // the byte of `no_key`.
        unsafe { reader.read(&self.shape, columns, own, rows, SymbolKeys::Own, tier) }
    }
}

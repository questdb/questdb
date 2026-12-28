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

//! What a join is, as its plan knows it: the columns, the keys and the kind.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::SqlType;
use crate::kernel::join::fold::Fold;
use crate::kernel::key_columns::{has_same_key, KeyForm, KeyPart, KeyShape};
use crate::kernel::row_store::RowLayout;

/// A column of the key of a join.
#[derive(Copy, Clone, Debug)]
pub struct KeyColumn {
    pub ty: SqlType,
    /// The column of a build batch.
    pub build: u32,
    /// The column of a probing batch.
    pub probe: u32,
    /// Whether NULL equals NULL, else it equals nothing.
    pub is_null_equal: bool,
}

/// What a join returns, in terms of the side that probes and the side the table
/// holds: the planner builds the table from either input.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum JoinKind {
    /// The pairs of matching rows, and with `keeps_probe` each probing row that
    /// matches none, and with `keeps_build` each such build row: INNER with neither,
    /// LEFT and RIGHT with one of them, FULL with both.
    Pairs {
        keeps_probe: bool,
        keeps_build: bool,
    },
    /// The probing rows that match a build row.
    Semi,
    /// The probing rows that match none.
    Anti,
    /// The build rows that match a probing row, read from the table once every probe
    /// ended.
    BuildSemi,
    /// The build rows that match none, read as those of `BuildSemi`.
    BuildAnti,
}

impl JoinKind {
    pub const INNER: Self = Self::Pairs { keeps_probe: false, keeps_build: false };

    /// Whether a probe marks the build rows it matches.
    pub fn marks_build(self) -> bool {
        self.keeps_build() || matches!(self, Self::BuildSemi | Self::BuildAnti)
    }

    /// Whether the join returns a probing row that matches no build row, as well as pairs.
    pub(super) fn keeps_probe(self) -> bool {
        matches!(self, Self::Pairs { keeps_probe: true, .. })
    }

    /// Whether it returns such a build row, as well as pairs.
    pub(super) fn keeps_build(self) -> bool {
        matches!(self, Self::Pairs { keeps_build: true, .. })
    }

    /// Whether the join returns nothing once the build side turns out empty.
    pub fn ends_without_build(self) -> bool {
        !self.keeps_probe() && !matches!(self, Self::Anti)
    }
}

/// How an outer join decides which rows without a match it returns.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum Extension {
    /// Every kept row that matches no row of the other side.
    #[default]
    ByKeys,
    /// The kept rows whose keys are all NULL, and with which no row of the other
    /// side passes the residual, whatever its key. The keys are equalities that a
    /// later INNER join implies, and the residual is the whole ON clause, so that join
    /// drops every other row. The inputs cannot come partitioned, because such a row
    /// meets all rows of the other side.
    ByResidual(ResidualReads),
}

/// The sides whose columns a residual reads. One that reads a single side takes the
/// same value for a row on every evaluation, so one pair decides for all.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ResidualReads {
    Both,
    Probe,
    Build,
}

/// A column of the pairs that a residual reads.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PairColumn {
    /// A column of the probing batch.
    Probe(u32),
    /// A value that the table keeps, by its index in [`SpecParts::stored`].
    Build(u32),
}

/// The build columns that a join returns by the number of their row, if it can.
#[derive(Copy, Clone)]
pub struct Deferred<'a> {
    /// The columns, by their index in [`SpecParts::stored`].
    pub columns: &'a [u32],
    /// Whether rows have numbers where the keys lie near each other too. A key tells its row
    /// there as fast as a number does, so a reader that wants the key alone has no use for it.
    pub numbers_near_keys: bool,
}

/// What makes a [`JoinSpec`].
#[derive(Copy, Clone)]
pub struct SpecParts<'a> {
    pub kind: JoinKind,
    pub keys: &'a [KeyColumn],
    /// The columns of a build batch that the residual or the output reads.
    pub stored: &'a [(u32, SqlType)],
    /// The build columns of the output, by their index in `stored`.
    pub output: &'a [u32],
    /// For a join that returns pairs, whether its output has the number of the build row behind
    /// the build columns, an INT. It comes with more of these, which nobody reads who has the
    /// number: when [`Build::row_numbers`] tells that the rows have numbers they are absent,
    /// and otherwise the number is.
    ///
    /// [`Build::row_numbers`]: crate::kernel::join::Build::row_numbers
    pub deferred: Option<Deferred<'a>>,
    /// The columns of the residual's program, or `None` without a residual.
    pub residual: Option<&'a [PairColumn]>,
    pub extension: Extension,
    /// Whether the output of a join that returns pairs ends with a BOOLEAN column that
    /// tells whether the row holds a build row.
    pub is_marked: bool,
    /// Whether the join returns nothing but how many rows it would. The table then
    /// keeps one row per key.
    pub is_counting: bool,
    /// The build column of a residual that only compares it with an expression of the
    /// probing side, by `<`, `<=`, `>`, `>=` or `<>`, by its index in `stored`, for a SEMI
    /// or ANTI join. The table then keeps the few rows per key that decide, see
    /// [`Fold`](crate::kernel::join::fold::Fold).
    pub extremes: Option<u32>,
}

/// Which build rows a probe reads, once it knows that the table has their key.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum RowUse {
    All,
    /// Those of a key that has several, to return as many.
    Repeated,
    None,
}

/// The unlinked row size from which pure output payload columns stay in a separate row buffer
/// linked by an 8-byte address in the hash table entry, keeping build/split/lay/probe compact.
const LINKED_ROW_BYTES: usize = 128;
/// Minimum payload bytes moved out of entry rows so the 8-byte link saves meaningful memory/copy.
const MIN_LINKED_PAYLOAD_BYTES: usize = 32;

/// Where a stored build column lies: inline in the hash table entry row, or in the linked payload
/// row pointed at by [`LinkedValues::link`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum StoredField {
    Inline(u32),
    Linked(u32),
}

/// Pure output payload columns stored out-of-line for wide build rows.
pub(super) struct LinkedValues {
    /// Layout of payload rows in [`Collected::values`](super::collect::Collected::values).
    pub layout: RowLayout,
    /// Byte offset of the 8-byte payload address (`u64`) inside each entry row.
    pub link: usize,
    /// Build batch `(column, SqlType)` for each field of `layout`, in order.
    pub own: AcVec<(u32, SqlType)>,
}

/// A join as its plan knows it, which every execution shares.
pub struct JoinSpec {
    pub(super) kind: JoinKind,
    pub(super) keys: KeyShape,
    /// The key columns of a build batch, and of a probing one.
    pub(super) build_keys: AcVec<u32>,
    pub(super) probe_keys: AcVec<u32>,
    /// The values of an entry row: the key columns, the inline stored columns, then the mark,
    /// the count, and (for wide rows) the 8-byte payload link.
    pub(super) layout: RowLayout,
    /// The columns of a build batch stored inline behind the key columns.
    pub(super) own: AcVec<(u32, SqlType)>,
    /// Out-of-line payload columns for wide builds, or `None` when every stored column is inline.
    pub(super) values: Option<LinkedValues>,
    /// The location of each of [`SpecParts::stored`].
    stored: AcVec<StoredField>,
    /// The values of the output, by their location in `layout` or `values`.
    pub(super) output: AcVec<StoredField>,
    pub(super) deferred: Option<AcVec<StoredField>>,
    pub(super) numbers_near_keys: bool,
    /// The columns of the residual, those of the build side by their index in `layout` (always inline).
    pub(super) residual: Option<AcVec<PairColumn>>,
    pub(super) extension: Extension,
    pub(super) is_marked: bool,
    /// Where a row has its mark, a byte that is not 0 once a probe matched the row.
    pub(super) mark: Option<usize>,
    /// Where a row has the number of build rows it stands for, a u64.
    pub(super) count: Option<usize>,
    /// Which rows of a key the table keeps, or `None` for all.
    pub(super) fold: Option<Fold>,
    pub(super) uses: RowUse,
}

/// The location of the stored column `index`, where `stored` has those of all.
fn field_of(stored: &[StoredField], index: u32) -> KernelResult<StoredField> {
    stored
        .get(index as usize)
        .copied()
        .ok_or_else(|| KernelError::invalid(format!("a join stores no build column {index}")))
}

/// As [`field_of`], for each of `columns`.
fn fields_of(
    stored: &[StoredField],
    columns: &[u32],
    allocator: &QdbAllocator,
) -> KernelResult<AcVec<StoredField>> {
    let mut fields = AcVec::with_capacity_in(columns.len(), allocator.clone())?;
    for &index in columns {
        fields.push(field_of(stored, index)?)?;
    }
    Ok(fields)
}

impl JoinSpec {
    pub fn new(parts: SpecParts, allocator: &QdbAllocator) -> KernelResult<Self> {
        Self::build(parts, true, allocator)
    }

    /// Creates a join specification that keeps every stored column inline in the table layout,
    /// required by callers that inspect or reorder build rows directly (such as [`crate::kernel::time`]).
    pub fn new_inline(parts: SpecParts, allocator: &QdbAllocator) -> KernelResult<Self> {
        Self::build(parts, false, allocator)
    }

    /// Whether `other` describes the same join layout, keys, and stored columns so a probe or
    /// reader created from `self` can safely read a build created from `other`.
    pub(super) fn is_compatible_with(&self, other: &Self) -> bool {
        let same_fields = |a: &RowLayout, b: &RowLayout| {
            a.stride() == b.stride()
                && a.fields().len() == b.fields().len()
                && a.fields()
                    .iter()
                    .zip(b.fields())
                    .all(|(x, y)| x.ty == y.ty && x.offset == y.offset && x.width == y.width)
        };
        let same_values = match (&self.values, &other.values) {
            (None, None) => true,
            (Some(a), Some(b)) => {
                a.link == b.link && same_fields(&a.layout, &b.layout) && a.own[..] == b.own[..]
            }
            _ => false,
        };
        self.kind == other.kind
            && self.extension == other.extension
            && self.is_marked == other.is_marked
            && self.mark == other.mark
            && self.count == other.count
            && self.uses == other.uses
            && self.keys.form() == other.keys.form()
            && self.keys.columns().len() == other.keys.columns().len()
            && self
                .keys
                .columns()
                .iter()
                .zip(other.keys.columns())
                .all(|(a, b)| a.ty == b.ty && a.is_null_equal == b.is_null_equal)
            && self.output[..] == other.output[..]
            && self.deferred.as_deref() == other.deferred.as_deref()
            && self.fold == other.fold
            && self.residual.as_deref() == other.residual.as_deref()
            && self.own[..] == other.own[..]
            && same_fields(&self.layout, &other.layout)
            && same_values
    }

    fn build(parts: SpecParts, allow_linked: bool, allocator: &QdbAllocator) -> KernelResult<Self> {
        let SpecParts { kind, stored, residual, extension, is_counting, .. } = parts;
        let mut key_parts = AcVec::with_capacity_in(parts.keys.len(), allocator.clone())?;
        let mut build_keys = AcVec::with_capacity_in(parts.keys.len(), allocator.clone())?;
        let mut probe_keys = AcVec::with_capacity_in(parts.keys.len(), allocator.clone())?;
        for &KeyColumn { ty, build, probe, is_null_equal } in parts.keys {
            key_parts.push(KeyPart { ty, is_null_equal })?;
            build_keys.push(build)?;
            probe_keys.push(probe)?;
        }
        let keys = KeyShape::of(key_parts)?;
        let invalid = |what: &str| Err(KernelError::invalid(format!("a join {what}")));
        let has_output = parts.deferred.is_some() || !parts.output.is_empty();
        if is_counting && (residual.is_some() || parts.is_marked || has_output) {
            return invalid("that counts its rows reads none");
        }
        if parts.deferred.is_some() && !matches!(kind, JoinKind::Pairs { .. }) {
            return invalid("whose output has build rows by number returns pairs");
        }
        if is_counting && !matches!(kind, JoinKind::Pairs { .. }) {
            return invalid("that counts its rows returns pairs");
        }
        if extension != Extension::ByKeys {
            if residual.is_none() || !matches!(kind, JoinKind::Pairs { .. }) {
                return invalid("without a residual extends its rows by keys");
            }
            if parts.keys.iter().any(|key| !key.is_null_equal) {
                return invalid("that extends its rows by the residual pairs NULL keys");
            }
        }
        let mut types = AcVec::new_in(allocator.clone());
        for (at, key) in parts.keys.iter().enumerate() {
            types.push((key.ty, keys.offset(at)))?;
        }
        // Columns read by a residual or extreme-folding must stay inline in the hash table entry.
        let mut is_inline_only = AcVec::with_capacity_in(stored.len(), allocator.clone())?;
        is_inline_only.resize(stored.len(), false)?;
        if let Some(columns) = residual {
            for &column in columns {
                if let PairColumn::Build(index) = column {
                    if let Some(flag) = is_inline_only.get_mut(index as usize) {
                        *flag = true;
                    }
                }
            }
        }
        if let Some(index) = parts.extremes {
            if let Some(flag) = is_inline_only.get_mut(index as usize) {
                *flag = true;
            }
        }
        // Estimate full unlinked row width and pure-payload width to decide whether to link.
        let mut unlinked_bytes = keys.form().width()
            + usize::from(kind.marks_build())
            + if is_counting { size_of::<u64>() } else { 0 };
        if keys.form() == KeyForm::Hash {
            for key in parts.keys {
                unlinked_bytes += key.ty.vector_width().unwrap_or(16);
            }
        }
        let mut payload_bytes = 0usize;
        for (idx, &(column, ty)) in stored.iter().enumerate() {
            let is_key = parts
                .keys
                .iter()
                .any(|key| key.build == column && key.ty == ty);
            if !is_key {
                let width = ty.vector_width().unwrap_or(16);
                unlinked_bytes += width;
                if !is_inline_only[idx] {
                    payload_bytes += width;
                }
            }
        }
        let is_linked = allow_linked
            && unlinked_bytes >= LINKED_ROW_BYTES
            && payload_bytes >= MIN_LINKED_PAYLOAD_BYTES;

        // a stored key column is the value of the key
        let mut own = AcVec::new_in(allocator.clone());
        let mut payload_own = AcVec::new_in(allocator.clone());
        let mut payload_types = AcVec::new_in(allocator.clone());
        let mut fields = AcVec::with_capacity_in(stored.len(), allocator.clone())?;
        for (idx, &(column, ty)) in stored.iter().enumerate() {
            let key = parts
                .keys
                .iter()
                .position(|key| key.build == column && key.ty == ty);
            fields.push(match key {
                Some(key) => StoredField::Inline(key as u32),
                None if is_linked && !is_inline_only[idx] => {
                    payload_own.push((column, ty))?;
                    payload_types.push((ty, None))?;
                    StoredField::Linked(payload_types.len() as u32 - 1)
                }
                None => {
                    own.push((column, ty))?;
                    types.push((ty, None))?;
                    StoredField::Inline(types.len() as u32 - 1)
                }
            })?;
        }
        let mut add = |ty: SqlType, is_added: bool| -> KernelResult<Option<usize>> {
            if !is_added {
                return Ok(None);
            }
            types.push((ty, None))?;
            Ok(Some(types.len() - 1))
        };
        let mark = add(SqlType::BOOLEAN, kind.marks_build())?;
        let count = add(SqlType::LONG, is_counting)?;
        let link = add(SqlType::LONG, !payload_types.is_empty())?;
        let layout = RowLayout::new(keys.form().width(), types.iter().copied(), allocator)?;
        let offset = |index: Option<usize>| -> KernelResult<Option<usize>> {
            index
                .map(|index| layout.field(index).map(|field| field.offset))
                .transpose()
        };
        let (mark, count, link) = (offset(mark)?, offset(count)?, offset(link)?);
        let values = match link {
            Some(link) => Some(LinkedValues {
                layout: RowLayout::new(0, payload_types.iter().copied(), allocator)?,
                link,
                own: payload_own,
            }),
            None => None,
        };
        let field = |index: u32| field_of(&fields, index);
        let inline_field = |index: u32| -> KernelResult<u32> {
            match field(index)? {
                StoredField::Inline(at) => Ok(at),
                StoredField::Linked(_) => Err(KernelError::invalid(
                    "a residual or fold reads a linked column",
                )),
            }
        };
        let is_filter = matches!(kind, JoinKind::Semi | JoinKind::Anti);
        let fold = match (parts.extremes, count) {
            (Some(_), _) if !is_filter || residual.is_none() => {
                return invalid("by the extremes of a column tests pairs and returns none");
            }
            (Some(index), _) => {
                let field = layout.field(inline_field(index)? as usize)?;
                Some(Fold::extremes(field.offset, field.ty)?)
            }
            (None, Some(count)) => Some(Fold::Sum(count)),
            (None, None) => (is_filter && residual.is_none()).then_some(Fold::First),
        };
        // the numbers of rows alone, for a reader that has as much of near keys, are worth no table
        let needs_rows =
            |deferred: Deferred| deferred.numbers_near_keys || !deferred.columns.is_empty();
        let reads_rows = !parts.output.is_empty() || parts.deferred.is_some_and(needs_rows);
        if is_filter && reads_rows {
            return invalid("that filters its rows returns no build columns");
        }
        let uses = if residual.is_some() || mark.is_some() || reads_rows {
            RowUse::All
        } else if is_filter {
            RowUse::None
        } else {
            RowUse::Repeated
        };
        let list = |columns: &[u32]| fields_of(&fields, columns, allocator);
        let output = list(parts.output)?;
        let deferred = parts.deferred.map(|deferred| list(deferred.columns));
        let deferred = deferred.transpose()?;
        let residual = match residual {
            None => None,
            Some(columns) => {
                let mut own = AcVec::with_capacity_in(columns.len(), allocator.clone())?;
                for &column in columns {
                    own.push(match column {
                        PairColumn::Probe(_) => column,
                        PairColumn::Build(index) => PairColumn::Build(inline_field(index)?),
                    })?;
                }
                Some(own)
            }
        };
        Ok(Self {
            kind,
            keys,
            build_keys,
            probe_keys,
            layout,
            own,
            values,
            stored: fields,
            output,
            deferred,
            numbers_near_keys: parts
                .deferred
                .is_some_and(|deferred| deferred.numbers_near_keys),
            residual,
            extension,
            is_marked: parts.is_marked,
            mark,
            count,
            fold,
            uses,
        })
    }

    pub fn is_counting(&self) -> bool {
        self.count.is_some()
    }

    /// Whether wide pure-output payload columns are stored out-of-line behind a link.
    #[cfg(test)]
    pub(super) fn is_linked(&self) -> bool {
        self.values.is_some()
    }

    /// Stride of linked payload rows, or 0 when every stored column lies inline.
    pub(super) fn values_stride(&self) -> usize {
        self.values.as_ref().map_or(0, |v| v.layout.stride())
    }

    /// Type of a stored field (inline or linked).
    pub(super) fn field_type(&self, field: StoredField) -> KernelResult<SqlType> {
        match field {
            StoredField::Inline(at) => Ok(self.layout.field(at as usize)?.ty),
            StoredField::Linked(at) => {
                let values = self
                    .values
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("a join has no linked values"))?;
                Ok(values.layout.field(at as usize)?.ty)
            }
        }
    }

    /// The locations of `columns`, indexes in [`SpecParts::stored`].
    pub(super) fn fields_of(
        &self,
        columns: &[u32],
        allocator: &QdbAllocator,
    ) -> KernelResult<AcVec<StoredField>> {
        fields_of(&self.stored, columns, allocator)
    }

    /// Whether the rows of a table at `a` and `b`, whose words are equal, have equal keys.
    ///
    /// # Safety
    /// The rows have this layout, and their texts are readable.
    #[inline(always)]
    pub(super) unsafe fn has_same_key(&self, a: u64, b: u64) -> KernelResult<bool> {
        if self.keys.form() != KeyForm::Hash {
            return Ok(true);
        }
        // SAFETY: forwarded to the caller.
        unsafe { has_same_key(&self.keys, &self.layout, a as *const u8, b as *const u8) }
    }

    /// Whether a build row whose key equals none is kept: the join returns it, or a row that
    /// meets every build row may pass the residual with it.
    pub(super) fn keeps_unequal_build(&self) -> bool {
        self.kind.keeps_build()
            || self.kind == JoinKind::BuildAnti
            || self.extension != Extension::ByKeys
    }
}

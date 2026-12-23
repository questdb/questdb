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

//! The values an execution gives a program: bind variables, and whatever else
//! Java computes once when the execution opens, such as the current time, a
//! table's symbol keys or the values of an uncorrelated subquery.
//!
//! A program reads them by slot. An instruction declares what its slot holds:
//! `BIND` one value of the instruction's type, `BIND_LIST` a list of them. The
//! instructions that read one slot declare the same. A state holds its own
//! copy of every value, in a [`Vector`], so the memory Java passes may go as
//! soon as the call returns, and values of any type and size take the same
//! path as the values of an instruction.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::Failures;
use crate::kernel::expr::input::{self, ColumnDesc};
use crate::kernel::expr::program::Program;
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::services::Services;
use crate::kernel::expr::types::{null_bytes, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::simd::Tier;

/// What the instructions of a program that read a slot expect in it.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub struct SlotType {
    pub ty: SqlType,
    /// Whether the slot holds a list of values, rather than one.
    pub is_list: bool,
}

/// The values of the slots of a program, for one state.
pub struct Slots {
    /// The instruction set that reads the columns of lists.
    tier: Tier,
    slots: AcVec<Slot>,
    /// Receives the errors of the columns that lists load, which have none.
    failures: Failures,
}

struct Slot {
    /// `None` for a slot that no instruction reads.
    declared: Option<SlotType>,
    values: Vector,
    has_value: bool,
}

impl Slots {
    /// The slots of `program`, which take the memory of their values from
    /// `allocator`.
    pub fn new(program: &Program, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        let declared = program.slots();
        let mut slots = AcVec::with_capacity_in(declared.len(), program.allocator().clone())?;
        for &declared in declared {
            let width = declared
                .and_then(|slot| slot.ty.vector_width())
                .unwrap_or(1);
            slots.push(Slot {
                declared,
                values: Vector::new(width, allocator.clone()),
                has_value: false,
            })?;
        }
        Ok(Self {
            tier,
            slots,
            failures: Failures::new(allocator.clone()),
        })
    }

    /// Frees the values, and takes the memory of the next ones from `allocator`.
    pub fn renew(&mut self, allocator: &QdbAllocator) {
        for slot in self.slots.iter_mut() {
            slot.values = Vector::new(slot.values.width(), allocator.clone());
            slot.has_value = false;
        }
        self.failures = Failures::new(allocator.clone());
    }

    /// Sets the value of `slot`: the little-endian bytes of a fixed-width
    /// type, the units of a VARCHAR or a STRING, the bytes of a BINARY, the
    /// data entry of an ARRAY, or `None` for NULL. A slot whose ARRAY type does
    /// not know its dimensions takes the value's type code first, a LONG.
    pub fn set(&mut self, slot: u32, value: Option<&[u8]>) -> KernelResult<()> {
        let (ty, values) = self.receive(slot, false)?;
        let null = null_bytes(ty)
            .ok_or_else(|| KernelError::invalid(format!("{ty} has no NULL value")))?;
        let width = values.width();
        match value {
            None => values.set_scalar_bytes(&null[..width])?,
            Some(value) if ty.is_variable() => {
                let (views, arena) = values.views(1)?;
                let value = View::of_bytes(ty, value)?;
                // SAFETY: the view is of `value`, which the caller lends.
                views[0] = unsafe { value.copy_to(ty, arena) }?;
                values.share_first()?;
            }
            Some(value) if value.len() == width => values.set_scalar_bytes(value)?,
            Some(value) => {
                return Err(KernelError::invalid(format!(
                    "slot {slot} holds a {ty} of {width} bytes, not {}",
                    value.len()
                )))
            }
        }
        self.finish(slot)
    }

    /// Sets the values of the list in `slot`: the first `count` rows of the
    /// column `desc`, in any layout a batch's column of the slot's type has.
    ///
    /// # Safety
    /// As for [`input::load`], for the call.
    pub unsafe fn set_list(
        &mut self,
        slot: u32,
        desc: &ColumnDesc,
        count: usize,
    ) -> KernelResult<()> {
        if desc.error_count > 0 {
            return Err(KernelError::invalid(format!(
                "the list of slot {slot} holds {} errors",
                desc.error_count
            )));
        }
        // checks the slot, and empties its arena
        self.receive(slot, true)?;
        let Self { tier, slots, failures } = self;
        let Some(Slot { declared: Some(SlotType { ty, .. }), values, .. }) =
            slots.get_mut(slot as usize)
        else {
            return Err(no_slot(slot));
        };
        let mut cx = Cx {
            tier: *tier,
            rows: count,
            sel: Sel::All(count),
            failures,
            ty: *ty,
            imms: &[],
            services: Services::NONE,
        };
        // SAFETY: forwarded to the caller.
        unsafe { input::load(desc, slot, &mut cx, values) }?;
        // the column may be constant, or lend its memory
        values.materialize(count)?;
        if ty.is_variable() {
            let (views, arena) = values.views(count)?;
            for view in views {
                // SAFETY: `load` just wrote a view for every row.
                *view = unsafe { view.copy_to(*ty, arena) }?;
            }
        }
        self.finish(slot)
    }

    /// The value, or the list of values, of `slot`.
    pub fn get(&self, slot: u32) -> KernelResult<&Vector> {
        match self.slots.get(slot as usize) {
            Some(Slot { has_value: true, values, .. }) => Ok(values),
            Some(_) => Err(KernelError::invalid(format!(
                "slot {slot} has received no value"
            ))),
            None => Err(no_slot(slot)),
        }
    }

    /// The type and the vector of `slot`, which receives a list of values, or
    /// one.
    fn receive(&mut self, slot: u32, is_list: bool) -> KernelResult<(SqlType, &mut Vector)> {
        match self.slots.get_mut(slot as usize) {
            Some(Slot { declared: Some(declared), values, has_value }) => {
                if declared.is_list != is_list {
                    return Err(KernelError::invalid(if is_list {
                        format!("slot {slot} holds one {}, not a list", declared.ty)
                    } else {
                        format!("slot {slot} holds a list of {}, not one", declared.ty)
                    }));
                }
                *has_value = false;
                values.begin();
                Ok((declared.ty, values))
            }
            _ => Err(no_slot(slot)),
        }
    }

    fn finish(&mut self, slot: u32) -> KernelResult<()> {
        let slot = self
            .slots
            .get_mut(slot as usize)
            .ok_or_else(|| no_slot(slot))?;
        slot.has_value = true;
        Ok(())
    }
}

#[cold]
#[inline(never)]
fn no_slot(slot: u32) -> KernelError {
    KernelError::invalid(format!("the program reads no slot {slot}"))
}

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

//! The states of the drivers of an operator, each made when its driver first needs it: few rows,
//! which one driver takes alone, do not pay for the other ones.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use std::cell::UnsafeCell;

pub struct PerDriver<T> {
    slots: AcVec<UnsafeCell<Option<Box<T, QdbAllocator>>>>,
}

impl<T> PerDriver<T> {
    pub fn new(drivers: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut slots = AcVec::with_capacity_in(drivers, allocator.clone())?;
        for _ in 0..drivers {
            slots.push(UnsafeCell::new(None))?;
        }
        Ok(Self { slots })
    }

    /// The number of drivers, with a state or without.
    pub fn drivers(&self) -> usize {
        self.slots.len()
    }

    /// The state of the driver, if it has one.
    ///
    /// # Safety
    /// No other call uses the driver.
    #[allow(clippy::mut_from_ref)]
    pub unsafe fn get(&self, driver: usize) -> KernelResult<Option<&mut T>> {
        // SAFETY: forwarded to the caller.
        Ok(unsafe { self.slot(driver) }?.as_deref_mut())
    }

    /// The state of the driver, which `make` makes if it has none.
    ///
    /// # Safety
    /// As for [`PerDriver::get`].
    #[allow(clippy::mut_from_ref)]
    pub unsafe fn get_or_make(
        &self,
        driver: usize,
        make: impl FnOnce() -> KernelResult<T>,
    ) -> KernelResult<&mut T> {
        // SAFETY: forwarded to the caller.
        let slot = unsafe { self.slot(driver) }?;
        // the slots of all drivers share a cache line, which a call must not write
        if slot.is_none() {
            *slot = Some(Box::try_new_in(make()?, self.slots.allocator().clone())?);
        }
        slot.as_deref_mut()
            .ok_or_else(|| KernelError::invalid("a driver without a state"))
    }

    /// The states that are there, each with the number of its driver.
    pub fn iter_mut(&mut self) -> impl Iterator<Item = (usize, &mut T)> {
        let slots = self.slots.iter_mut().enumerate();
        slots.filter_map(|(driver, slot)| Some((driver, slot.get_mut().as_deref_mut()?)))
    }

    /// Drops every state for which `keep` returns false.
    pub fn retain(&mut self, mut keep: impl FnMut(&T) -> bool) {
        for slot in self.slots.iter_mut() {
            let slot = slot.get_mut();
            if slot.as_deref().is_some_and(|state| !keep(state)) {
                *slot = None;
            }
        }
    }

    /// Drops every state whose driver index is not selected by `keep`.
    pub fn retain_by_index(&mut self, mut keep: impl FnMut(usize) -> bool) {
        for (driver, slot) in self.slots.iter_mut().enumerate() {
            if !keep(driver) {
                *slot.get_mut() = None;
            }
        }
    }

    /// The states that are there.
    ///
    /// # Safety
    /// No call changes one while the caller has them.
    pub unsafe fn iter(&self) -> impl Iterator<Item = &T> + Clone {
        // SAFETY: forwarded to the caller.
        let slots = self.slots.iter().map(|slot| unsafe { &*slot.get() });
        slots.filter_map(|slot| slot.as_deref())
    }

    /// # Safety
    /// As for [`PerDriver::get`].
    #[allow(clippy::mut_from_ref)]
    unsafe fn slot(&self, driver: usize) -> KernelResult<&mut Option<Box<T, QdbAllocator>>> {
        let slot = self.slots.get(driver).ok_or_else(|| {
            KernelError::invalid(format!("driver {driver} of {}", self.slots.len()))
        })?;
        // SAFETY: forwarded to the caller.
        Ok(unsafe { &mut *slot.get() })
    }
}

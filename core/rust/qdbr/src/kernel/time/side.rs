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

//! The right side of a join by time as Java holds it: its rows by key and time, and for a
//! WINDOW JOIN the aggregates of blocks of them.

use crate::allocator::QdbAllocator;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::time::right::{Right, RightDriver, RightSpec, Rows};
use crate::kernel::time::window::blocks::Blocks;
use crate::kernel::time::window::summary::{BlockDriver, Summary};
use crate::kernel::time::window::WindowSpec;
use std::sync::Arc;

/// The state of one driver of a right side.
pub struct SideDriver {
    pub right: RightDriver,
    summary: Option<BlockDriver>,
}

impl SideDriver {
    /// The driver `number` of the execution, which count from 0, for the specifications of
    /// its side, see [`Side::new`].
    pub fn new(
        spec: &Arc<RightSpec, QdbAllocator>,
        window: Option<&WindowSpec>,
        number: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if window.is_some() && !spec.has_all_times() {
            return Err(KernelError::invalid(
                "WINDOW JOIN requires a right side that keeps all timestamps",
            ));
        }
        let summary = window.map(|window| BlockDriver::new(window, allocator));
        Ok(Self {
            right: RightDriver::new(Arc::clone(spec), number, allocator)?,
            summary: summary.transpose()?,
        })
    }

    /// Resets the driver for another execution of `side`, freeing `excess` bytes or all it can.
    pub fn renew(&mut self, side: &mut Side, excess: &mut Excess) {
        self.right.renew(&mut side.right, excess);
        self.summary.renew(excess);
    }
}

/// The right side of a join in one execution. The calls are those of [`Right`].
pub struct Side {
    pub right: Right,
    summary: Option<Summary>,
}

impl Side {
    /// See [`Right::new`]. `window` is there for a WINDOW JOIN.
    pub fn new(
        spec: &Arc<RightSpec, QdbAllocator>,
        window: Option<&Arc<WindowSpec, QdbAllocator>>,
        expected_rows: u64,
        drivers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if window.is_some() && !spec.has_all_times() {
            return Err(KernelError::invalid(
                "WINDOW JOIN requires a right side that keeps all timestamps",
            ));
        }
        Ok(Self {
            right: Right::new(Arc::clone(spec), expected_rows, drivers, allocator)?,
            summary: window.map(|window| Summary::new(Arc::clone(window), allocator)),
        })
    }

    /// Resets the side for another execution, freeing `excess` bytes or all it can.
    pub fn renew(
        &mut self,
        expected_rows: u64,
        drivers: usize,
        excess: &mut Excess,
    ) -> KernelResult<()> {
        if let Some(summary) = &mut self.summary {
            summary.renew(excess);
        }
        self.right.renew(expected_rows, drivers, excess)
    }

    /// See [`Right::next_round`]. The last round adds the blocks up.
    ///
    /// # Safety
    /// As for [`Right::next_round`].
    pub unsafe fn next_round(&self, symbols: &[u64]) -> KernelResult<usize> {
        // SAFETY: forwarded to the caller.
        let tasks = unsafe { self.right.next_round(symbols) }?;
        match &self.summary {
            Some(summary) if tasks == 0 => summary.next_round(&self.right.rows()?.positions()?),
            _ => Ok(tasks),
        }
    }

    /// See [`Right::merge`].
    pub fn merge(&self, driver: &mut SideDriver, task: usize) -> KernelResult<()> {
        if !self.right.is_ready() {
            return self.right.merge(&mut driver.right, task);
        }
        match (&self.summary, &mut driver.summary) {
            (Some(summary), Some(driver)) => {
                summary.merge(&self.right.rows()?.positions()?, driver, task)
            }
            _ => Err(KernelError::invalid("a task of a right side that is ready")),
        }
    }

    /// The rows, once every round ended.
    pub fn rows(&self) -> KernelResult<Rows<'_>> {
        self.right.rows()
    }

    /// The aggregates of blocks of rows, if some key has enough rows for them.
    pub fn blocks(&self) -> KernelResult<Option<&Blocks>> {
        let summary = self.summary.as_ref();
        summary.map_or(Ok(None), |summary| summary.blocks())
    }
}

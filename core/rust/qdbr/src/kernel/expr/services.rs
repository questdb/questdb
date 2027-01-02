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
//! execution, the count of the work of an evaluation, the names of characters, and the
//! dictionary a cast to SYMBOL shares.

use crate::allocator::QdbAllocator;
use crate::kernel::dictionary::Dictionary;
use crate::kernel::expr::ops::regex::syntax::Names;
use crate::kernel::expr::pieces::MAX_EFFORT;
use crate::kernel::expr::random::Rnd;
use std::cell::Cell;
use std::sync::Arc;

/// What the kernels of an evaluation share. A part that is absent is one
/// nothing in the program needs.
#[derive(Copy, Clone)]
pub struct Services<'a> {
    pub random: Option<&'a Cell<Rnd>>,
    /// The steps that the kernels of a call took whose rows take a time that nobody knows
    /// before, see [`MAX_EFFORT`](crate::kernel::expr::pieces::MAX_EFFORT).
    pub effort: Option<&'a Cell<u64>>,
    /// The characters that Java named for the patterns of the state.
    pub names: Option<&'a Names>,
    /// While an execution opens, the dictionary that the kernel being opened
    /// shares with those of the other states.
    pub dictionary: Option<&'a Arc<Dictionary, QdbAllocator>>,
}

impl Services<'_> {
    pub const NONE: Self = Self {
        random: None,
        effort: None,
        names: None,
        dictionary: None,
    };

    /// Counts `steps` steps.
    pub fn spend(&self, steps: u64) {
        if let Some(effort) = self.effort {
            effort.set(effort.get().saturating_add(steps));
        }
    }

    /// The steps counted so far.
    pub fn effort(&self) -> u64 {
        self.effort.map_or(0, Cell::get)
    }

    /// Whether the steps are as many as a call is to take.
    pub fn is_spent(&self) -> bool {
        self.effort() >= MAX_EFFORT
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spend_saturates_instead_of_overflowing() {
        let effort = Cell::new(u64::MAX - 5);
        let services = Services { effort: Some(&effort), ..Services::NONE };
        services.spend(10);
        assert_eq!(services.effort(), u64::MAX);
        assert!(services.is_spent());
    }
}

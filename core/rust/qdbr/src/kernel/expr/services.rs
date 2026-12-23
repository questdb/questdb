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
//! execution, and the names of characters.

use crate::kernel::expr::ops::regex::syntax::Names;
use crate::kernel::expr::random::Rnd;
use std::cell::Cell;

/// What the kernels of an evaluation share. A part that is absent is one
/// nothing in the program needs.
#[derive(Copy, Clone)]
pub struct Services<'a> {
    pub random: Option<&'a Cell<Rnd>>,
    /// The characters that Java named for the patterns of the state.
    pub names: Option<&'a Names>,
}

impl Services<'_> {
    pub const NONE: Self = Self { random: None, names: None };
}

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

//! What a call of a kernel that works through its input piece by piece left.

/// What a call left, with the number that the C ABI returns for it.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[repr(i64)]
pub enum Progress {
    /// The batch or the part is done: begin another one. There may be output.
    NeedsInput = 0,
    /// There is output, and more to do: call again.
    HasOutput = 1,
    /// The work of a call is bounded, and this one gave no output: call again.
    NotDone = 2,
    /// The caller evaluates an expression that the kernel cannot, and passes the result on
    /// before it calls again.
    Evaluate = 3,
    /// A cell failed. The kernel tells which, and the batch is done.
    Failed = 4,
    /// No further input changes the result: the input ends here. There may be output.
    DoneEarly = 5,
}

impl Progress {
    pub fn code(self) -> i64 {
        self as i64
    }
}

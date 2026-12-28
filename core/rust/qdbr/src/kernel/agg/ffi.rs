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

//! Aggregate function code lookup for the batch engine; `NativeAggregates.java` binds it.

use crate::kernel::agg::create::Function;
use crate::kernel::boundary::{call, slice_at};
use crate::kernel::held::size;

const CONTEXT: &str = "could not aggregate";

/// The code of the function whose name in SQL are the `length` bytes at `name`, or -1.
#[no_mangle]
extern "C" fn qdb_aggregate_function(name: *const u8, length: i64) -> i64 {
    // SAFETY: Java passes the bytes of the name.
    let find = || unsafe {
        let name = slice_at(name, size(length, "name size")?, "name")?;
        let function = std::str::from_utf8(name).ok().and_then(Function::of_name);
        Ok(function.map_or(-1, |function| function as i64))
    };
    call(CONTEXT, find)
}

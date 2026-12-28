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

package io.questdb.griffin.batch.kernel;

import java.lang.invoke.MethodHandle;

/**
 * What Java writes of the pages of the frames of a scan, for a Rust operator that reads the rows of the scan by their ids,
 * see {@code qdbr/src/kernel/row_store/pages.rs}. Each list has a long for each column of the first frame, then those of
 * the second, and so on; the address of a page is 0 where the column is NULL in the frame.
 */
public final class NativeTablePages {
    // the addresses of the pages of the entries, for the columns of values that vary in size, and their sizes
    public static final int AUX_OFFSET = 16;
    public static final int AUX_SIZES_OFFSET = 24;
    // the address of the columns that the operator returns, see NativeColumns.COLUMN_SIZE, and their number
    public static final int COLUMNS_OFFSET = 48;
    public static final int COLUMN_COUNT_OFFSET = 56;
    public static final int DATA_OFFSET = 0;
    public static final int DATA_SIZES_OFFSET = 8;
    public static final int DESC_SIZE = 64;
    public static final int FRAME_COUNT_OFFSET = 32;
    // the columns of a frame
    public static final int STRIDE_OFFSET = 40;
    private static final MethodHandle SIZE_OF_DESC = NativeCalls.bindGetter("qdb_table_pages_desc_size");

    private NativeTablePages() {
    }

    /**
     * The size of a description as Rust lays it out, which {@link #DESC_SIZE} must equal.
     */
    public static long descSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_DESC.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}

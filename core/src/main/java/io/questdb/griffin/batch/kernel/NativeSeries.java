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

import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * Writes the rows of a series of numbers at equal distances, see {@code qdbr/src/kernel/series.rs}.
 */
public final class NativeSeries {
    private static final MethodHandle FILL = NativeCalls.bind("qdb_series_fill", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);

    private NativeSeries() {
    }

    /**
     * Writes {@code rows} longs to {@code address}: {@code first}, then each number {@code step} after the one before it,
     * which may wrap.
     */
    public static void fill(long first, long step, long rows, long address) {
        try {
            NativeCalls.check((long) FILL.invokeExact(first, step, rows, address));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}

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

import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * The DISTINCT of the Rust engine, see {@code qdbr/src/kernel/group/distinct.rs}, whose address one thread uses: it selects
 * the first row of each key as it reads the rows, up to a limit.
 */
public final class NativeDistinct {
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_distinct_create", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_distinct_destroy", null, JAVA_LONG);
    private static final MethodHandle FAILURE = NativeCalls.bindGetter("qdb_distinct_failure", JAVA_LONG);
    private static final MethodHandle PUSH = NativeCalls.bind("qdb_distinct_push", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG);

    private NativeDistinct() {
    }

    /**
     * {@code keys}: the {@link NativeColumns#putColumn columns} of a key, which the call reads; {@code limit}: how many keys
     * the result has at most.
     */
    public static long create(long keys, int keyCount, long limit, long allocator) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(keys, keyCount, limit, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroy(long distinct) {
        try {
            DESTROY.invokeExact(distinct);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the error of a key that the last {@link #push} met before the limit, see
     * {@link NativeExpressions#cellError}, or 0.
     */
    public static long failure(long distinct) {
        try {
            return NativeCalls.check((long) FAILURE.invokeExact(distinct));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the numbers of the rows with new keys, each an INT, to {@code selected}, which has room for all rows, and
     * returns how many there are.
     */
    public static long push(long distinct, long columns, int columnCount, long rowCount, long selected) {
        try {
            return NativeCalls.check((long) PUSH.invokeExact(distinct, columns, columnCount, rowCount, selected));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}

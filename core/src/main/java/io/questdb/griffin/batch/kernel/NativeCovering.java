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
 * Reads of the values that a covering index has beside the rows of its keys, see {@code qdbr/src/kernel/covering}. A
 * caller names some values that lie side by side, and gets them where its batch wants them.
 */
public final class NativeCovering {
    public static final int TEXT_BINARY = 2;
    public static final int TEXT_STRING = 1;
    public static final int TEXT_VARCHAR = 0;
    private static final MethodHandle COPY_TEXTS = NativeCalls.bind("qdb_covering_copy_texts", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG,
            JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle READ = NativeCalls.bind("qdb_covering_read", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG,
            JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);

    private NativeCovering() {
    }

    /**
     * Appends {@code count} texts to a column, in reverse when {@code isBackward}, and returns the bytes that its data has
     * then. The offsets of the texts, of {@code offsetSize} bytes, or 0 for NULLs, start at {@code offsets} and count from
     * {@code bytes}, where {@code byteCount} bytes are. The entries of the rows begin at {@code entries}; the data at
     * {@code data} has {@code dataSize} bytes and room for {@code dataRoom}: 8 for each row, and the bytes of the texts.
     */
    public static long copyTexts(int kind, long offsets, int offsetSize, int count, long bytes, long byteCount, boolean isBackward,
                                 long entries, long data, long dataSize, long dataRoom) {
        try {
            return NativeCalls.check((long) COPY_TEXTS.invokeExact((long) kind, offsets, (long) offsetSize, (long) count, bytes, byteCount,
                    isBackward ? 1L : 0L, entries, data, dataSize, dataRoom));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes {@code count} values of {@code valueSize} bytes, from place {@code first} on of the block at {@code block},
     * to {@code output}, in reverse when {@code isBackward}. {@code blockSize}: the bytes from the start of the block to the
     * end of its file. {@code isPacked}: see {@link io.questdb.cairo.idx.CoveredValues#isPacked}.
     */
    public static void read(long block, long blockSize, boolean isPacked, int valueSize, boolean isFloat, int first, int count, boolean isBackward, long output) {
        try {
            NativeCalls.check((long) READ.invokeExact(block, blockSize, !isPacked ? 0L : isFloat ? 2L : 1L, (long) valueSize, (long) first,
                    (long) count, isBackward ? 1L : 0L, output));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}

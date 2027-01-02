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

package io.questdb.griffin.batch.kernel;

import io.questdb.std.Unsafe;

import java.lang.invoke.MethodHandle;

import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * The rows of a batch whose values come from elsewhere, see {@code qdbr/src/kernel/row_store/fetch.rs}. The caller adds them by
 * their ids, see {@link io.questdb.std.Rows}, and has their pages read, see {@link #readPages}, where these are all there.
 * Otherwise it begins the batch, which lists the rows of each frame once, in their order there, takes them, reads them, and
 * has each value go where the batch wants it, see {@link #read}. The next rows it adds are those of another batch.
 */
public final class NativeRowFetch {
    private static final MethodHandle ADD = NativeCalls.bind("qdb_row_fetch_add", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final int ALLOCATED_OFFSET = 24;
    private static final MethodHandle BEGIN = NativeCalls.bind("qdb_row_fetch_begin", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_row_fetch_create", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_row_fetch_destroy", null, JAVA_LONG);
    private static final int FIRST_FRAME_OFFSET = 32;
    private static final int FRAMES_OFFSET = 0;
    private static final int FRAME_COUNT_OFFSET = 8;
    private static final int FRAME_FIRST_OFFSET = 8;
    private static final int FRAME_OFFSET = 0;
    private static final int FRAME_ROWS_OFFSET = 16;
    private static final int FRAME_SIZE = 24;
    private static final int IDS_OFFSET = 16;
    private static final int ID_SIZE = 16;
    private static final int LAST_FRAME_OFFSET = 40;
    private static final MethodHandle READ = NativeCalls.bind("qdb_row_fetch_read", JAVA_LONG,
            JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle READ_PAGES = NativeCalls.bind("qdb_row_fetch_read_pages", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW = NativeCalls.bind("qdb_row_fetch_renew", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle TAKE = NativeCalls.bind("qdb_row_fetch_take", JAVA_LONG,
            JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);

    private NativeRowFetch() {
    }

    /**
     * Adds the rows whose ids are the first {@code count} values of the column described at {@code ids}, of layout
     * {@link NativeExpressions#COLUMN_LAYOUT_ROW_ID}, behind those that the batch has.
     */
    public static void add(long fetch, long ids, int count) {
        try {
            NativeCalls.check((long) ADD.invokeExact(fetch, ids, (long) count));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The bytes of memory that the fetch holds for the ids and the places of its rows.
     */
    public static long allocatedBytes(long fetch) {
        return Unsafe.getLong(fetch + ALLOCATED_OFFSET);
    }

    /**
     * Finds the frames of the rows added, and lists their rows, each once: the places of those of a frame follow each other.
     */
    public static void begin(long fetch) {
        try {
            NativeCalls.check((long) BEGIN.invokeExact(fetch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes a fetch, which takes its memory from {@code allocator}. {@code isAppending}: it adds its columns to batches that
     * have others for the same rows, and otherwise begins them. {@code hasIds}: it adds one more column, a LONG with the ids of
     * the rows plus {@code idOffset}.
     */
    public static long create(long allocator, boolean isAppending, boolean hasIds, long idOffset) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(allocator, isAppending ? 1L : 0L, hasIds ? 1L : 0L, idOffset));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroy(long fetch) {
        try {
            DESTROY.invokeExact(fetch);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The first of the frames that the rows added lie in, before {@link #begin} lists these.
     */
    public static int firstFrame(long fetch) {
        return (int) Unsafe.getLong(fetch + FIRST_FRAME_OFFSET);
    }

    /**
     * The frame of the {@code index}-th list of rows, which ascend from one list to the next.
     */
    public static int frame(long fetch, int index) {
        return (int) Unsafe.getLong(frameAddress(fetch, index) + FRAME_OFFSET);
    }

    public static int frameCount(long fetch) {
        return (int) Unsafe.getLong(fetch + FRAME_COUNT_OFFSET);
    }

    /**
     * The place of the first row of the {@code index}-th list.
     */
    public static int frameFirst(long fetch, int index) {
        return (int) Unsafe.getLong(frameAddress(fetch, index) + FRAME_FIRST_OFFSET);
    }

    /**
     * The number of the rows of the {@code index}-th list.
     */
    public static int frameRows(long fetch, int index) {
        return (int) Unsafe.getLong(frameAddress(fetch, index) + FRAME_ROWS_OFFSET);
    }

    /**
     * The id of the row at {@code place}.
     */
    public static long id(long fetch, int place) {
        return Unsafe.getLong(Unsafe.getLong(fetch + IDS_OFFSET) + (long) place * ID_SIZE);
    }

    /**
     * The last of the frames that the rows added lie in, as {@link #firstFrame}.
     */
    public static int lastFrame(long fetch) {
        return (int) Unsafe.getLong(fetch + LAST_FRAME_OFFSET);
    }

    /**
     * Has the rows of {@code batch}, see {@link NativeRowBatch}, whose places are the {@code count} ones from {@code place} on
     * take their values from the columns described at {@code columns}, which have a row for each place. The caller passes the
     * places in their order, all of them. {@code isLasting}: the texts of the columns stay where they are until the last
     * place has passed, or else until the call returns.
     */
    public static void read(long fetch, int place, int count, long columns, int columnCount, boolean isLasting, long batch) {
        try {
            NativeCalls.check((long) READ.invokeExact(fetch, (long) place, (long) count, columns, (long) columnCount, isLasting ? 1L : 0L, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the rows added to {@code batch}, whose frames have the columns that {@code pages} describes, see
     * {@link NativeTablePages}. The columns of rows of one frame, and the texts of a VARCHAR, stay in the pages.
     */
    public static void readPages(long fetch, long pages, long batch) {
        try {
            NativeCalls.check((long) READ_PAGES.invokeExact(fetch, pages, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Forgets the last execution of {@code fetch}, keeping its memory except for {@code excess} bytes, or all of its lists.
     */
    public static void renew(long fetch, long excess) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(fetch, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the rows from the one at {@code place} on that lie in its frame before its row {@code rowHi}, as their distances
     * from row {@code rowLo}, to {@code output}, which has room for {@code room} of them: INTs, or LONGs. Returns their
     * number.
     */
    public static int take(long fetch, int place, long rowLo, long rowHi, long output, long room, boolean isInt) {
        try {
            return (int) NativeCalls.check((long) TAKE.invokeExact(fetch, (long) place, rowLo, rowHi, output, room, isInt ? 1L : 0L));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    private static long frameAddress(long fetch, int index) {
        return Unsafe.getLong(fetch + FRAMES_OFFSET) + (long) index * FRAME_SIZE;
    }
}

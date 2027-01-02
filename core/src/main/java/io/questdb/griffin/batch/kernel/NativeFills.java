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
 * The FILL of a SAMPLE BY in the Rust engine, see {@code qdbr/src/kernel/fill}. Parallel and keyed fills push rows of
 * data from drivers, merge them in rounds, and then read parts of the output in bucket order. Single-threaded and
 * small-LIMIT unkeyed fills stream rows in bucket order. Either path reports the first bucket of the data for Java to
 * lay the grid of buckets.
 */
public final class NativeFills {
    public static final int COLUMN_FILL_OFFSET = 4;
    /**
     * What a specification has for each column.
     */
    public static final int COLUMN_SIZE = 12;
    /**
     * The column whose value a {@link #FILL_PREVIOUS} repeats.
     */
    public static final int COLUMN_SOURCE_OFFSET = 8;
    public static final int COLUMN_TYPE_OFFSET = 0;
    /**
     * The bucket of the row.
     */
    public static final int FILL_BUCKET = 0;
    /**
     * The value of the only row of the constants.
     */
    public static final int FILL_CONSTANT = 2;
    public static final int FILL_KEY = 1;
    public static final int FILL_LINEAR = 4;
    public static final int FILL_NULL = 6;
    public static final int FILL_PREVIOUS = 3;
    /**
     * The part of a way that falls into the bucket, a DOUBLE, from the 64-byte BINARY states of a haversine_dist_deg().
     */
    public static final int FILL_WAY = 5;
    public static final int INPUT_COLUMNS_OFFSET = 0;
    public static final int INPUT_COLUMN_COUNT_OFFSET = 8;
    /**
     * The order token of the first row, those of the others count up from it.
     */
    public static final int INPUT_FIRST_TOKEN_OFFSET = 24;
    public static final int INPUT_ROWS_OFFSET = 16;
    public static final int INPUT_SIZE = 32;
    private static final MethodHandle BEGIN_PART = NativeCalls.bind("qdb_fill_reader_begin", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle COUNT_PARTS = NativeCalls.bind("qdb_fill_parts", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_fill_create", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle CREATE_DRIVER = NativeCalls.bind("qdb_fill_create_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_READER = NativeCalls.bind("qdb_fill_create_reader", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_SPEC = NativeCalls.bind("qdb_fill_create_spec", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG);
    private static final MethodHandle CREATE_STREAM = NativeCalls.bind("qdb_fill_create_stream", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_fill_destroy", null, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY_DRIVER = NativeCalls.bind("qdb_fill_destroy_driver", null, JAVA_LONG);
    private static final MethodHandle DESTROY_READER = NativeCalls.bind("qdb_fill_destroy_reader", null, JAVA_LONG);
    private static final MethodHandle DESTROY_SPEC = NativeCalls.bind("qdb_fill_destroy_spec", null, JAVA_LONG);
    private static final MethodHandle DESTROY_STREAM = NativeCalls.bind("qdb_fill_destroy_stream", null, JAVA_LONG);
    private static final MethodHandle FAILURE = NativeCalls.bindGetter("qdb_fill_failure", JAVA_LONG);
    private static final MethodHandle FINISH = NativeCalls.bind("qdb_fill_finish", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FINISH_STREAM = NativeCalls.bind("qdb_fill_stream_finish", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FIRST_BUCKET = NativeCalls.bind("qdb_fill_first_bucket", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle LAY_GRID = NativeCalls.bind("qdb_fill_lay_grid", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle LAY_STREAM_GRID = NativeCalls.bind("qdb_fill_stream_lay_grid", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle MERGE = NativeCalls.bind("qdb_fill_merge", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_OF_STREAM = NativeCalls.bind("qdb_fill_stream_next", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_ROUND = NativeCalls.bind("qdb_fill_next_round", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle PUSH = NativeCalls.bind("qdb_fill_push", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle PUSH_TO_STREAM = NativeCalls.bind("qdb_fill_stream_push", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle READ = NativeCalls.bind("qdb_fill_reader_next", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RECYCLE = NativeCalls.bind("qdb_fill_recycle", null, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW = NativeCalls.bind("qdb_fill_renew", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_DRIVER = NativeCalls.bind("qdb_fill_renew_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_READER = NativeCalls.bind("qdb_fill_renew_reader", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_STREAM = NativeCalls.bind("qdb_fill_renew_stream", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle REOPEN = NativeCalls.bind("qdb_fill_reopen", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle SET_OUTPUT_DRIVERS = NativeCalls.bind("qdb_fill_set_output_drivers", JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle SET_STREAM_CONSTANTS = NativeCalls.bind("qdb_fill_stream_set_constants", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle STREAM_FAILURE = NativeCalls.bindGetter("qdb_fill_stream_failure", JAVA_LONG);
    private static final MethodHandle STREAM_FIRST_BUCKET = NativeCalls.bind("qdb_fill_stream_first_bucket", JAVA_LONG, JAVA_LONG, JAVA_LONG);

    private NativeFills() {
    }

    /**
     * Has {@code reader} go to part {@code part} of the output.
     */
    public static void beginPart(long reader, long fill, long part) {
        try {
            NativeCalls.check((long) BEGIN_PART.invokeExact(reader, fill, part));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The number of parts of the output, which follow each other, after the last round.
     */
    public static long countParts(long fill) {
        try {
            return NativeCalls.check((long) COUNT_PARTS.invokeExact(fill));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A FILL with keys. {@code constants} describes one row, with the value of each column that {@link #FILL_CONSTANT} fills.
     * {@code driverCount}: the most drivers that share the memory of the query.
     */
    public static long create(long spec, long allocator, long constants, int columnCount, int driverCount) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(spec, allocator, constants, columnCount, driverCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createDriver(long spec, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_DRIVER.invokeExact(spec, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createReader(long spec, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_READER.invokeExact(spec, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * {@code columns}: what each column has in the rows added, see {@link #COLUMN_SIZE}. A bucket has the rows of its keys
     * in the order of the first rows of the keys; when {@code isDataFirst} is not 0, those of data come before the others,
     * in the order of the input.
     */
    public static long createSpec(long columns, int columnCount, int isDataFirst, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_SPEC.invokeExact(columns, columnCount, isDataFirst, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A FILL without a key; constants are set per execution via {@link #setStreamConstants}.
     */
    public static long createStream(long spec, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_STREAM.invokeExact(spec, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * {@code driver}: one that stays for the next execution, see {@link #renewDriver}, and gets the memory of its keys and
     * rows back, or 0.
     */
    public static void destroy(long fill, long driver) {
        try {
            DESTROY.invokeExact(fill, driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyDriver(long driver) {
        try {
            DESTROY_DRIVER.invokeExact(driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyReader(long reader) {
        try {
            DESTROY_READER.invokeExact(reader);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroySpec(long spec) {
        try {
            DESTROY_SPEC.invokeExact(spec);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyStream(long stream) {
        try {
            DESTROY_STREAM.invokeExact(stream);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the error, see {@link NativeExpressions#cellError}, after a {@link #push} that failed.
     */
    public static long failure(long driver) {
        try {
            return NativeCalls.check((long) FAILURE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the input of a driver.
     */
    public static void finish(long fill, long driver) {
        try {
            NativeCalls.check((long) FINISH.invokeExact(fill, driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the input: {@link #nextOfStream} returns the rest of the output.
     */
    public static void finishStream(long stream) {
        try {
            NativeCalls.check((long) FINISH_STREAM.invokeExact(stream));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the first bucket with data to the address {@code bucket}, once every driver finished; false when there is none.
     */
    public static boolean hasFirstBucket(long fill, long bucket) {
        try {
            return NativeCalls.check((long) FIRST_BUCKET.invokeExact(fill, bucket)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Lays the buckets that {@code grid} describes, see {@link NativeSampleBy#GRID_SIZE}, before the first round.
     */
    public static void layGrid(long fill, long grid) {
        try {
            NativeCalls.check((long) LAY_GRID.invokeExact(fill, grid));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * As {@link #layGrid}, before the second push of the first rows, or before the end of an input that has none.
     */
    public static void layStreamGrid(long stream, long grid) {
        try {
            NativeCalls.check((long) LAY_STREAM_GRID.invokeExact(stream, grid));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Runs task {@code task} of the round, in the memory of a driver.
     */
    public static void merge(long fill, long driver, long task) {
        try {
            NativeCalls.check((long) MERGE.invokeExact(fill, driver, task));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the next rows of output to {@code batch}, see {@link NativeRowBatch}, and returns the progress.
     */
    public static int nextOfStream(long stream, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT_OF_STREAM.invokeExact(stream, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Plans the next round of the merge, once the grid is laid and every task of the last round ended, and returns its tasks,
     * 0 when the merge is complete. {@code driver}: an idle driver whose worker runs a small merge on this thread, or 0.
     */
    public static long nextRound(long fill, long driver) {
        try {
            return NativeCalls.check((long) NEXT_ROUND.invokeExact(fill, driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes the rows that {@code input} describes, see {@link #INPUT_SIZE}, and returns the progress.
     */
    public static int push(long fill, long driver, long input) {
        try {
            return (int) NativeCalls.check((long) PUSH.invokeExact(fill, driver, input));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * As {@link #push}, and writes the first rows of output to {@code batch}. {@link NativeRowBatch#PROGRESS_EVALUATE}: the
     * stream has no grid yet and took no row; {@link NativeRowBatch#PROGRESS_DONE_EARLY}: the grid ended.
     */
    public static int pushToStream(long stream, long input, long batch) {
        try {
            return (int) NativeCalls.check((long) PUSH_TO_STREAM.invokeExact(stream, input, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the next rows of the part to {@code batch}, see {@link NativeRowBatch}, and returns the progress.
     */
    public static int read(long reader, long fill, long batch) {
        try {
            return (int) NativeCalls.check((long) READ.invokeExact(reader, fill, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Gives {@code driver}'s keys and rows back and clears {@code fill} at execution release, keeping it for the next execution.
     */
    public static void recycle(long fill, long driver) {
        try {
            RECYCLE.invokeExact(fill, driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Frees {@code excess} bytes of a kept keyed FILL, or all that it can.
     */
    public static void renew(long fill, long excess) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(fill, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Reopens a kept keyed FILL for a new execution.
     */
    public static void reopen(long fill, long constants, int columnCount, int driverCount) {
        try {
            NativeCalls.check((long) REOPEN.invokeExact(fill, constants, columnCount, driverCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes a driver as it was when it was new, for the next execution, and frees {@code excess} bytes of its memory, or all
     * that it can.
     */
    public static void renewDriver(long driver, long excess) {
        try {
            NativeCalls.check((long) RENEW_DRIVER.invokeExact(driver, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * As {@link #renewDriver}, for a reader.
     */
    public static void renewReader(long reader, long excess) {
        try {
            NativeCalls.check((long) RENEW_READER.invokeExact(reader, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * As {@link #renewDriver}, for a stream.
     */
    public static void renewStream(long stream, long excess) {
        try {
            NativeCalls.check((long) RENEW_STREAM.invokeExact(stream, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Sets the number of output reader drivers before {@link #nextRound}.
     */
    public static void setOutputDrivers(long fill, int driverCount) {
        try {
            NativeCalls.check((long) SET_OUTPUT_DRIVERS.invokeExact(fill, driverCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Sets the constants of a stream for an execution, see {@link #create}.
     */
    public static void setStreamConstants(long stream, long constants, int columnCount) {
        try {
            NativeCalls.check((long) SET_STREAM_CONSTANTS.invokeExact(stream, constants, columnCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long streamFailure(long stream) {
        try {
            return NativeCalls.check((long) STREAM_FAILURE.invokeExact(stream));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the bucket of the first row to the address {@code bucket}.
     */
    public static void streamFirstBucket(long stream, long bucket) {
        try {
            NativeCalls.check((long) STREAM_FIRST_BUCKET.invokeExact(stream, bucket));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}

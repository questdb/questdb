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

package io.questdb.griffin.batch.window;

import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.window.AbstractWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.CadenceFunctionFactory;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What a call of SUBSAMPLE takes from a constant or a bind variable, which each execution reads and validates as it opens:
 * the points to keep or the stride, and the seed of cadence().
 */
final class SubsampleParameters implements QuietCloseable {
    // the places of the values among the constants of a call, see BatchWindowCompiler#nativeParameters
    private static final int OFFSET = 2;
    private static final int SIZE = 0;
    private final boolean isStride;
    // no seed, offset 0; a literal NULL, an offset of the execution's random sequence; otherwise a mix of the seed
    private final @Nullable Function seed;
    private final int seedPosition;
    private final Function size;
    private final int sizePosition;

    private SubsampleParameters(Function size, int sizePosition, boolean isStride, @Nullable Function seed, int seedPosition) {
        this.size = size;
        this.sizePosition = sizePosition;
        this.isStride = isStride;
        this.seed = seed;
        this.seedPosition = seedPosition;
    }

    /**
     * The stride of cadence(), and its seed, if it names one. Takes the functions.
     */
    static SubsampleParameters ofStride(Function stride, int stridePosition, @Nullable Function seed, int seedPosition) {
        return new SubsampleParameters(stride, stridePosition, true, seed, seedPosition);
    }

    /**
     * The points that the other calls keep. Takes the function.
     */
    static SubsampleParameters ofTarget(Function target, int targetPosition) {
        return new SubsampleParameters(target, targetPosition, false, null, 0);
    }

    @Override
    public void close() {
        Misc.free(size);
        Misc.free(seed);
    }

    /**
     * Sets the values for the execution of {@code executionContext} among the constants of the call.
     */
    void read(SqlExecutionContext executionContext, LongList constants) throws SqlException {
        final long value = read(size, executionContext);
        if (!isStride) {
            constants.setQuick(SIZE, AbstractWindowFunctionFactory.validateTarget(value, sizePosition));
            return;
        }
        final long stride = AbstractWindowFunctionFactory.validateStride(value, sizePosition);
        constants.setQuick(SIZE, stride);
        constants.setQuick(OFFSET, seed != null && stride > 1 ? offset(seed, stride, executionContext) : 0);
    }

    private static long read(Function parameter, SqlExecutionContext executionContext) throws SqlException {
        parameter.init(null, executionContext);
        try {
            return parameter.getLong(null);
        } finally {
            parameter.cursorClosed();
        }
    }

    private long offset(Function seed, long stride, SqlExecutionContext executionContext) throws SqlException {
        if (seed.isNullConstant()) {
            return executionContext.getRandom().nextInt((int) stride);
        }
        final long value = read(seed, executionContext);
        if (value == Numbers.LONG_NULL) {
            throw SqlException.$(seedPosition, "seed must be set");
        }
        return CadenceFunctionFactory.deterministicOffset(value, stride);
    }
}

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

package io.questdb.griffin.batch.agg;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;

/**
 * A percentile_cont(), percentile_disc() or approx_percentile() call: the percentiles, one or an array of them, are a
 * constant or a value of the execution, such as a bind variable, which each execution reads as it opens.
 */
final class PercentileCall extends AggregateCall {
    // what the percentiles are, see percentile.rs
    private static final int LIST = 1;
    private static final int NESTED_LIST = 3;
    private static final int NULL_LIST = 2;
    private static final int ONE = 0;
    private final LongList openParams = new LongList();
    private final Function percentiles;
    private final int position;
    private boolean isOpen;

    /**
     * The call of {@code family} over values of {@code argumentType} at {@code percentiles}, which it takes, the
     * argument at {@code percentilePosition} of the call at {@code position}. {@code precision}: the significant digits
     * of an approx_percentile() call.
     */
    PercentileCall(AggregateLowering.Family family, int argumentType, Function percentiles, int percentilePosition, int precision, int position) {
        super(family, argumentTypes(argumentType), resultType(family, argumentType, percentiles), params(family, percentiles, percentilePosition, precision), 0);
        this.percentiles = percentiles;
        this.position = position;
    }

    @Override
    public void close() {
        try {
            release();
        } finally {
            Misc.free(percentiles);
        }
    }

    @Override
    public void release() {
        if (isOpen) {
            isOpen = false;
            percentiles.cursorClosed();
        }
    }

    @Override
    boolean hasFixedParams() {
        return false;
    }

    @Override
    public LongList openParams(SqlExecutionContext context) throws SqlException {
        final boolean isApprox = getFamily() == AggregateLowering.Family.APPROX_PERCENTILE;
        final LongList params = openParams;
        if (isOpen) {
            isOpen = false;
            percentiles.cursorClosed();
        }
        isOpen = true;
        percentiles.init(null, context);
        params.clear();
        params.add(getParams(), 0, isApprox ? 2 : 1);
        if (!ColumnType.isArray(percentiles.getType())) {
            final double percentile = percentiles.getDouble(null);
            if (isApprox && !(percentile >= 0 && percentile <= 1)) {
                throw SqlException.$(position, "percentile must be between 0.0 and 1.0");
            }
            params.add(ONE);
            params.add(Double.doubleToRawLongBits(percentile));
        } else {
            final ArrayView list = percentiles.getArray(null);
            if (list.isNull()) {
                params.add(NULL_LIST);
            } else if (list.getDimCount() != 1) {
                params.add(NESTED_LIST);
            } else {
                params.add(LIST);
                for (int i = 0, n = list.getDimLen(0); i < n; i++) {
                    params.add(Double.doubleToRawLongBits(list.getDouble(i * list.getStride(0))));
                }
            }
        }
        return params;
    }

    private static IntList argumentTypes(int argumentType) {
        final IntList types = new IntList(1);
        types.add(argumentType);
        return types;
    }

    /**
     * Percentiles of the kinds of {@code percentiles}, before an execution reads them.
     */
    private static LongList params(AggregateLowering.Family family, Function percentiles, int percentilePosition, int precision) {
        final LongList params = new LongList(4);
        if (family == AggregateLowering.Family.APPROX_PERCENTILE) {
            params.add(precision);
        }
        params.add(percentilePosition);
        if (ColumnType.isArray(percentiles.getType())) {
            params.add(LIST);
        } else {
            params.add(ONE);
            params.add(0);
        }
        return params;
    }

    private static int resultType(AggregateLowering.Family family, int argumentType, Function percentiles) {
        if (ColumnType.isArray(percentiles.getType())) {
            return ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
        }
        return family == AggregateLowering.Family.APPROX_PERCENTILE ? ColumnType.DOUBLE : argumentType;
    }
}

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

package io.questdb.griffin.engine.groupby.vect;

import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.ColumnType.*;

/**
 * The vector implementations of the aggregate functions, by name and argument type. A group by factory declares
 * {@link BoundExpression#VECTOR_AGGREGATE} for the calls this holds an implementation of, and a vector GROUP BY builds
 * each call's implementation from it.
 */
public final class VectorAggregateConstructors {
    private static final LowerCaseCharSequenceObjHashMap<VectorAggregateFunctionConstructor> nullaryConstructors = new LowerCaseCharSequenceObjHashMap<>();
    private static final LowerCaseCharSequenceObjHashMap<IntObjHashMap<VectorAggregateFunctionConstructor>> unaryConstructors = new LowerCaseCharSequenceObjHashMap<>();

    /**
     * The vector implementation of a call of the aggregate function {@code name} over {@code args}: over every row for
     * a call without arguments, as {@code count()}, or over a column of the type of its only argument; null when there
     * is none.
     */
    public static @Nullable VectorAggregateFunctionConstructor of(CharSequence name, @Transient ObjList<BoundExpression> args) {
        return of(name, 0, name.length(), args);
    }

    /**
     * {@link #of(CharSequence, ObjList)} for the name that {@code name} holds from {@code lo} to {@code hi}.
     */
    public static @Nullable VectorAggregateFunctionConstructor of(
            CharSequence name,
            int lo,
            int hi,
            @Transient ObjList<BoundExpression> args
    ) {
        return switch (args.size()) {
            case 0 -> nullaryConstructors.get(name, lo, hi);
            case 1 -> {
                final IntObjHashMap<VectorAggregateFunctionConstructor> byType = unaryConstructors.get(name, lo, hi);
                yield byType != null ? byType.get(args.getQuick(0).getDataType()) : null;
            }
            default -> null;
        };
    }

    private static void put(String name, int argumentType, VectorAggregateFunctionConstructor constructor) {
        IntObjHashMap<VectorAggregateFunctionConstructor> byType = unaryConstructors.get(name);
        if (byType == null) {
            byType = new IntObjHashMap<>();
            unaryConstructors.put(name, byType);
        }
        byType.put(argumentType, constructor);
    }

    static {
        nullaryConstructors.put("count", (keyKind, _, _, _) -> new CountVectorAggregateFunction(keyKind));

        put("count", DOUBLE, CountDoubleVectorAggregateFunction::new);
        put("count", INT, CountIntVectorAggregateFunction::new);
        put("count", LONG, CountLongVectorAggregateFunction::new);
        put("count", DATE, CountLongVectorAggregateFunction::new);
        put("count", TIMESTAMP_MICRO, CountLongVectorAggregateFunction::new);
        put("count", TIMESTAMP_NANO, CountLongVectorAggregateFunction::new);

        put("sum", DOUBLE, SumDoubleVectorAggregateFunction::new);
        put("sum", INT, SumIntVectorAggregateFunction::new);
        put("sum", LONG, SumLongVectorAggregateFunction::new);
        put("sum", LONG256, SumLong256VectorAggregateFunction::new);
        put("sum", SHORT, SumShortVectorAggregateFunction::new);

        put("ksum", DOUBLE, KSumDoubleVectorAggregateFunction::new);
        put("nsum", DOUBLE, NSumDoubleVectorAggregateFunction::new);

        put("avg", DOUBLE, AvgDoubleVectorAggregateFunction::new);
        put("avg", LONG, AvgLongVectorAggregateFunction::new);
        put("avg", INT, AvgIntVectorAggregateFunction::new);
        put("avg", SHORT, AvgShortVectorAggregateFunction::new);

        put("min", DOUBLE, MinDoubleVectorAggregateFunction::new);
        put("min", LONG, MinLongVectorAggregateFunction::new);
        put("min", DATE, MinDateVectorAggregateFunction::new);
        put("min", TIMESTAMP_MICRO, (int keyKind, int columnIndex, int timestampIndex, int _) -> new MinTimestampVectorAggregateFunction(keyKind, columnIndex, TIMESTAMP_MICRO, timestampIndex));
        put("min", TIMESTAMP_NANO, (int keyKind, int columnIndex, int timestampIndex, int _) -> new MinTimestampVectorAggregateFunction(keyKind, columnIndex, TIMESTAMP_NANO, timestampIndex));
        put("min", INT, MinIntVectorAggregateFunction::new);
        put("min", SHORT, MinShortVectorAggregateFunction::new);

        put("max", DOUBLE, MaxDoubleVectorAggregateFunction::new);
        put("max", LONG, MaxLongVectorAggregateFunction::new);
        put("max", DATE, MaxDateVectorAggregateFunction::new);
        put("max", TIMESTAMP_MICRO, (int keyKind, int columnIndex, int timestampIndex, int _) -> new MaxTimestampVectorAggregateFunction(keyKind, columnIndex, TIMESTAMP_MICRO, timestampIndex));
        put("max", TIMESTAMP_NANO, (int keyKind, int columnIndex, int timestampIndex, int _) -> new MaxTimestampVectorAggregateFunction(keyKind, columnIndex, TIMESTAMP_NANO, timestampIndex));
        put("max", INT, MaxIntVectorAggregateFunction::new);
        put("max", SHORT, MaxShortVectorAggregateFunction::new);
    }
}

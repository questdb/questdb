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
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeAggregates;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * A call of an aggregate function as the Rust kernels take it, see {@code create.rs}: the function, the types of the
 * arguments that it reads of each row and of its result, and the constants that shape it.
 */
public class AggregateCall implements QuietCloseable {
    // the code of each family in the kernels, by ordinal
    private static final int[] FUNCTIONS = new int[AggregateLowering.Family.values().length];
    private final IntList argumentTypes;
    private final AggregateLowering.Family family;
    private final @Nullable LongList params;
    private final int position;
    private final int resultType;

    /**
     * {@code params}: the constants that shape the function, or null; {@code position}: where its failures point at in
     * the text of the query.
     */
    AggregateCall(AggregateLowering.Family family, IntList argumentTypes, int resultType, @Nullable LongList params, int position) {
        this.family = family;
        this.argumentTypes = argumentTypes;
        this.resultType = resultType;
        this.params = params;
        this.position = position;
    }

    @Override
    public void close() {
    }

    IntList getArgumentTypes() {
        return argumentTypes;
    }

    AggregateLowering.Family getFamily() {
        return family;
    }

    /**
     * The code of the function in the kernels.
     */
    public int getFunction() {
        return FUNCTIONS[family.ordinal()];
    }

    /**
     * The constants before an execution opens the call: of their kinds, though not of their values where those are of the
     * execution.
     */
    final @Nullable LongList getParams() {
        return params;
    }

    public int getPosition() {
        return position;
    }

    public int getResultType() {
        return resultType;
    }

    /**
     * Whether every execution opens the call with the same constants.
     */
    boolean hasFixedParams() {
        return true;
    }

    /**
     * Whether the results of all groups together may take only so many bytes, as in legacy those of string_agg() over
     * STRING.
     */
    boolean limitsTexts() {
        return family == AggregateLowering.Family.STRING_AGG && ColumnType.tagOf(resultType) == ColumnType.STRING;
    }

    /**
     * The constants for an execution, which stay until the next call or {@link #release}.
     */
    public @Nullable LongList openParams(SqlExecutionContext context) throws SqlException {
        return params;
    }

    /**
     * Ends the execution that has the constants of the call, if one does. No kernel reads them any more.
     */
    public void release() {
    }

    static {
        for (AggregateLowering.Family family : AggregateLowering.Family.values()) {
            // the grouping sets of a plan tell what GROUPING() returns, see GroupSpec
            FUNCTIONS[family.ordinal()] = family != AggregateLowering.Family.GROUPING ? NativeAggregates.function(family.name()) : -1;
        }
    }
}

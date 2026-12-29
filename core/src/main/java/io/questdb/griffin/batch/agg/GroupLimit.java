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

import io.questdb.griffin.batch.plan.BatchOperatorLowering;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The most groups that the LIMIT above a GROUP BY without aggregates reads, see {@link BatchOperatorLowering#groupLimit}.
 * Any groups serve the LIMIT, so the GROUP BY reads no more input once it holds that many.
 */
final class GroupLimit implements QuietCloseable {
    private final @Nullable LimitBounds bounds;
    private long admissionGroupCount;
    private long groupCount;

    /**
     * Takes {@code bounds}, the bounds of the LIMIT, or null for a consumer that reads all groups.
     */
    GroupLimit(@Nullable LimitBounds bounds) {
        this.bounds = bounds;
    }

    @Override
    public void close() {
        Misc.free(bounds);
    }

    /**
     * Whether the consumer may read fewer groups than there are.
     */
    boolean exists() {
        return bounds != null;
    }

    /**
     * The exact upper bound of groups needed by a deterministic first-N {@code LIMIT} above an aggregated
     * {@code HashGroups} ({@code 0} for empty bounds such as {@code LIMIT 0} or {@code LIMIT 5, 5},
     * {@link Long#MAX_VALUE} when unbounded, negative, or non-deterministic).
     */
    long getAdmissionGroupCount() {
        return admissionGroupCount;
    }

    long getGroupCount() {
        return groupCount;
    }

    boolean isReached(long groupCount) {
        return groupCount >= this.groupCount;
    }

    /**
     * Reads the bounds of an execution. A LIMIT that counts from the last group needs all of them.
     */
    void open(SymbolTableSource input, SqlExecutionContext executionContext) throws SqlException {
        if (bounds == null) {
            groupCount = Long.MAX_VALUE;
            admissionGroupCount = Long.MAX_VALUE;
            return;
        }
        bounds.init(input, executionContext);
        final LimitBounds.Values values = bounds.getValues();
        groupCount = values.isFirstN() ? values.getLimit() : Long.MAX_VALUE;
        final boolean isStable = bounds.getLoFunction().isStableWithinExecution()
                && !bounds.getLoFunction().isRandom()
                && (bounds.getHiFunction() == null
                || (bounds.getHiFunction().isStableWithinExecution() && !bounds.getHiFunction().isRandom()));
        if (!isStable || !values.isFirstN()) {
            admissionGroupCount = Long.MAX_VALUE;
        } else {
            admissionGroupCount = values.getLo() == values.getHi() ? 0 : values.getLimit();
        }
    }

    /**
     * The groups that the LIMIT still reads after {@code groupCount} of them, {@link Long#MAX_VALUE} for all.
     */
    long remaining(long groupCount) {
        return this.groupCount == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(this.groupCount - groupCount, 0);
    }
}

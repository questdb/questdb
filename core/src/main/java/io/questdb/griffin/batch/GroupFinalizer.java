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

package io.questdb.griffin.batch;

import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What gives the groups of a {@link BatchAggregate}'s state their values once its input is consumed, which its
 * descriptor chooses: nothing, for a state that aggregated its rows itself ({@link #NONE}), a merge of the partial
 * states of its input's drivers ({@link Partials}), the same merge split into hash shards once the groups are many
 * ({@link ShardedMerge}), or the partitions of a partitioned aggregate ({@link Partitions}).
 */
abstract class GroupFinalizer implements QuietCloseable {
    static final GroupFinalizer NONE = new GroupFinalizer() {
        @Override
        void mergeInto(AggregateState target, SqlExecutionCircuitBreaker circuitBreaker) {
        }
    };

    @Override
    public void close() {
    }

    /**
     * Gives the groups of {@code target} their values, checking {@code circuitBreaker}.
     */
    abstract void mergeInto(AggregateState target, SqlExecutionCircuitBreaker circuitBreaker);

    void open(SqlExecutionContext executionContext, AggregateState target) {
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        return failure;
    }

    /**
     * The partial states of the drivers of the execution, see {@link BatchPartialAggregate#mergeInto}.
     */
    static class Partials extends GroupFinalizer {
        private final ObjList<BatchPartialAggregate> partials;

        Partials(ObjList<BatchPartialAggregate> partials) {
            this.partials = partials;
        }

        @Override
        void mergeInto(AggregateState target, SqlExecutionCircuitBreaker circuitBreaker) {
            BatchPartialAggregate.mergeInto(partials, target, circuitBreaker);
        }
    }

    /**
     * The partial states of the partitions of the groups of a partitioned aggregate, see
     * {@link BatchPartitionAggregate#mergeInto}.
     */
    static final class Partitions extends GroupFinalizer {
        private final BatchPartitionAggregate partitions;

        Partitions(BatchPartitionAggregate partitions) {
            this.partitions = partitions;
        }

        @Override
        void mergeInto(AggregateState target, SqlExecutionCircuitBreaker circuitBreaker) {
            partitions.mergeInto(target, circuitBreaker);
        }
    }

    /**
     * The partial states of the drivers of the execution of a keyed aggregate, which merge by hash shard in tasks, see
     * {@link BatchGroupMerge}, once their groups pass legacy's sharding threshold, and as {@link Partials} otherwise.
     */
    static final class ShardedMerge extends Partials {
        private final BatchGroupMerge groupMerge;

        /**
         * {@code isOrderPreserved}: the merge keeps the groups in the order of their first rows. {@code maxWorkers}: the
         * drivers of the execution, which bound the merge's tasks.
         */
        ShardedMerge(ObjList<BatchPartialAggregate> partials, boolean isOrderPreserved, int maxWorkers) {
            super(partials);
            groupMerge = new BatchGroupMerge(partials, isOrderPreserved, maxWorkers);
        }

        @Override
        public void close() {
            groupMerge.close();
        }

        @Override
        void mergeInto(AggregateState target, SqlExecutionCircuitBreaker circuitBreaker) {
            if (groupMerge.shouldSplit(target)) {
                groupMerge.merge(target);
            } else {
                super.mergeInto(target, circuitBreaker);
            }
        }

        @Override
        void open(SqlExecutionContext executionContext, AggregateState target) {
            groupMerge.open(executionContext);
            groupMerge.bindCountResize(target.rowCountDirectory());
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            return Misc.freeBestEffort(failure, groupMerge);
        }
    }
}

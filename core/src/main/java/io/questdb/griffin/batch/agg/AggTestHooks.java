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

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.function.IntConsumer;

/**
 * Narrow package-scoped hooks exposing package-private aggregation factories to tests without widening visibility.
 */
@TestOnly
public final class AggTestHooks {
    private AggTestHooks() {
    }

    @TestOnly
    public static AggregateCall newApproxPercentileCall(int argumentType, Function percentile, int percentilePosition, int precision, int position) {
        return new PercentileCall(AggregateLowering.Family.APPROX_PERCENTILE, argumentType, percentile, percentilePosition, precision, position);
    }

    @TestOnly
    public static BatchOperator newStubBatchRounds(RecordMetadata meta, int partCount, int pushReturn, IntConsumer onBeginPart) {
        final RoundsKernel kernel = new RoundsKernel() {
            @Override
            public boolean canEndInput() {
                return true;
            }

            @Override
            public void close() {
            }

            @Override
            public int countParts() {
                return partCount;
            }

            @Override
            public RecordMetadata getMetadata() {
                return meta;
            }

            @Override
            public boolean needsInput() {
                return true;
            }

            @Override
            public RoundsKernel.Driver newDriver() {
                return new RoundsKernel.Driver() {
                    @Override
                    public void close() {
                    }

                    @Override
                    public void finish() {
                    }

                    @Override
                    public void merge(int part) {
                    }

                    @Override
                    public int push(BatchView batch, long token) {
                        return pushReturn;
                    }
                };
            }

            @Override
            public RoundsKernel.Reader newReader() {
                return new RoundsKernel.Reader() {
                    @Override
                    public void begin(int part) {
                        onBeginPart.accept(part);
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public boolean next(BatchView output, ObjList<SymbolTable> symbols) {
                        output.setRowCount(1);
                        return false;
                    }
                };
            }

            @Override
            public int nextRound() {
                return 0;
            }

            @Override
            public void open(SymbolTableSource input, long inputSize, @Nullable DriverSegment segment, SqlExecutionContext ctx) {
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long rowBound() {
                return partCount;
            }

            @Override
            public boolean waitsAtOpen() {
                return false;
            }
        };
        return new BatchRounds(kernel, null);
    }
}

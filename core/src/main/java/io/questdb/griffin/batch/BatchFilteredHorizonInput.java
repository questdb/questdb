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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.codegen.JoinKeyLayout;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a table that a filter selects, which the serial sweep of a horizon join matches to the horizons of its
 * master rows, by a {@link FrameLookup} in the table's frames that evaluates the filter on the candidates of each
 * search. A candidate whose filter fails is the match of no row but those of its own key, which raise the failure.
 */
final class BatchFilteredHorizonInput extends BatchHorizonJoin.Input {
    private final CandidateFilter candidates = new CandidateFilter();
    private final @Nullable Map comparisonKey;
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final FrameLookup lookup;
    private final @Nullable IntList mapping;
    private final @Nullable RecordSink masterSink;
    private final Function predicate;
    private final @Nullable RecordSink slaveSink;
    private int errorIndex;
    private BatchRecord masters;

    /**
     * The rows of {@code table} that {@code predicate} selects, as the columns of {@code metadata}, which
     * {@code mapping} selects from the table's, or all when null. Takes the table and the functions, also when it fails
     * to build.
     */
    BatchFilteredHorizonInput(CairoConfiguration configuration, FrameTable table, RecordMetadata metadata, @Nullable IntList mapping,
                              int masterType, Function predicate, @Nullable Function keyCheck, @Nullable JoinKeyLayout layout,
                              @Nullable RecordSink masterSink, @Nullable RecordSink slaveSink) {
        super(metadata.getColumnCount());
        this.mapping = mapping;
        this.predicate = predicate;
        this.masterSink = masterSink;
        this.slaveSink = slaveSink;
        Map comparison = null;
        try {
            if (layout != null) {
                comparison = MapFactory.createUnorderedMap(configuration, layout.getKeyTypes(), null, false, false);
            }
        } catch (Throwable th) {
            Misc.free(table, th);
            Misc.free(predicate, th);
            Misc.free(keyCheck, th);
            throw th;
        }
        comparisonKey = comparison;
        try {
            lookup = new FrameLookup(configuration, table, masterType, candidates, keyCheck, layout, mapping, masterSink, slaveSink);
        } catch (Throwable th) {
            Misc.free(comparison, th);
            throw th;
        }
    }

    @Override
    public void close() {
        final Throwable failure = release(null);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, lookup));
    }

    @Override
    public SymbolTable getSymbolTable(int column) {
        return lookup.getSymbolTable(sourceIndex(column));
    }

    @Override
    public SymbolTable newSymbolTable(int column) {
        return lookup.newSymbolTable(sourceIndex(column));
    }

    @Override
    void beginOpen(SymbolTableSource master, BatchOpen open) throws SqlException {
        final SqlExecutionContext context = open.getExecutionContext();
        if (comparisonKey != null) {
            comparisonKey.setMemoryTracker(context.getMemoryTracker());
        }
        candidates.reset();
        error.clear();
        errorIndex = Integer.MAX_VALUE;
        lookup.open(master, context);
    }

    @Override
    void drop(int rowCount, int horizonCount) {
        lookup.dropMatches(horizonCount);
        if (errorIndex != Integer.MAX_VALUE) {
            errorIndex -= horizonCount;
        }
    }

    @Override
    void enterStep() {
        lookup.enterStep();
    }

    @Override
    void exitStep() {
        lookup.exitStep();
    }

    @Override
    int match(long horizon, int row, int index, int budget) {
        if (index >= errorIndex) {
            return budget;
        }
        try {
            if (candidates.sawError && !lookup.isMatching()) {
                candidates.reset();
                lookup.restart();
            }
            if (!lookup.stepMatch(lookup.scaleMaster(horizon), Long.MIN_VALUE, budget, masters)) {
                return -1;
            }
            final long match = lookup.matchRowId();
            if (match != Numbers.LONG_NULL && match == candidates.failedRow) {
                candidates.failure.throwError();
            }
            lookup.setMatch(index, match);
        } catch (QueryPendingException e) {
            throw e;
        } catch (RuntimeException e) {
            BatchOperator.deferRowError(error, index, e);
            errorIndex = index;
            // Earlier output rows can have later horizon timestamps.
            candidates.reset();
            lookup.restart();
            return 0;
        }
        return lookup.remainingBudget();
    }

    @Override
    int prefixEnd(int lo, int hi) {
        if (lo == errorIndex) {
            error.throwError();
        }
        return Math.min(hi, errorIndex);
    }

    @Override
    void prepare(long cut, long first, long last, BatchRecord masterRecord, int rowCount, int offsetCount) {
        masters = masterRecord;
        lookup.sizeMatches(rowCount * offsetCount);
        lookup.beginRun(first, last);
    }

    @Override
    int publish(BatchView output, int column, int lo) {
        return lookup.publish(output, column, lo);
    }

    @Override
    Throwable release(@Nullable Throwable failure) {
        error.clear();
        masters = null;
        failure = lookup.release(failure);
        failure = Misc.freeBestEffort(failure, comparisonKey);
        candidates.reset();
        return failure;
    }

    @Override
    void stop() {
    }

    private int sourceIndex(int outputIndex) {
        return mapping == null ? outputIndex : mapping.getQuick(outputIndex);
    }

    /**
     * The filter of the candidates of a search, see {@link FrameLookup}: a candidate whose filter fails is selected, so
     * that only the rows of its own key observe the failure.
     */
    private final class CandidateFilter extends BooleanFunction implements UnaryFunction {
        private final AsyncQueryErrorState failure = new AsyncQueryErrorState();
        private long failedRow = Numbers.LONG_NULL;
        private boolean sawError;

        @Override
        public Function getArg() {
            return predicate;
        }

        @Override
        public boolean getBool(Record record) {
            try {
                return predicate.getBool(record);
            } catch (RuntimeException e) {
                BatchOperator.checkRowError(e);
                if (record == null) {
                    throw e;
                }
                sawError = true;
                final long row = record.getRowId();
                if (row >= failedRow && belongsToMaster(record)) {
                    failedRow = row;
                    failure.clear();
                    failure.setError(e);
                }
                // Let matching select the row. Only its own key can observe the error.
                return true;
            }
        }

        private boolean belongsToMaster(Record slave) {
            if (comparisonKey == null) {
                return true;
            }
            if (!comparisonKey.isOpen()) {
                comparisonKey.reopen();
            }
            comparisonKey.clear();
            final MapKey masterKey = comparisonKey.withKey();
            masterKey.put(masters, masterSink);
            masterKey.create();
            final MapKey slaveKey = comparisonKey.withKey();
            slaveKey.put(slave, slaveSink);
            return !slaveKey.notFound();
        }

        private void reset() {
            failedRow = Numbers.LONG_NULL;
            sawError = false;
            failure.clear();
        }
    }
}

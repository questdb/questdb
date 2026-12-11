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


package io.questdb.test.cairo.lv;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.lv.LiveViewRefreshStats;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.std.BoolList;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import org.junit.Assert;

import java.util.function.IntConsumer;
import java.util.function.LongPredicate;

/**
 * The turns a live view's seed sweep takes over the base rows of its pinned snapshot, played on
 * a pinned clock, so a turn ends once it has fed {@code turnRows} rows. The seed tests compare
 * the refresh job's counters with it:
 * <ul>
 *     <li>the view's filter runs once over every base row a turn reads;</li>
 *     <li>a turn after one that fed a row re-opens the snapshot at that row's timestamp and skips
 *     the base rows there through that row. It skips them without the filter when the sweep
 *     counted them: when the first row it fed at that timestamp was the first row it read after
 *     the row it fed before, or after where its turn started. Otherwise the filter rejected rows
 *     ahead of that row, which may sit at the timestamp before it, and the turn runs the filter
 *     over the rows at the timestamp again, through the rows it fed there, which counts them;</li>
 *     <li>the turn that reads the last row without filling its budget ends the sweep.</li>
 * </ul>
 */
final class LiveViewSeedSweepModel {
    // The rows each turn fed, in turn order.
    final LongList fedRowsPerTurn = new LongList();
    // The turns that re-opened the base and skipped the rows there by their count, without the filter.
    long countedSkipCount;
    // Runs of the view's filter: one per base row the turns read, and one per row a turn re-filtered.
    long evaluations;
    long refilteredRows;
    long resumeCount;
    long skippedRows;

    private LiveViewSeedSweepModel() {
    }

    /**
     * Reads the base rows {@code cursor} yields, as {@code (ts, x)}, keeps those whose x
     * {@code isYielded} accepts - the rows the sweep's own cursor yields - and plays the sweep over
     * them, {@code isPassing} answering for the view's filter from x.
     */
    static LiveViewSeedSweepModel of(RecordCursor cursor, LongPredicate isYielded, LongPredicate isPassing, long turnRows) {
        final LongList ts = new LongList();
        final BoolList passing = new BoolList();
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            final long x = record.getLong(1);
            if (isYielded.test(x)) {
                ts.add(record.getTimestamp(0));
                passing.add(isPassing.test(x));
            }
        }
        return sweep(ts, passing, turnRows);
    }

    private static LiveViewSeedSweepModel sweep(LongList ts, BoolList isPassing, long turnRows) {
        final LiveViewSeedSweepModel model = new LiveViewSeedSweepModel();
        final int rowCount = ts.size();
        int next = 0;
        long lastFedTs = Numbers.LONG_NULL;
        // The first base row at lastFedTs, where a turn re-opens the snapshot.
        int lastFedTsFirstRow = -1;
        boolean isCounted = true;
        while (true) {
            if (lastFedTs != Numbers.LONG_NULL) {
                model.resumeCount++;
                final long rowsThroughLastFed = next - lastFedTsFirstRow;
                model.skippedRows += rowsThroughLastFed;
                if (isCounted) {
                    model.countedSkipCount++;
                } else {
                    model.refilteredRows += rowsThroughLastFed;
                    model.evaluations += rowsThroughLastFed;
                    isCounted = true;
                }
            }
            // The first row read since the last row fed, or since where the turn started.
            int readFrom = next;
            long fed = 0;
            boolean isYielded = false;
            while (next < rowCount) {
                final int row = next++;
                model.evaluations++;
                if (isPassing.get(row)) {
                    if (ts.getQuick(row) != lastFedTs) {
                        lastFedTs = ts.getQuick(row);
                        lastFedTsFirstRow = row;
                        while (lastFedTsFirstRow > 0 && ts.getQuick(lastFedTsFirstRow - 1) == lastFedTs) {
                            lastFedTsFirstRow--;
                        }
                        isCounted = row == readFrom;
                    }
                    readFrom = next;
                    if (++fed == turnRows) {
                        isYielded = true;
                        break;
                    }
                }
            }
            model.fedRowsPerTurn.add(fed);
            if (!isYielded) {
                return model;
            }
        }
    }

    /**
     * Asserts the sweep's counters of the turns that re-opened the base against the model.
     */
    void assertResumes(LiveViewRefreshStats stats) {
        Assert.assertEquals("turns that re-opened the base", resumeCount, stats.get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT));
        Assert.assertEquals("rows those turns skipped", skippedRows, stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS));
        Assert.assertEquals("rows those turns re-filtered", refilteredRows, stats.get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS));
    }

    /**
     * Asserts the rows each turn fed, and the sweep's counters of the turns that re-opened the base, against
     * the model.
     */
    void assertTurns(LiveViewRefreshStats stats, LongList actualFedRowsPerTurn) {
        Assert.assertEquals("rows fed per turn", fedRowsPerTurn.toString(), actualFedRowsPerTurn.toString());
        assertResumes(stats);
    }

    /**
     * A {@code test_latched_counter()} filter that answers from the base row's x column, after
     * running {@link #onEvaluation} with the evaluation's number, where a test advances the clock,
     * throws, or cancels the refresh. It finds x in the record of the named view's base scan.
     */
    static final class FilterCallback implements TestLatchedCounterFunctionFactory.Callback {
        private final CairoEngine engine;
        private final LongPredicate isPassing;
        private final String viewName;
        // Runs before each evaluation, with its number; null runs nothing.
        volatile IntConsumer onEvaluation;
        private int xIndex = -1;

        FilterCallback(CairoEngine engine, String viewName, LongPredicate isPassing) {
            this.engine = engine;
            this.viewName = viewName;
            this.isPassing = isPassing;
        }

        @Override
        public boolean onGet(Record rec, int count) {
            final IntConsumer action = onEvaluation;
            if (action != null) {
                action.accept(count);
            }
            if (xIndex < 0) {
                xIndex = engine.getLiveViewRegistry().getViewInstance(viewName)
                        .getCompiledPlan().getPageFrameFactory().getMetadata().getColumnIndex("x");
            }
            return isPassing.test(rec.getLong(xIndex));
        }
    }
}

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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;

/**
 * The ON residual of a join over candidate pairs of one probe row, or of the probe rows the caller pairs, see
 * {@link #selectPairs}. The pairs' build columns map onto the candidates; index lists 0 to 3 of {@link #pairs()} hold
 * the candidates, the matches, the probe row of each pair and the chain the caller collected, {@link #BUILD_MAPPING_SLOT} and the one after it are the caller's for build columns it publishes
 * itself, and the mappings of probe columns follow. A wait of the residual selects none of the pairs, which the caller
 * evaluates again when it resumes; the caller evaluates a residual that can wait for WAL progress one pair at a time,
 * see {@link BatchExpression#compilePredicate}.
 */
final class BatchJoinPredicate implements QuietCloseable {
    static final int BUILD_MAPPING_SLOT = 4;
    private static final int PROBE_MAPPING_SLOT = BUILD_MAPPING_SLOT + 2;
    private final BatchExpression expression;
    private final LongList mappings = new LongList();
    private final BatchView pairs;

    BatchJoinPredicate(BatchExpression expression, int columns) {
        this.expression = expression;
        pairs = new BatchView(columns);
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeBestEffort(null, pairs);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, expression));
    }

    BatchMapping candidates() {
        return pairs.getIntList(0);
    }

    DirectIntList chain() {
        return pairs.getIntList(3);
    }

    DirectIntList matches() {
        return pairs.getIntList(1);
    }

    void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        pairs.open(context.getMemoryTracker());
        expression.open(input, context);
    }

    BatchView pairs() {
        return pairs;
    }

    /**
     * The probe row of each pair, which a caller that pairs build rows with several probe rows fills, see
     * {@link #selectPairs}.
     */
    BatchMapping probeRows() {
        return pairs.getIntList(2);
    }

    Throwable release(Throwable failure) {
        try {
            pairs.release();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return expression.release(failure);
    }

    /**
     * Selects the {@link #candidates()}, rows of {@code build}, that pass with probe row {@code row}.
     */
    void select(BatchView probe, int row, BatchView build, boolean buildFirst) {
        final int buildColumns = build.getColumnCount();
        mapColumns(build, buildColumns, buildFirst ? 0 : pairs.getColumnCount() - buildColumns, candidates(), PROBE_MAPPING_SLOT);
        select(probe, row, (int) candidates().size(), buildColumns, buildFirst, PROBE_MAPPING_SLOT + mappings.size());
    }

    /**
     * Selects the {@code count} pairs whose build columns, {@code buildColumns} of them, the caller published into
     * {@link #pairs()}, that pass with probe row {@code row}.
     */
    void selectPublished(BatchView probe, int row, int count, int buildColumns, boolean buildFirst) {
        select(probe, row, count, buildColumns, buildFirst, PROBE_MAPPING_SLOT);
    }

    /**
     * Selects the {@code count} pairs whose build columns, {@code buildColumns} of them, the caller published into
     * {@link #pairs()}, and whose probe rows of {@code probe} it wrote to {@link #probeRows()}, that pass.
     */
    void selectPairs(BatchView probe, int count, int buildColumns, boolean buildFirst) {
        assert probeRows().size() == count;
        evaluate(probe, count, buildColumns, buildFirst, PROBE_MAPPING_SLOT);
    }

    private void select(BatchView probe, int row, int count, int buildColumns, boolean buildFirst, int firstSlot) {
        final BatchMapping probeRows = pairs.getIntList(2);
        probeRows.clear();
        for (int i = 0; i < count; i++) {
            probeRows.add(row);
        }
        evaluate(probe, count, buildColumns, buildFirst, firstSlot);
    }

    private void evaluate(BatchView probe, int count, int buildColumns, boolean buildFirst, int firstSlot) {
        assert count == 1 || !expression.hasSavedWaits();
        final BatchMapping probeRows = pairs.getIntList(2);
        mapColumns(probe, pairs.getColumnCount() - buildColumns, buildFirst ? buildColumns : 0, probeRows, firstSlot);
        pairs.setRowCount(count);
        final DirectIntList selected = matches();
        selected.clear();
        try {
            expression.select(pairs, selected);
        } catch (QueryPendingException e) {
            selected.clear();
            throw e;
        }
        expression.clearSavedArguments();
    }

    private void mapColumns(BatchView source, int count, int offset, BatchMapping selected, int firstSlot) {
        mappings.clear();
        for (int i = 0; i < count; i++) {
            final ColumnView target = pairs.getColumn(offset + i);
            target.copyFrom(source.getColumn(i));
            target.selectMapping(selected, pairs, mappings, firstSlot);
        }
    }
}

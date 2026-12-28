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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.window.RowPartitioning;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import org.jetbrains.annotations.Nullable;

/**
 * The GROUP BY of one driver: it groups the rows of its input, or the drivers of the segment below group them, see
 * {@link HashGroups}, and then puts the groups out. A driver of a segment whose morsels hold their groups whole does so for
 * each of its morsels.
 */
final class HashGroupBy implements BatchOperator {
    private final HashGroups groups;
    // no batch refers to the memory of the groups
    private final boolean hasCopies;
    private final HashGroupsReader reader;
    private final @Nullable DriverSegment segment;
    private final GroupSpec spec;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the upstream source whose morsel ordinals delimit single-driver morsel-ordered accumulation, or null
    private @Nullable BatchSource morselSource;
    private int part;
    // the parts of the complete groups, or -1 before
    private int partCount;

    /**
     * {@code segment}: the segment whose drivers group the rows, or null. Takes {@code groups}.
     */
    HashGroupBy(HashGroups groups, @Nullable DriverSegment segment) {
        this.groups = groups;
        this.segment = segment;
        this.spec = groups.getSpec();
        this.hasCopies = !spec.hasVarSizeColumns();
        this.reader = new HashGroupsReader(groups);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        circuitBreaker = executionContext.getCircuitBreaker();
        morselSource = spec.isMorselOrdered() && segment == null ? open.getInputSource() : null;
        partCount = -1;
        if (segment != null) {
            groups.open(open, segment.getActiveDriverCount(), segment.retainsNativePages());
        } else {
            groups.open(open, 1, open.retainsInputPages());
        }
        reader.open(input);
        if (segment != null) {
            segment.deliverLocally(groups);
        }
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
        groups.close();
    }

    /**
     * The groups of a morsel have no row in another, see {@link RowPartitioning}, so they come out as it ends.
     */
    @Override
    public Progress endMorsel(BatchView output) {
        return finish(output) == Progress.HAVE_MORE_OUTPUT ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        assert segment == null : "the drivers of a segment group its rows";
        groups.push(0, morselSource != null ? morselSource.deliveredOrdinal() : 0, input);
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        if (partCount < 0) {
            if (segment == null) {
                groups.complete(circuitBreaker);
            }
            partCount = groups.getPartCount();
            groups.noteWay(this);
            part = 0;
            if (partCount > 0) {
                reader.begin(0);
            }
        }
        if (part == partCount) {
            output.setRowCount(0);
            return Progress.FINISHED;
        }
        if (!reader.next(output)) {
            if (hasCopies) {
                groups.freePart(part);
            }
            if (++part < partCount) {
                reader.begin(part);
            }
        }
        return part < partCount ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return spec.getMetadata().getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return reader.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return reader.newSymbolTable(columnIndex);
    }

    @Override
    public void openMorsel(int ordinal) {
        if (partCount >= 0) {
            groups.restart();
            partCount = -1;
        }
    }

    @Override
    public boolean readsLongBatches() {
        // the kernel cuts a batch into parts, each for less than a call of its own costs
        return true;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        morselSource = null;
        if (segment != null) {
            // the drivers stop before their groups go
            failure = segment.release(failure);
        }
        return groups.release(reader.release(failure));
    }

    @Override
    public long reportedSize(long inputSize) {
        return spec.isSingleGroup() ? 1 : -1;
    }

    @Override
    public long rowBound(long inputBound) {
        return spec.getGroupBound(inputBound);
    }

    @Override
    public BatchTraits traits() {
        return BatchTraits.BLOCKING;
    }
}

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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.griffin.batch.scan.FetchedRows;
import io.questdb.griffin.batch.scan.RowFetch;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;

/**
 * The groups of {@link HashGroups} that a consumer keeps by locator: the frame of a group is its part, and its row there its
 * place among those that a reader of the part returns. The kernel has the groups until the segment that reads them ends, so a
 * consumer that orders them, or picks a few, need not copy more than their locators, and the kernel computes the results of
 * the groups that the consumer emits alone.
 */
final class RetainedGroups implements RetainedRows {
    // A single thread can free fewer bytes before the drivers wake up for it: a megabyte takes 0.1 ms.
    private static final long MIN_FREED_BYTES = 4 << 20;
    // the column of the groups that each published column reads
    private final IntList columns;
    private final @Nullable IntHashSet earlyColumns;
    private final ObjList<Fetch> fetches = new ObjList<>();
    private final HashGroups groups;
    private final SymbolTableSource input;
    // those with a group that the consumer publishes, once it told
    private final IntHashSet keptParts = new IntHashSet();
    // the columns of the groups that the fetches of the execution read, but for those that the consumer copies
    private final IntHashSet located = new IntHashSet();
    private final RowRetention.Publishing publishing;
    private boolean isOpen;
    private @Nullable MemoryTracker tracker;

    /**
     * {@code input}: the rows that the groups have the symbols of. {@code columns}, {@code earlyColumns},
     * {@code publishing}: see {@link RowRetention#retainRows}.
     */
    RetainedGroups(HashGroups groups, SymbolTableSource input, @Nullable IntList columns, @Nullable IntHashSet earlyColumns,
                   RowRetention.Publishing publishing) {
        this.groups = groups;
        this.input = input;
        this.earlyColumns = intersectReadColumns(groups.getSpec(), earlyColumns);
        this.publishing = publishing;
        if (columns != null) {
            this.columns = columns;
        } else {
            this.columns = new IntList();
            for (int i = 0, n = groups.getSpec().getMetadata().getColumnCount(); i < n; i++) {
                this.columns.add(i);
            }
        }
        located.addAll(this.columns);
    }

    @Override
    public void close() {
        Throwable failure = null;
        for (int i = 0, n = fetches.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, fetches.getQuick(i));
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void free(int task) {
        if (!keptParts.contains(task)) {
            groups.freePart(task);
        }
    }

    @Override
    public @Nullable IntHashSet getEarlyColumns() {
        return earlyColumns;
    }

    @Override
    public int getFreeTaskCount() {
        keptParts.clear();
        return groups.getPartBytes() >= MIN_FREED_BYTES ? groups.getPartCount() : 0;
    }

    /**
     * Every column, but for the costly results by which the open sort of all groups orders them: a fetch would compute them
     * again.
     */
    @Override
    public boolean isLocated(int column) {
        return located.contains(columns.getQuick(column));
    }

    @Override
    public boolean isRepublishCheap() {
        return true;
    }

    @Override
    public boolean keep(long locator) {
        final int part = Rows.toPartitionIndex(locator);
        assert part >= 0 && part < groups.getPartCount();
        keptParts.add(part);
        return keptParts.size() < groups.getPartCount();
    }

    @Override
    public RowFetch newFetch(boolean isAppending, @Nullable ExecutionMemory memory) {
        final Fetch fetch = new Fetch(isAppending, memory);
        fetches.add(fetch);
        if (isOpen) {
            fetch.open(tracker);
        }
        return fetch;
    }

    @Override
    public void open(SqlExecutionContext executionContext) {
        tracker = executionContext.getMemoryTracker();
        isOpen = true;
        located.clear();
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (!isCopied(columns.getQuick(i), tracker)) {
                located.add(columns.getQuick(i));
            }
        }
        for (int i = 0, n = fetches.size(); i < n; i++) {
            fetches.getQuick(i).open(tracker);
        }
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        isOpen = false;
        tracker = null;
        keptParts.clear();
        for (int i = 0, n = fetches.size(); i < n; i++) {
            failure = fetches.getQuick(i).release(failure);
        }
        return failure;
    }

    @Override
    public void revisit(long maxCachedBytes) {
    }

    private static @Nullable IntHashSet intersectReadColumns(GroupSpec spec, @Nullable IntHashSet earlyColumns) {
        final IntHashSet readColumns = spec.getReadColumns();
        if (readColumns == null) {
            return earlyColumns;
        }
        if (earlyColumns == null) {
            return readColumns;
        }
        final IntHashSet intersection = new IntHashSet(Math.min(earlyColumns.size(), readColumns.size()));
        for (int i = 0, n = earlyColumns.size(); i < n; i++) {
            final int col = earlyColumns.get(i);
            if (readColumns.contains(col)) {
                intersection.add(col);
            }
        }
        return intersection;
    }

    /**
     * Whether the consumer copies the values of {@code column} of the groups, which it reads once as it orders them. Texts may
     * take as much memory as all values of the groups, which a query with a limit does without.
     */
    private boolean isCopied(int column, @Nullable MemoryTracker tracker) {
        final GroupSpec spec = groups.getSpec();
        return spec.isColumnRead(column) && publishing == RowRetention.Publishing.SORTED && earlyColumns != null
                && earlyColumns.contains(column) && spec.isCostly(column)
                && (!ColumnType.isVarSize(spec.getMetadata().getColumnType(column)) || tracker == null || !tracker.hasLimit());
    }

    private final class Fetch implements RowFetch, QuietCloseable {
        private final IntHashSet read = new IntHashSet();
        private final HashGroupsReader reader;
        private final FetchedRows rows;

        private Fetch(boolean isAppending, @Nullable ExecutionMemory memory) {
            populateReadColumns();
            this.reader = new HashGroupsReader(groups, read, memory != null);
            this.rows = new FetchedRows(isAppending, memory);
        }

        @Override
        public void close() {
            final Throwable failure = reader.release(null);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, rows));
        }

        @Override
        public void add(ColumnView ids, long offset, int from, int count) {
            rows.add(ids, offset, from, count);
        }

        @Override
        public void fetch(BatchView output) {
            rows.setOutput(output);
            rows.readGroups(reader);
            rows.end(output);
        }

        @Override
        public long getHeldBytes() {
            return rows.getCapacity();
        }

        @Override
        public long getListBytes() {
            return FetchedRows.MAPPED_LIST_BYTES;
        }

        @Override
        public long getRowBytes() {
            return rows.getEntryBytes();
        }

        @Override
        public boolean isPending() {
            return false;
        }

        @Override
        public void publish(int c, ColumnView column) {
            final int place = reader.getPlace(columns.getQuick(c));
            if (place < 0) {
                column.ofAbsent();
            } else {
                rows.publish(c, place, column);
            }
        }

        private void populateReadColumns() {
            read.clear();
            final GroupSpec spec = groups.getSpec();
            for (int i = 0, n = located.size(); i < n; i++) {
                final int col = located.get(i);
                if (spec.isColumnRead(col)) {
                    read.add(col);
                }
            }
        }

        private boolean hasMatchingReadColumns() {
            final GroupSpec spec = groups.getSpec();
            int expected = 0;
            for (int i = 0, n = located.size(); i < n; i++) {
                final int col = located.get(i);
                if (spec.isColumnRead(col)) {
                    if (!read.contains(col)) {
                        return false;
                    }
                    expected++;
                }
            }
            return expected == read.size();
        }

        private void open(@Nullable MemoryTracker tracker) {
            if (!hasMatchingReadColumns()) {
                populateReadColumns();
                reader.setColumns(read);
            }
            reader.open(input);
            rows.open(tracker, null, false);
            final GroupSpec spec = groups.getSpec();
            final RecordMetadata metadata = spec.getMetadata();
            for (int i = 0, n = columns.size(); i < n; i++) {
                if (isLocated(i)) {
                    final int source = columns.getQuick(i);
                    if (spec.isColumnRead(source)) {
                        final int type = metadata.getColumnType(source);
                        rows.addColumn(i, source, type, ColumnType.isSymbol(type) ? reader.getSymbolTable(source) : null);
                    }
                }
            }
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            try {
                rows.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            return reader.release(failure);
        }
    }
}

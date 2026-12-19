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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.function.LongConsumer;

/**
 * Locators of retained rows. A row names a page and its physical row there: a retained input batch (positive), the
 * owner's copy (zero), or the locator of a row of a scan, whose columns a {@link RowFetch} publishes (negative). A page
 * references the variable-size columns of
 * its batch that read storage with an owner, or native pages the input keeps mapped, and share one row mapping; those
 * of a second mapping, such as the columns a stage computed next to those it passed on, are at the row's secondary row
 * of a second page of the batch. The other columns, fixed-size and cheap to copy or of a further mapping, are at the
 * row's copy row of the copy. A row of the copy keeps every column there. The copy keeps a row error with its value, so the error
 * reaches only a reader of the value, and a page reads its values only for the rows that are published.
 * <p>
 * The pages hold each distinct owner of the storage they read once, and count its capacity once, however many pages
 * read it. An owner stays while the rows that read it justify its capacity, {@link #OWNER_SHARE} times the bytes copies
 * of those rows would take, which the slack of a buffer written whole never passes. Storage that holds far more than
 * the rows read is let go: once the capacity owners hold past what their rows justify exceeds
 * {@link #MIN_COMPACTION_CAPACITY}, the rows that read those owners move to the copy, and their pages release the
 * storage. As rows append, the pages therefore hold at most {@link #OWNER_SHARE} times what copies of the rows they
 * reference would take, and that bound, past what a compaction could not free. A compaction of the rows counts the rows
 * of each owner anew, without the rows it dropped. A row moves to the copy at most once between two compactions of the
 * rows.
 * <p>
 * Rows that several lanes appended, each with a copy of its own, can be adopted into one set in any order: each lane's
 * copy becomes a page of the set, and the lane's pages keep their copied columns there.
 * <p>
 * A publish takes {@link #NULL_ROW} for a row that is NULL in every column, the NULL-extended row of an outer join.
 * Rows opened with their copy keep a NULL row as the copy's first row, so that NULL rows map onto the copy with the
 * rows it holds; other rows publish a NULL run of the column's type, or an all-NULL column.
 * <p>
 * Rows opened with {@link Policy#LOCATE} keep each row of a batch whose scan retains its rows by its locator, see
 * {@link RetainedRows}: the located columns stay in the files the scan read them from, and a publish reads them back
 * through the publishing thread's fetch, see {@link #publish(long, int, BatchView, BatchView, int, int, RowFetch)};
 * the other columns move to the copy, whose row the locator row keeps. Such a row holds no storage of its batch, so
 * the batches its rows came from are free to go as soon as they are appended. A row whose locator names a frame alone
 * keeps no copy row: every column of it is published from the frames, see {@link #gather}.
 * <p>
 * Rows opened with {@link Policy#PIN_THEN_LOCATE} pin the storage of their batches as {@link Policy#PIN} does, up to
 * their share of the query's memory limit, see {@link QueryBudget#getPinningRowsByteLimit()}; past it, the rows of
 * the pages that hold capacity become rows kept by locator, whose located columns the publishes read back, rather than
 * copies: such rows keep the row id of each row of a page while they are open. Several threads publish such rows at
 * once, each through a {@link Fetcher} of its own, see {@link #publishAll(long, int, BatchView, BatchView, int, int, Fetcher)}.
 */
final class BatchPageRows implements QuietCloseable {
    /**
     * The row of a publish that is NULL in every column.
     */
    static final int NULL_ROW = -1;
    private static final int COPY = 0;
    // retained capacity past what the rows that read it justify, which the rows keep before they move to the copy
    private static final long MIN_COMPACTION_CAPACITY = 1L << 20;
    // an owner holds at most this many times the bytes copies of the rows that read it would take, see excessOf()
    private static final int OWNER_SHARE = 4;
    // where a located column of a row kept by locator reads in a publish: the fetcher's batch of the rows it read back
    private static final int FETCHED_SOURCE = -2;
    // where a NULL row of a publish reads its columns when the copy holds no NULL row
    private static final int NULL_SOURCE = -1;
    // reads NULL of any type at every row
    private final ColumnView absent = new ColumnView();
    private final IntList columnTypes = new IntList();
    private final DirectIntList copyRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final BatchView copySource;
    // per column, 1 where rows of LOCATE keep it by locator, see #open
    private final IntList locatedColumns = new IntList();
    // the locators of the rows a publish reads back, in its order
    private final DirectLongList locators = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    // per entry of the owners, the bytes copies of the rows that read the owner would take
    private final LongList ownerReferences = new LongList();
    // the distinct owners of the storage the pages read, each holding one reference
    private final OwnerTally owners = new OwnerTally();
    private final ObjList<Page> pages = new ObjList<>();
    // the registration of the rows as a store that pins the storage of its batches, while an execution that demotes its
    // pins runs under a tracker, see Policy#PIN_THEN_LOCATE
    private final QueryBudget.Handle pinning = new QueryBudget.Handle(QueryBudget.Kind.PINNING_ROWS);
    private final DirectLongList refs = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final IntList retainedPages = new IntList();
    // per row, while the rows demote their pins, the locator of a row of a batch with row ids, -1 for another, see
    // Policy#PIN_THEN_LOCATE
    private final DirectLongList rowLocators = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final DirectIntList runRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final BatchView runSource;
    private final DirectIntList secondaryRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final BatchView staged;
    private final DirectLongList winners = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private boolean canReferenceNativePages;
    // the excess capacity that a compaction of the pages needs at the least, past what compactions could not free
    private long compactionExcess;
    // the rows of the copy before those of the rows: 1 when its first row is the NULL row, else 0
    private int copyBase;
    // the test hook of the execution's engine that receives the bytes of each copy, see BatchTestHooks#setRetainedCopyObserver
    private @Nullable LongConsumer copyObserver;
    // the rows of pages that held capacity which became rows kept by locator past the share of the open execution
    private long demotedRows;
    // every row is the row of the copy at its own index, after the copy's NULL row when it holds one, so the rows of a
    // publish map onto the copy as they are
    private boolean isCopyIndexed = true;
    // whether the open execution keeps the rows of pages past its share by locator, see Policy#PIN_THEN_LOCATE
    private boolean isDemoting;
    // whether the open execution keeps the rows of batches with row ids by locator, see Policy#LOCATE
    private boolean isLocating;
    // the page the last append referenced, 0 for none
    private int lastPage;
    // the times the rows of the execution moved to the copy from storage that held far more than them, see
    // compactOwnersIfDue
    private long ownerCompactions;
    private int pageCount;
    // the capacity the owners hold past what the rows that read them justify, see excessOf()
    private long excessBytes;
    // the most capacity the owners of the storage the pages read held at once in the open execution
    private long peakOwnerCapacity;
    // the most capacity the owners held once an append had moved the rows past the share, see Policy#PIN_THEN_LOCATE
    private long peakPinnedCapacity;
    // the bytes the test hooks of the engine let the rows pin in place of their share, -1 for their share
    private long pinShareOverride = -1;
    // the pages and rows before these read only owners their rows justify, until the rows compact
    private int uncompactedPage;
    private int uncompactedRow;

    BatchPageRows(RecordMetadata metadata) {
        final int columnCount = metadata.getColumnCount();
        for (int i = 0; i < columnCount; i++) {
            columnTypes.add(metadata.getColumnType(i));
        }
        locatedColumns.setAll(columnCount, 0);
        copySource = new BatchView(columnCount, 1);
        runSource = new BatchView(columnCount, 1);
        staged = new BatchView(columnCount);
    }

    static boolean hasWideColumns(RecordMetadata metadata) {
        for (int i = 0; i < metadata.getColumnCount(); i++) {
            if (ColumnType.isVarSize(metadata.getColumnType(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Adopts the pages of a lane and its copy, whose rows {@link #adoptRows} then appends, and returns the page of the
     * copy. Takes their descriptors and holds the storage they read; the lane and its copy keep owning their copies until
     * these rows are released.
     */
    int adoptPages(BatchPageRows lane, BatchView laneCopy) {
        // the rows the lane keeps by locator read the columns it locates back
        locatedColumns.clear();
        locatedColumns.addAll(lane.locatedColumns);
        final Page copyPage = nextPage();
        copyPage.ofCopy(laneCopy);
        final int copyIndex = pageCount;
        for (int i = 0; i < lane.pageCount; i++) {
            final Page lanePage = lane.pages.getQuick(i);
            final Page page = nextPage();
            page.ofAdopted(lanePage, copyIndex, lanePage.secondaryPage == 0 ? 0 : copyIndex + lanePage.secondaryPage);
            hold(page);
        }
        return copyIndex;
    }

    /**
     * Appends rows {@code [lo, hi)} of a lane whose pages {@link #adoptPages} adopted from page {@code copyIndex} on.
     */
    void adoptRows(BatchPageRows lane, int lo, int hi, int copyIndex) {
        isCopyIndexed = false;
        reserve(hi - lo);
        for (int row = lo; row < hi; row++) {
            final long ref = lane.refs.get(row);
            final int page = Numbers.decodeHighInt(ref);
            if (page < 0) {
                // a row the lane keeps by locator keeps its other columns in the lane's copy, the page its secondary row
                // names, see locatedCopyPage
                assert lane.locatedCopyPage(row) == COPY;
                refs.add(ref);
                secondaryRows.add(copyIndex);
            } else {
                refs.add(Numbers.encodeLowHighInts(Numbers.decodeLowInt(ref), copyIndex + page));
                secondaryRows.add(lane.secondaryRows.get(row));
            }
            copyRows.add(lane.copyRows.get(row));
        }
    }

    void append(BatchView input, int lo, int hi, BatchCopier copier, BatchView copy) {
        append(input, lo, hi, copier, copy, false);
    }

    /**
     * Appends rows {@code [lo, hi)} of the input, referencing the storage of its variable-size columns where it can and
     * copying the rest. With {@code defer}, the input is a scan that keeps its frames for {@link #gather}: a batch that
     * reads no native page keeps its rows' scan row ids, since its decoded frame holds only the columns the scan reads
     * first.
     */
    void append(BatchView input, int lo, int hi, BatchCopier copier, BatchView copy, boolean defer) {
        reserve(hi - lo);
        if (isDemoting) {
            final boolean hasRowIds = input.hasRowIds() && input.deferredProjection == null;
            for (int i = lo; i < hi; i++) {
                rowLocators.add(hasRowIds ? RetainedRows.locator(input, i) : -1);
            }
        }
        if (isLocating && input.hasRowIds() && input.deferredProjection == null) {
            assert !defer;
            appendLocated(input, lo, hi, copier, copy);
            return;
        }
        // rows that keep columns by locator keep no storage of their batches: a batch without row ids is copied
        final ColumnView physical = isLocating ? null : physicalMapping(input, defer);
        if (physical == null && defer) {
            isCopyIndexed = false;
            for (int i = lo; i < hi; i++) {
                refs.add(locatorRef(RetainedRows.locator(input, i)));
                copyRows.add(-1);
                secondaryRows.add(-1);
            }
            return;
        }
        if (physical == null) {
            final long copied = copiedBytes(copy, input);
            final int first = copy.getRowCount();
            assert !isCopyIndexed || first == size() + copyBase;
            copier.append(input, lo, hi, copy);
            for (int i = lo; i < hi; i++) {
                refs.add(first + i - lo);
                copyRows.add(first + i - lo);
                secondaryRows.add(-1);
            }
            observeCopy(copy, input, copied);
            return;
        }
        isCopyIndexed = false;
        final ColumnView secondary = defer ? null : secondaryMapping(input, physical);
        Page page = lastPage > 0 ? pages.getQuick(lastPage - 1) : null;
        if (page == null || !page.isSame(input, physical, secondary, defer)) {
            page = nextPage();
            lastPage = pageCount;
            page.of(input, physical, secondary, defer);
            hold(page);
            if (secondary != null) {
                final Page columns = nextPage();
                columns.ofSecondary(input, physical, secondary);
                page.secondaryPage = pageCount;
                hold(columns);
            }
        }
        int copyRow = -1;
        if (page.hasCopiedColumns) {
            copyRow = copy.getRowCount();
            for (int i = 0, n = copySource.getColumnCount(); i < n; i++) {
                final ColumnView column = copySource.getColumn(i);
                if (page.isCopied(i)) {
                    column.copyFrom(input.getColumn(i));
                } else {
                    column.ofAbsent();
                }
            }
            copySource.setRowCount(input.getRowCount());
            final long copied = copiedBytes(copy, copySource);
            copier.append(copySource, lo, hi, copy);
            observeCopy(copy, copySource, copied);
        }
        for (int i = lo; i < hi; i++) {
            refs.add(Numbers.encodeLowHighInts((int) physical.mappedRow(i), lastPage));
            copyRows.add(copyRow < 0 ? -1 : copyRow + i - lo);
            secondaryRows.add(secondary != null ? (int) secondary.mappedRow(i) : -1);
        }
        if (page.isCompactable) {
            for (int c = 0, n = columnTypes.size(); c < n; c++) {
                if (page.isCapacityColumn.getQuick(c) != 0) {
                    final ColumnView column = input.getColumn(c);
                    reference(column, BatchCopier.copyBytes(column, columnTypes.getQuick(c), lo, hi));
                }
            }
            compactOwnersIfDue(copier, copy);
        }
        peakPinnedCapacity = Math.max(peakPinnedCapacity, owners.capacity());
    }

    @Override
    public void close() {
        release();
        Misc.freeObjList(pages);
        pages.clear();
        copySource.close();
        runSource.close();
        staged.close();
    }

    /**
     * Keeps the rows whose slot is non-negative, numbering them in order: their copy rows move to the spare batch,
     * which the owner then uses as the copy, and the pages nothing references any more release their storage.
     */
    void compact(DirectIntList slots, BatchCopier copier, BatchView copy, BatchView spare) {
        copier.clear(spare);
        if (copyBase > 0) {
            appendNullRow(copier, spare);
        }
        int retained = 0;
        int runLo = -1;
        int runHi = -1;
        isCopyIndexed = true;
        for (int row = 0, n = size(); row < n; row++) {
            if (slots.get(row) >= 0) {
                long ref = refs.get(row);
                isCopyIndexed &= Numbers.decodeHighInt(ref) == COPY;
                assert Numbers.decodeHighInt(ref) >= 0 || locatedCopyPage(row) == COPY;
                int copyRow = copyRows.get(row);
                // the copy's NULL row stays the first row of the spare, which a row that reads no column of its copy names
                if (copyRow >= copyBase && isInCopy(ref)) {
                    if (copyRow != runHi) {
                        appendRun(copier, copy, runLo, runHi, spare);
                        runLo = runHi = copyRow;
                    }
                    runHi++;
                    copyRow = spare.getRowCount() + copyRow - runLo;
                    if (Numbers.decodeHighInt(ref) == COPY) {
                        ref = copyRow;
                    }
                }
                refs.set(retained, ref);
                copyRows.set(retained, copyRow);
                secondaryRows.set(retained, secondaryRows.get(row));
                if (isDemoting) {
                    rowLocators.set(retained, rowLocators.get(row));
                }
                slots.set(row, retained++);
            }
        }
        appendRun(copier, copy, runLo, runHi, spare);
        refs.setPos(retained);
        copyRows.setPos(retained);
        secondaryRows.setPos(retained);
        if (isDemoting) {
            rowLocators.setPos(retained);
        }
        dropUnreferencedPages(0, 0);
        uncompactedRow = 0;
        uncompactedPage = 0;
        compactionExcess = 0;
        // the rows of the owners count anew, which superseded rows no longer read
        for (int entry = 0, n = owners.entryCount(); entry < n; entry++) {
            ownerReferences.setQuick(entry, 0);
        }
        for (int row = 0; row < retained; row++) {
            final long ref = refs.get(row);
            final int page = Numbers.decodeHighInt(ref);
            if (page > 0 && pages.getQuick(page - 1).isCompactable) {
                final Page source = pages.getQuick(page - 1);
                final int physicalRow = Numbers.decodeLowInt(ref);
                final int secondaryRow = secondaryRows.get(row);
                for (int c = 0, n = columnTypes.size(); c < n; c++) {
                    if (source.isCapacityColumn.getQuick(c) != 0) {
                        final boolean isPrimary = source.isReferenced.getQuick(c) != 0;
                        final ColumnView column = (isPrimary ? source : pages.getQuick(source.secondaryPage - 1)).view.getColumn(c);
                        final int at = isPrimary ? physicalRow : secondaryRow;
                        final int entry = owners.entryOf(column.getDataOwner());
                        ownerReferences.setQuick(entry, ownerReferences.getQuick(entry) + BatchCopier.copyBytes(column, columnTypes.getQuick(c), at, at + 1));
                    }
                }
            }
        }
        // an owner whose rows the compaction superseded gives way to copies of the few rows left at the next append
        excessBytes = 0;
        for (int entry = 0, n = owners.entryCount(); entry < n; entry++) {
            if (owners.isCounted(entry)) {
                excessBytes += excessOf(entry);
            }
        }
    }

    /**
     * Publishes the rows of {@code slots} that name frames of the scan whose rows {@code fetch} publishes, up to the
     * first that does not, and returns their count.
     */
    int gather(RowFetch fetch, long slots, int count, BatchView output) {
        winners.clear();
        winners.ensureCapacity(count);
        for (int i = 0; i < count; i++) {
            final long ref = refs.get(Unsafe.getInt(slots + ((long) i << 2)));
            if (Numbers.decodeHighInt(ref) >= 0) {
                break;
            }
            winners.add(locatorOf(ref));
        }
        final int rows = (int) winners.size();
        fetch.fetch(winners, 0, rows, output, 0, 0);
        return rows;
    }

    /**
     * Binds one execution, as {@link #open(SqlExecutionContext, boolean, RetainedRows, Policy)} does with
     * {@link Policy#PIN}.
     */
    void open(SqlExecutionContext executionContext, boolean canReferenceNativePages) {
        open(executionContext, canReferenceNativePages, null, Policy.PIN);
    }

    /**
     * Binds one execution: its tracker, and the copy observer of its engine. {@code canReferenceNativePages}: the
     * input's native pages that have no owner stay mapped until the owner releases these rows. {@code retained}: the
     * rows of the scan the input batches come from, which name their rows by locator, or null; with {@link Policy#LOCATE}
     * the rows of a batch with row ids keep the columns {@code retained} locates by locator, which a publish reads back
     * through a fetch of {@code retained}, and so do the rows that {@link Policy#PIN_THEN_LOCATE} moves past their share.
     */
    void open(SqlExecutionContext executionContext, boolean canReferenceNativePages, @Nullable RetainedRows retained, Policy policy) {
        assert policy == Policy.PIN || retained != null;
        assert pinning.getBudget() == null : "rows opened twice";
        final MemoryTracker tracker = executionContext.getMemoryTracker();
        this.canReferenceNativePages = canReferenceNativePages;
        isLocating = policy == Policy.LOCATE;
        isDemoting = policy == Policy.PIN_THEN_LOCATE;
        if (isLocating || isDemoting) {
            for (int i = 0, n = columnTypes.size(); i < n; i++) {
                locatedColumns.setQuick(i, retained.isLocated(i) ? 1 : 0);
            }
        }
        if (isDemoting && tracker != null && tracker.hasLimit()) {
            tracker.getBudget().register(pinning);
        }
        copyBase = 0;
        demotedRows = 0;
        ownerCompactions = 0;
        peakOwnerCapacity = 0;
        peakPinnedCapacity = 0;
        copyObserver = executionContext.getCairoEngine().getBatchTestHooks().getRetainedCopyObserver();
        pinShareOverride = executionContext.getCairoEngine().getBatchTestHooks().getPinShare();
        winners.setMemoryTracker(tracker);
        refs.setMemoryTracker(tracker);
        copyRows.setMemoryTracker(tracker);
        secondaryRows.setMemoryTracker(tracker);
        rowLocators.setMemoryTracker(tracker);
        runRows.setMemoryTracker(tracker);
        locators.setMemoryTracker(tracker);
        staged.open(tracker);
    }

    /**
     * Binds one execution, as {@link #open(SqlExecutionContext, boolean)} does, for rows whose copy is {@code copy},
     * which it clears and whose first row it makes the NULL row, which {@link #NULL_ROW} reads.
     */
    void open(SqlExecutionContext executionContext, boolean canReferenceNativePages, BatchCopier copier, BatchView copy) {
        open(executionContext, canReferenceNativePages, null, Policy.PIN, copier, copy);
    }

    /**
     * Binds one execution, as {@link #open(SqlExecutionContext, boolean, RetainedRows, Policy)} does, for rows whose
     * copy is {@code copy}, which it clears and whose first row it makes the NULL row, which {@link #NULL_ROW} reads.
     */
    void open(SqlExecutionContext executionContext, boolean canReferenceNativePages, @Nullable RetainedRows retained, Policy policy,
              BatchCopier copier, BatchView copy) {
        open(executionContext, canReferenceNativePages, retained, policy);
        copier.clear(copy);
        appendNullRow(copier, copy);
        copyBase = 1;
    }

    /**
     * The bytes the lists of the locators of the rows hold.
     */
    long getLocatorBytes() {
        return (refs.getCapacity() + rowLocators.getCapacity()) * Long.BYTES + (copyRows.getCapacity() + secondaryRows.getCapacity()) * Integer.BYTES;
    }

    /**
     * The rows of the open execution that moved from the storage of their batches to their locators past the share, see
     * {@link Policy#PIN_THEN_LOCATE}.
     */
    long getDemotedRows() {
        return demotedRows;
    }

    /**
     * The times the rows of the open execution moved to the copy from the storage they read, as it held far more than
     * copies of them would take.
     */
    long getOwnerCompactions() {
        return ownerCompactions;
    }

    /**
     * The most capacity of the storage of their input batches that the rows of the open execution held in place at
     * once.
     */
    long getPeakOwnerCapacity() {
        return peakOwnerCapacity;
    }

    /**
     * The most capacity of the storage of their input batches that the rows of the open execution held in place once
     * an append had moved them to the copy or to their locators as their storage or their share asked, see
     * {@link Policy#PIN_THEN_LOCATE}.
     */
    long getPeakPinnedCapacity() {
        return peakPinnedCapacity;
    }

    int pageOf(int row) {
        return Numbers.decodeHighInt(refs.get(row));
    }

    /**
     * The rows from {@code row} on, at most {@code count} of them, that lie on the page of {@code row}, the copy or scan
     * frames: rows that {@link #publish} or {@link #gather} can publish together, mapping a page's columns onto the output.
     */
    int pageRunLength(int row, int count) {
        final int page = pageOf(row);
        int length = 1;
        while (length < count && (page < 0 ? pageOf(row + length) < 0 : pageOf(row + length) == page)) {
            length++;
        }
        return length;
    }

    /**
     * Publishes the columns of the rows of {@code slots}, up to the first that names a scan frame, into the output from
     * column {@code offset} on, and returns their count. A slot of {@link #NULL_ROW} publishes NULL in every column. A
     * column whose rows all lie on one page, or all in the copy, maps onto it; one whose rows are all NULL rows is an
     * all-NULL column; any other is gathered into an output buffer. Either keeps the error of a row for its reader. The
     * output's index lists {@code mappingSlot} and the one after it receive the rows' physical and copy rows. Only reads
     * what appending fixed, so threads can publish from these rows at once.
     */
    int publish(long slots, int count, BatchView copy, BatchView output, int offset, int mappingSlot) {
        return publish(slots, count, copy, output, offset, mappingSlot, (RowFetch) null);
    }

    /**
     * Publishes the rows of {@code slots} as {@link #publish(long, int, BatchView, BatchView, int, int)} does, and, with a
     * {@code fetch} of the rows' {@link RetainedRows}, those that keep their located columns by locator, see
     * {@link Policy#LOCATE}: a publish takes the rows from the first on that are of the same kind, located or not,
     * and the fetch publishes their located columns through the output's index list {@code mappingSlot + 2}. A fetch
     * that waits throws {@link io.questdb.griffin.QueryPendingException}, before the publish changes anything but the
     * output, and the caller publishes the same rows again once the wait fires, see {@link RowFetch#fetch}.
     */
    int publish(long slots, int count, BatchView copy, BatchView output, int offset, int mappingSlot, @Nullable RowFetch fetch) {
        if (fetch != null && count > 0 && isLocatedRow(slot(slots, 0))) {
            return publishLocated(slots, count, copy, output, offset, mappingSlot, fetch);
        }
        return publishPaged(slots, count, copy, output, offset, mappingSlot, null);
    }

    /**
     * Publishes the {@code count} rows of {@code slots}, as {@link #publish(long, int, BatchView, BatchView, int, int)}
     * does, whatever their kind, through {@code fetcher}, one thread's own, so that threads can publish from these rows
     * at once. The rows kept by locator, see {@link Policy}, read their located columns back into the fetcher's batch,
     * each distinct row once: when every row of the publish is kept by locator or NULL, a located column of the output
     * holds each distinct value once, and maps its rows onto them through the index list {@code mappingSlot}, which no
     * row reads otherwise; next to rows of the pages, it gathers the value of each row. A fetch that waits throws
     * {@link io.questdb.griffin.QueryPendingException}, before the publish changes anything but the output and the
     * fetcher, and the caller publishes the same rows again once the wait fires, see {@link RowFetch#fetch}. The fetcher
     * then tells the bytes of the values the publish gathered into the output, see {@link Fetcher#getPublishedBytes}.
     */
    void publishAll(long slots, int count, BatchView copy, BatchView output, int offset, int mappingSlot, Fetcher fetcher) {
        fetcher.publishedBytes = 0;
        int located = 0;
        int nullRows = 0;
        for (int i = 0; i < count; i++) {
            final int row = slot(slots, i);
            if (row == NULL_ROW) {
                nullRows++;
            } else if (isLocatedRow(row)) {
                located++;
            }
        }
        if (located == 0) {
            final int published = publishPaged(slots, count, copy, output, offset, mappingSlot, fetcher);
            assert published == count;
            return;
        }
        final int distinct = fetchDistinct(slots, count, located, fetcher);
        final BatchMapping physicalRows = output.getIntList(mappingSlot);
        final BatchMapping copiedRows = output.getIntList(mappingSlot + 1);
        physicalRows.clear();
        copiedRows.clear();
        mapRows(slots, count, physicalRows, copiedRows, true);
        BatchMapping fetchedRows = null;
        if (located + nullRows == count) {
            // no row lies on a page, so no column maps onto the physical rows: the list maps the rows onto the distinct
            // rows, and NULL rows onto a NULL row after them
            fetchedRows = physicalRows;
            fetchedRows.clear();
            for (int i = 0; i < count; i++) {
                fetchedRows.add(slot(slots, i) == NULL_ROW ? distinct : fetcher.fetchedRows.get(i));
            }
        }
        publishColumns(slots, count, copy, output, offset, physicalRows, copiedRows, fetcher, fetchedRows, nullRows > 0);
    }

    void release() {
        Throwable failure = null;
        for (int i = 0; i < pageCount; i++) {
            final Page page = pages.getQuick(i);
            failure = unhold(page, failure);
            page.clear();
        }
        pageCount = 0;
        lastPage = 0;
        copyBase = 0;
        isCopyIndexed = true;
        isLocating = false;
        isDemoting = false;
        final QueryBudget budget = pinning.getBudget();
        if (budget != null) {
            budget.unregister(pinning);
        }
        owners.clear();
        ownerReferences.clear();
        excessBytes = 0;
        compactionExcess = 0;
        uncompactedPage = 0;
        uncompactedRow = 0;
        winners.close();
        refs.close();
        copyRows.close();
        secondaryRows.close();
        rowLocators.close();
        runRows.close();
        locators.close();
        failure = staged.release(failure);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Sets the capacity of the locators to {@code rows}, at least their count: they take the memory of that many rows
     * and no more, whatever their lists grew to before.
     */
    void setCapacity(int rows) {
        assert rows >= size();
        if (rows > 0) {
            refs.setCapacity(rows);
            copyRows.setCapacity(rows);
            secondaryRows.setCapacity(rows);
            if (isDemoting) {
                rowLocators.setCapacity(rows);
            }
        }
    }

    int size() {
        return Math.toIntExact(refs.size());
    }

    /**
     * Appends the copy rows {@code [lo, hi)} to the spare batch.
     */
    private static void appendRun(BatchCopier copier, BatchView copy, int lo, int hi, BatchView spare) {
        if (lo < hi) {
            copier.append(copy, lo, hi, spare);
        }
    }

    /**
     * Whether a slot of the {@code count} slots at {@code slots} is {@link #NULL_ROW}.
     */
    private static boolean hasNullRow(long slots, int count) {
        for (int i = 0; i < count; i++) {
            if (slot(slots, i) == NULL_ROW) {
                return true;
            }
        }
        return false;
    }

    private static boolean isSameMapping(ColumnView a, ColumnView b) {
        return a.getIndexAddress() == b.getIndexAddress() && a.getIdentityStart() == b.getIdentityStart()
                && a.getIdentityStep() == b.getIdentityStep();
    }

    /**
     * The locator of a row whose ref names it by locator, see {@link #locatorRef}.
     */
    private static long locatorOf(long ref) {
        return ref & Long.MAX_VALUE;
    }


    /**
     * The ref of a row named by {@code locator}: its sign makes the page of the row, the ref's high int, negative.
     */
    private static long locatorRef(long locator) {
        assert locator >= 0;
        return locator | Long.MIN_VALUE;
    }

    private static int slot(long slots, int i) {
        return Unsafe.getInt(slots + ((long) i << 2));
    }

    /**
     * Appends a row that is NULL in every column to the copy.
     */
    private void appendNullRow(BatchCopier copier, BatchView copy) {
        for (int i = 0, n = copySource.getColumnCount(); i < n; i++) {
            copySource.getColumn(i).ofAbsent();
        }
        copySource.setRowCount(1);
        copier.append(copySource, 0, 1, copy);
    }

    /**
     * Whether a page can reference column {@code c} of {@code input} after the input moves on: a variable-size column
     * whose storage has an owner the rows can hold, or a native page the input keeps mapped. With {@code defer}, only
     * native pages: a decoded frame of a scan that keeps its frames holds only the columns the scan reads first. Rows
     * that move to their locators past their share copy the columns of a batch with row ids that their retained rows do
     * not locate, so that its page references located columns alone and its rows can move, see
     * {@link Policy#PIN_THEN_LOCATE}.
     */
    private boolean canReference(BatchView input, int c, boolean defer) {
        final ColumnView column = input.getColumn(c);
        if (!ColumnType.isVarSize(columnTypes.getQuick(c)) || column.getLayout() == ColumnView.LAYOUT_ABSENT || column.getRecordFields() != null
                || isDemoting && input.hasRowIds() && locatedColumns.getQuick(c) == 0) {
            return false;
        }
        final boolean isNativePage = canReferenceNativePages && column.isNativePage();
        return defer ? isNativePage : isNativePage || column.getDataOwner() != null;
    }

    /**
     * Appends rows {@code [lo, hi)} of a batch whose rows carry the row ids of a retaining scan by their locators, and
     * copies the columns that are not located; the copy holds a NULL in each located column.
     */
    private void appendLocated(BatchView input, int lo, int hi, BatchCopier copier, BatchView copy) {
        isCopyIndexed = false;
        for (int i = 0, n = copySource.getColumnCount(); i < n; i++) {
            final ColumnView column = copySource.getColumn(i);
            if (locatedColumns.getQuick(i) != 0) {
                column.ofAbsent();
            } else {
                column.copyFrom(input.getColumn(i));
            }
        }
        copySource.setRowCount(input.getRowCount());
        final int copyRow = copy.getRowCount();
        final long copied = copiedBytes(copy, copySource);
        copier.append(copySource, lo, hi, copy);
        observeCopy(copy, copySource, copied);
        for (int i = lo; i < hi; i++) {
            refs.add(locatorRef(RetainedRows.locator(input, i)));
            copyRows.add(copyRow + i - lo);
            secondaryRows.add(-1);
        }
    }

    /**
     * Moves the rows of the pages that read owners their rows do not justify to {@code copy}, once those owners hold
     * more than {@link #MIN_COMPACTION_CAPACITY} past what their rows justify, and past what the last compaction could
     * not free, and releases the storage of those pages. The rows on other pages keep their owners: the rows that read an
     * owner only grow until the rows compact, so an owner they justify stays justified. Rows that demote their pins, see
     * {@link Policy#PIN_THEN_LOCATE}, move to their locators rather than to the copy, and once the owners hold more than
     * the share of the rows, the rows of every page that holds capacity move.
     */
    private void compactOwnersIfDue(BatchCopier copier, BatchView copy) {
        final boolean isOverShare = isDemoting && owners.capacity() > pinShare();
        if (!isOverShare && excessBytes <= Math.max(MIN_COMPACTION_CAPACITY, compactionExcess)) {
            return;
        }
        for (int row = uncompactedRow, n = size(); row < n; ) {
            final int page = Numbers.decodeHighInt(refs.get(row));
            int hi = row + 1;
            while (hi < n && Numbers.decodeHighInt(refs.get(hi)) == page) {
                hi++;
            }
            if (page > 0 && (isOverShare ? pages.getQuick(page - 1).isCompactable : isExcessive(pages.getQuick(page - 1)))) {
                if (pages.getQuick(page - 1).isDemotable) {
                    demoteRun(row, hi);
                } else {
                    copyRun(pages.getQuick(page - 1), row, hi, copier, copy);
                }
            }
            row = hi;
        }
        dropUnreferencedPages(uncompactedRow, uncompactedPage);
        uncompactedRow = size();
        uncompactedPage = pageCount;
        compactionExcess = excessBytes + MIN_COMPACTION_CAPACITY;
        ownerCompactions++;
    }

    /**
     * The capacity owner {@code entry} holds past what the rows that read it justify, {@link #OWNER_SHARE} times the
     * bytes copies of those rows would take.
     */
    private long excessOf(int entry) {
        return Math.max(0, owners.capacityOf(entry) - OWNER_SHARE * ownerReferences.getQuick(entry));
    }

    /**
     * The bytes of the variable-size columns of the copy that {@code source} has values for, or evaluates.
     */
    private long copiedBytes(BatchView copy, BatchView source) {
        if (copyObserver == null) {
            return 0;
        }
        long bytes = 0;
        for (int i = 0, n = copy.getColumnCount(); i < n; i++) {
            final ColumnView column = copy.getColumn(i);
            if (column.getAuxAddress() != 0 && (source.deferredProjection != null || source.getColumn(i).getLayout() != ColumnView.LAYOUT_ABSENT)) {
                bytes += column.getDataSize() + column.getAuxSize();
            }
        }
        return bytes;
    }

    /**
     * Copies rows {@code [lo, hi)}, which lie on {@code page}, to the copy and makes them rows of the copy.
     */
    private void copyRun(Page page, int lo, int hi, BatchCopier copier, BatchView copy) {
        final int count = hi - lo;
        runRows.clear();
        if (runRows.getCapacity() < count) {
            runRows.setCapacity(count);
        }
        for (int row = lo; row < hi; row++) {
            runRows.add(Numbers.decodeLowInt(refs.get(row)));
        }
        final Page columns = page.secondaryPage != 0 ? pages.getQuick(page.secondaryPage - 1) : null;
        if (page.hasCopiedColumns) {
            // appending to the copy can move the values the copy keeps for these rows, so they go through the stage
            for (int c = 0, n = copySource.getColumnCount(); c < n; c++) {
                final ColumnView column = copySource.getColumn(c);
                if (page.isCopied(c)) {
                    column.copyFrom(copy.getColumn(c));
                    column.mapIndexed(copyRows.getAddress() + ((long) lo << 2));
                } else {
                    column.ofAbsent();
                }
            }
            copySource.setRowCount(count);
            copier.clear(staged);
            copier.append(copySource, 0, count, staged);
        }
        for (int c = 0, n = runSource.getColumnCount(); c < n; c++) {
            final ColumnView column = runSource.getColumn(c);
            if (page.isReferenced.getQuick(c) != 0) {
                column.copyFrom(page.view.getColumn(c));
                column.mapIndexed(runRows.getAddress());
            } else if (columns != null && columns.isReferenced.getQuick(c) != 0) {
                column.copyFrom(columns.view.getColumn(c));
                column.mapIndexed(secondaryRows.getAddress() + ((long) lo << 2));
            } else {
                column.copyFrom(staged.getColumn(c));
            }
        }
        runSource.setRowCount(count);
        final int first = copy.getRowCount();
        final long copied = copiedBytes(copy, runSource);
        copier.append(runSource, 0, count, copy);
        observeCopy(copy, runSource, copied);
        for (int i = 0; i < count; i++) {
            refs.set(lo + i, first + i);
            copyRows.set(lo + i, first + i);
            secondaryRows.set(lo + i, -1);
        }
    }

    /**
     * Makes rows {@code [lo, hi)}, which lie on a page whose columns the rows locate, see {@link Page#isDemotable}, rows
     * kept by locator: the copy keeps their other columns at their copy rows already, and a row whose every column the
     * page referenced reads none, so it names the copy's NULL row.
     */
    private void demoteRun(int lo, int hi) {
        assert copyBase > 0;
        for (int row = lo; row < hi; row++) {
            final long locator = rowLocators.get(row);
            assert locator >= 0;
            refs.set(row, locatorRef(locator));
            if (copyRows.get(row) < 0) {
                copyRows.set(row, 0);
            }
            secondaryRows.set(row, -1);
        }
        demotedRows += hi - lo;
    }

    /**
     * Releases the storage of the pages from {@code fromPage} on that no row from {@code fromRow} on references, and
     * renumbers the others in their order. The rows before {@code fromRow} reference only pages before {@code fromPage}.
     */
    private void dropUnreferencedPages(int fromRow, int fromPage) {
        retainedPages.setPos(pageCount);
        for (int i = fromPage; i < pageCount; i++) {
            retainedPages.setQuick(i, 0);
        }
        for (int row = fromRow, n = size(); row < n; row++) {
            final int page = Numbers.decodeHighInt(refs.get(row));
            if (page > fromPage) {
                retainedPages.setQuick(page - 1, 1);
            }
        }
        // the pages that keep columns of other pages' rows stay with them; only a store that adopts lanes' pages, which
        // never drops one, keeps the copied columns of a page on another page
        for (int i = fromPage; i < pageCount; i++) {
            final Page page = pages.getQuick(i);
            assert page.copyPage == COPY;
            if (retainedPages.getQuick(i) > 0) {
                if (page.secondaryPage > fromPage) {
                    retainedPages.setQuick(page.secondaryPage - 1, 1);
                }
            }
        }
        int count = fromPage;
        Throwable failure = null;
        lastPage = 0;
        for (int i = fromPage; i < pageCount; i++) {
            final Page page = pages.getQuick(i);
            if (retainedPages.getQuick(i) > 0) {
                pages.setQuick(i, pages.getQuick(count));
                pages.setQuick(count, page);
                retainedPages.setQuick(i, ++count);
            } else {
                failure = unhold(page, failure);
                page.clear();
            }
        }
        if (pageCount > count) {
            pageCount = count;
            for (int row = fromRow, n = size(); row < n; row++) {
                final long ref = refs.get(row);
                final int page = Numbers.decodeHighInt(ref);
                if (page > fromPage) {
                    refs.set(row, Numbers.encodeLowHighInts((int) ref, retainedPages.getQuick(page - 1)));
                }
            }
            for (int i = fromPage; i < pageCount; i++) {
                final Page page = pages.getQuick(i);
                if (page.secondaryPage > fromPage) {
                    page.secondaryPage = retainedPages.getQuick(page.secondaryPage - 1);
                }
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Reads the located columns of the {@code located} rows kept by locator of the {@code count} rows of {@code slots}
     * back into the batch of {@code fetcher}, each distinct row once, in the order of their locators, and returns their
     * count; the fetcher's list of fetched rows gives the row of the batch of each row of slot {@code i} kept by
     * locator.
     */
    private int fetchDistinct(long slots, int count, int located, Fetcher fetcher) {
        final DirectLongList pairs = fetcher.pairs;
        pairs.clear();
        pairs.ensureCapacity(2L * located);
        for (int i = 0; i < count; i++) {
            final int row = slot(slots, i);
            if (isLocatedRow(row)) {
                pairs.add(locatorOf(refs.get(row)));
                pairs.add(i);
            }
        }
        Vect.sortLongIndexAscInPlace(pairs.getAddress(), located);
        final DirectIntList fetchedRows = fetcher.fetchedRows;
        fetchedRows.clear();
        fetchedRows.ensureCapacity(count);
        fetchedRows.setPos(count);
        final DirectLongList distinct = fetcher.locators;
        distinct.clear();
        // a fetch that waits is called again with the same list: a list of a capacity that holds the rows keeps it
        distinct.ensureCapacity(located);
        for (int i = 0; i < located; i++) {
            final long locator = pairs.get(2L * i);
            if (distinct.size() == 0 || distinct.get(distinct.size() - 1) != locator) {
                distinct.add(locator);
            }
            fetchedRows.set((int) pairs.get(2L * i + 1), (int) distinct.size() - 1);
        }
        fetcher.fetch.fetch(distinct, 0, (int) distinct.size(), fetcher.fetched, 0, 0);
        return (int) distinct.size();
    }

    /**
     * Holds the owners of the storage the page reads, retaining and counting the capacity of an owner no other page
     * holds.
     */
    private void hold(Page page) {
        for (int i = 0, n = page.owners.size(); i < n; i++) {
            final BufferOwner owner = page.owners.getQuick(i);
            if (!owners.isCounted(owner)) {
                owner.retain();
            }
            final int entry = owners.add(owner);
            if (entry >= 0) {
                // no row reads the owner yet
                ownerReferences.extendAndSet(entry, 0);
                excessBytes += owners.capacityOf(entry);
            }
        }
        peakOwnerCapacity = Math.max(peakOwnerCapacity, owners.capacity());
    }

    /**
     * Whether {@code page}, which holds capacity, or the page of its secondary columns reads an owner its rows do not
     * justify, see {@link #excessOf}.
     */
    private boolean isExcessive(Page page) {
        if (!page.isCompactable) {
            return false;
        }
        if (hasExcessiveOwner(page)) {
            return true;
        }
        return page.secondaryPage != 0 && hasExcessiveOwner(pages.getQuick(page.secondaryPage - 1));
    }

    private boolean hasExcessiveOwner(Page page) {
        for (int i = 0, n = page.owners.size(); i < n; i++) {
            if (excessOf(owners.entryOf(page.owners.getQuick(i))) > 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Counts {@code bytes}, what copies of rows of {@code column} would take, as rows that read the column's owner.
     */
    private void reference(ColumnView column, long bytes) {
        final int entry = owners.entryOf(column.getDataOwner());
        excessBytes -= excessOf(entry);
        ownerReferences.setQuick(entry, ownerReferences.getQuick(entry) + bytes);
        excessBytes += excessOf(entry);
    }

    /**
     * Whether rows read {@code page} at their copy row: the owner's copy, or a lane's copy adopted as a page.
     */
    private boolean isCopy(int page) {
        return page == COPY || pages.getQuick(page - 1).isCopy;
    }

    /**
     * Whether the copy row of the row of {@code ref} is a row of the copy, rather than of a lane's copy: a row named by
     * its locator keeps its copy row in the copy.
     */
    private boolean isInCopy(long ref) {
        final int page = Numbers.decodeHighInt(ref);
        return page <= COPY || pages.getQuick(page - 1).copyPage == COPY;
    }

    /**
     * Whether row {@code row}, or {@link #NULL_ROW}, is named by its locator and keeps its other columns in the copy,
     * see {@link Policy#LOCATE}.
     */
    private boolean isLocatedRow(int row) {
        return row != NULL_ROW && Numbers.decodeHighInt(refs.get(row)) < 0 && copyRows.get(row) >= 0;
    }

    /**
     * The page that keeps the columns that row {@code row}, kept by locator, does not locate: the copy, or the copy of a
     * lane, adopted as a page, that the row's secondary row names, see {@link #adoptRows}.
     */
    private int locatedCopyPage(int row) {
        final int page = secondaryRows.get(row);
        return page > 0 ? page : COPY;
    }

    /**
     * The capacity the rows may pin before they keep the rows of their pages by locator, see
     * {@link Policy#PIN_THEN_LOCATE}: their share of the query's limit, or no bound without one.
     */
    private long pinShare() {
        if (pinShareOverride >= 0) {
            return pinShareOverride;
        }
        final QueryBudget budget = pinning.getBudget();
        final long share = budget != null ? budget.getPinningRowsByteLimit() : 0;
        return share > 0 ? share : Long.MAX_VALUE;
    }

    /**
     * Whether a page can reference column {@code c} of the batch: one that can be referenced and shares the batch's
     * physical mapping, or an absent one.
     */
    private boolean isPaged(BatchView input, int c, ColumnView physical, boolean defer) {
        final ColumnView column = input.getColumn(c);
        return canReference(input, c, defer) && isSameMapping(physical, column) || column.getLayout() == ColumnView.LAYOUT_ABSENT;
    }

    private Page nextPage() {
        if (pageCount == pages.size()) {
            pages.add(new Page(columnTypes.size()));
        }
        return pages.getQuick(pageCount++);
    }

    /**
     * Publishes the rows of {@code slots} from the first on that keep their located columns by locator, see
     * {@link #publish(long, int, BatchView, BatchView, int, int, RowFetch)}, and returns their count.
     */
    private int publishLocated(long slots, int count, BatchView copy, BatchView output, int offset, int mappingSlot, RowFetch fetch) {
        final BatchMapping copiedRows = output.getIntList(mappingSlot + 1);
        copiedRows.clear();
        locators.clear();
        // a fetch that waits is called again with the same list: a list of a capacity that holds the rows keeps it
        locators.ensureCapacity(count);
        int rowCount = 0;
        while (rowCount < count) {
            final int row = slot(slots, rowCount);
            if (!isLocatedRow(row)) {
                break;
            }
            locators.add(locatorOf(refs.get(row)));
            copiedRows.add(copyRows.get(row));
            rowCount++;
        }
        fetch.fetch(locators, 0, rowCount, output, offset, mappingSlot + 2);
        for (int c = 0, n = columnTypes.size(); c < n; c++) {
            if (locatedColumns.getQuick(c) == 0) {
                final ColumnView target = output.getColumn(offset + c);
                target.copyFrom(copy.getColumn(c));
                target.mapIndexed(copiedRows);
            }
        }
        return rowCount;
    }

    /**
     * Publishes the rows of {@code slots}, up to the first kept by locator, as
     * {@link #publish(long, int, BatchView, BatchView, int, int)} does, and returns their count; with {@code fetcher},
     * adds the bytes of the values it gathers into the output to the fetcher's, see {@link Fetcher#getPublishedBytes}.
     */
    private int publishPaged(long slots, int count, BatchView copy, BatchView output, int offset, int mappingSlot, @Nullable Fetcher fetcher) {
        final BatchMapping physicalRows = output.getIntList(mappingSlot);
        final BatchMapping copiedRows = output.getIntList(mappingSlot + 1);
        physicalRows.clear();
        copiedRows.clear();
        // an output without rows maps no row of the copy
        if (isCopyIndexed || count == 0) {
            copiedRows.setCapacity(Math.max(count, copiedRows.getCapacity()));
            if (copyBase == 0) {
                assert !hasNullRow(slots, count);
                Vect.memcpy(copiedRows.getAddress(), slots, (long) count << 2);
                copiedRows.setPos(count);
            } else {
                // a NULL row reads the copy's first row
                for (int i = 0; i < count; i++) {
                    copiedRows.add(slot(slots, i) + 1);
                }
            }
            for (int c = 0, n = columnTypes.size(); c < n; c++) {
                final ColumnView target = output.getColumn(offset + c);
                target.copyFrom(copy.getColumn(c));
                target.mapIndexed(copiedRows);
            }
            return count;
        }
        final int rowCount = mapRows(slots, count, physicalRows, copiedRows, false);
        publishColumns(slots, rowCount, copy, output, offset, physicalRows, copiedRows, fetcher, null, false);
        return rowCount;
    }

    /**
     * Adds the physical and the copy row of each of the {@code count} rows of {@code slots} to {@code physicalRows} and
     * {@code copiedRows}, up to the first row kept by locator, or, with {@code isLocatedRead}, of every row, and returns
     * their count. A NULL row maps onto the copy's first row, and a row kept by locator onto its copy row alone.
     */
    private int mapRows(long slots, int count, BatchMapping physicalRows, BatchMapping copiedRows, boolean isLocatedRead) {
        int rowCount = 0;
        while (rowCount < count) {
            final int row = slot(slots, rowCount);
            if (row == NULL_ROW) {
                physicalRows.add(0);
                copiedRows.add(0);
                rowCount++;
                continue;
            }
            final long ref = refs.get(row);
            final int page = Numbers.decodeHighInt(ref);
            if (page < 0 && !isLocatedRead) {
                break;
            }
            physicalRows.add(page <= COPY ? 0 : (int) ref);
            copiedRows.add(copyRows.get(row));
            rowCount++;
        }
        return rowCount;
    }

    /**
     * The first column that can be referenced, which the other referenced columns must share their mapping with, or
     * null when the batch has none.
     */
    private @Nullable ColumnView physicalMapping(BatchView input, boolean defer) {
        if (input.deferredProjection != null) {
            return null;
        }
        for (int i = 0, n = columnTypes.size(); i < n; i++) {
            if (canReference(input, i, defer)) {
                return input.getColumn(i);
            }
        }
        return null;
    }

    /**
     * Whether the secondary page of a batch references its column {@code c}: one that the batch's page does not
     * reference, that can be referenced and that shares {@code secondary}'s mapping.
     */
    private boolean isOnSecondary(BatchView input, int c, ColumnView physical, @Nullable ColumnView secondary, boolean defer) {
        return secondary != null && !isPaged(input, c, physical, defer) && canReference(input, c, false)
                && isSameMapping(secondary, input.getColumn(c));
    }

    /**
     * Makes room for the locators of {@code count} more rows at once, rather than row by row as an execution grows them
     * from nothing.
     */
    private void reserve(int count) {
        refs.ensureCapacity(count);
        copyRows.ensureCapacity(count);
        secondaryRows.ensureCapacity(count);
        if (isDemoting) {
            rowLocators.ensureCapacity(count);
        }
    }

    /**
     * The first variable-size column of the batch that can be referenced but does not share the batch's physical
     * mapping, whose mapping the batch's secondary page references, or null.
     */
    private @Nullable ColumnView secondaryMapping(BatchView input, ColumnView physical) {
        for (int i = 0, n = columnTypes.size(); i < n; i++) {
            final ColumnView column = input.getColumn(i);
            if (canReference(input, i, false) && !isSameMapping(physical, column)) {
                return column;
            }
        }
        return null;
    }

    /**
     * Publishes each column of the first {@code rowCount} rows of {@code slots} into the output from column
     * {@code offset} on: a column whose rows all lie on one page, or all in one copy, maps onto it through
     * {@code physicalRows} or {@code copiedRows}; one whose rows are all NULL rows is an all-NULL column; any other is
     * gathered into an output buffer. A located column of rows kept by locator reads the rows {@code fetcher} read back,
     * see {@link #fetchDistinct}: with {@code fetchedRows}, the list that maps every row onto them, and with
     * {@code hasNullRow} onto a NULL row after them, it holds each of them once, else it gathers the value of each row.
     * The bytes of the values the output's buffers take add to the fetcher's, see {@link Fetcher#getPublishedBytes}.
     */
    private void publishColumns(long slots, int rowCount, BatchView copy, BatchView output, int offset, BatchMapping physicalRows,
                                BatchMapping copiedRows, @Nullable Fetcher fetcher, @Nullable BatchMapping fetchedRows, boolean hasNullRow) {
        for (int c = 0, n = columnTypes.size(); c < n; c++) {
            final ColumnView target = output.getColumn(offset + c);
            if (fetchedRows != null && locatedColumns.getQuick(c) != 0) {
                final ColumnView fetched = fetcher.fetched.getColumn(c);
                final ColumnBuffer buffer = output.getBuffer(offset + c, columnTypes.getQuick(c));
                buffer.clear();
                buffer.appendColumn(fetched, 0, (int) fetcher.locators.size());
                if (hasNullRow) {
                    buffer.appendColumn(absent, 0, 1);
                }
                buffer.publish(target, fetched.getSymbolTable());
                target.mapIndexed(fetchedRows);
                fetcher.publishedBytes += buffer.getAppendedBytes();
                continue;
            }
            final int first = sourceOf(slots, 0, c);
            int hi = 1;
            while (hi < rowCount && sourceOf(slots, hi, c) == first) {
                hi++;
            }
            if (hi == rowCount && first == NULL_SOURCE) {
                target.ofAbsent();
                continue;
            }
            // the output keeps no view of the fetcher's batch, which the next publish of its thread reads into
            if (hi == rowCount && first != FETCHED_SOURCE && (first == COPY || !pages.getQuick(first - 1).isSecondary)) {
                target.copyFrom(source(first, copy).getColumn(c));
                target.mapIndexed(isCopy(first) ? copiedRows : physicalRows);
                continue;
            }
            final ColumnBuffer buffer = output.getBuffer(offset + c, columnTypes.getQuick(c));
            SymbolTable symbols = null;
            buffer.clear();
            for (int lo = 0; lo < rowCount; ) {
                final int page = sourceOf(slots, lo, c);
                hi = lo + 1;
                if (page == NULL_SOURCE) {
                    while (hi < rowCount && sourceOf(slots, hi, c) == NULL_SOURCE) {
                        hi++;
                    }
                    buffer.appendColumn(absent, 0, hi - lo);
                    lo = hi;
                    continue;
                }
                // a page's columns, the copy and the fetched rows map their rows from 0, so a run of rows that follow
                // each other on one of them appends at once
                final ColumnView column = page == FETCHED_SOURCE ? fetcher.mapFetched(c) : source(page, copy).getColumn(c);
                if (symbols == null) {
                    symbols = column.getSymbolTable();
                }
                final int rowLo = sourceRow(slots, lo, page);
                while (hi < rowCount && sourceOf(slots, hi, c) == page && sourceRow(slots, hi, page) == rowLo + hi - lo) {
                    hi++;
                }
                buffer.appendColumnKeepingErrors(column, rowLo, rowLo + hi - lo, lo, false);
                lo = hi;
            }
            buffer.publish(target, symbols);
            if (fetcher != null) {
                fetcher.publishedBytes += buffer.getAppendedBytes();
            }
        }
    }

    private BatchView source(int page, BatchView copy) {
        return page == COPY ? copy : pages.getQuick(page - 1).view;
    }

    private void observeCopy(BatchView copy, BatchView source, long copiedBefore) {
        if (copyObserver != null) {
            copyObserver.accept(copiedBytes(copy, source) - copiedBefore);
        }
    }

    /**
     * Where output row {@code i} reads column {@code c}: its page, the secondary page of its batch, or the copy the page
     * keeps its other columns in; a NULL row reads the copy's NULL row, or no source when the copy has none; a row kept
     * by locator reads a located column from the rows a publish read back, and another column from its copy.
     */
    private int sourceOf(long slots, int i, int c) {
        final int row = slot(slots, i);
        if (row == NULL_ROW) {
            return copyBase > 0 ? COPY : NULL_SOURCE;
        }
        final int page = Numbers.decodeHighInt(refs.get(row));
        if (page == COPY) {
            return COPY;
        }
        if (page < 0) {
            return locatedColumns.getQuick(c) != 0 ? FETCHED_SOURCE : locatedCopyPage(row);
        }
        final Page source = pages.getQuick(page - 1);
        if (source.isReferenced.getQuick(c) != 0) {
            return page;
        }
        return source.secondaryPage != 0 && pages.getQuick(source.secondaryPage - 1).isReferenced.getQuick(c) != 0 ? source.secondaryPage : source.copyPage;
    }

    /**
     * The row of output row {@code i} on {@code source}, which it reads a column from: its copy row on the copy or a
     * lane's copy, its secondary row on a secondary page, row {@code i} of the rows a publish read back, else its
     * physical row; a NULL row reads the copy's first row.
     */
    private int sourceRow(long slots, int i, int source) {
        final int row = slot(slots, i);
        if (row == NULL_ROW) {
            return 0;
        }
        if (source == FETCHED_SOURCE) {
            return i;
        }
        if (isCopy(source)) {
            return copyRows.get(row);
        }
        return pages.getQuick(source - 1).isSecondary ? secondaryRows.get(row) : Numbers.decodeLowInt(refs.get(row));
    }

    private @Nullable Throwable unhold(Page page, @Nullable Throwable failure) {
        for (int i = 0, n = page.owners.size(); i < n; i++) {
            final BufferOwner owner = page.owners.getQuick(i);
            final int entry = owners.remove(owner);
            if (entry >= 0) {
                excessBytes -= excessOf(entry);
                ownerReferences.setQuick(entry, 0);
                try {
                    failure = owner.release(failure);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        page.owners.clear();
        return failure;
    }

    /**
     * What one thread needs to publish rows kept by locator, see
     * {@link #publishAll(long, int, BatchView, BatchView, int, int, Fetcher)}: its fetch of the rows of the scan, and the
     * lists and the batch a publish reads them back into. Its owner opens it for each execution and releases it.
     */
    static final class Fetcher implements QuietCloseable {
        private final RowFetch fetch;
        // the located columns of the distinct rows kept by locator of a publish, read back in the order of their locators
        private final BatchView fetched;
        // per row of a publish, the row of fetched that holds the located columns of a row kept by locator
        private final DirectIntList fetchedRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
        // the distinct locators of a publish, sorted
        private final DirectLongList locators = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
        // a located column of fetched as the rows of a publish read it, see mapFetched()
        private final ColumnView mapped = new ColumnView();
        // the locators of the rows kept by locator of a publish, each followed by its row, sorted by locator
        private final DirectLongList pairs = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
        // the bytes of the values the last publish gathered into its output
        private long publishedBytes;

        /**
         * A fetcher of rows of {@code columnCount} columns through {@code fetch}, which the rows' {@link RetainedRows}
         * made for this thread and own.
         */
        Fetcher(RowFetch fetch, int columnCount) {
            this.fetch = fetch;
            this.fetched = new BatchView(columnCount, 1);
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(release(null));
            Misc.free(fetched);
        }

        /**
         * The bytes of memory the fetcher holds besides the output as its last publish returned: the batch it read the
         * located columns of the rows kept by locator back into, the lists that map them, and what its fetch holds, see
         * {@link RowFetch#getHeldBytes}.
         */
        long getHeldBytes() {
            return fetched.getOwnedSize() + (fetchedRows.getCapacity() + 2 * locators.getCapacity() + 2 * pairs.getCapacity()) * Integer.BYTES
                    + fetch.getHeldBytes();
        }

        /**
         * The bytes of the values the last publish gathered into the buffers of its output, which map no page, copy or
         * batch of the fetcher.
         */
        long getPublishedBytes() {
            return publishedBytes;
        }

        void open(@Nullable MemoryTracker tracker) {
            publishedBytes = 0;
            fetched.open(tracker);
            fetchedRows.setMemoryTracker(tracker);
            locators.setMemoryTracker(tracker);
            pairs.setMemoryTracker(tracker);
        }

        @Nullable Throwable release(@Nullable Throwable failure) {
            failure = fetched.release(failure);
            fetchedRows.close();
            locators.close();
            pairs.close();
            return failure;
        }

        /**
         * Located column {@code column} of the rows read back as the rows of the publish read it: row {@code i} of the
         * view is the value of the row of slot {@code i}, for a row kept by locator.
         */
        private ColumnView mapFetched(int column) {
            mapped.copyFrom(fetched.getColumn(column));
            mapped.mapIndexed(fetchedRows.getAddress());
            return mapped;
        }
    }

    private final class Page implements QuietCloseable {
        // the columns the page and its secondary page reference whose storage holds capacity
        private final IntList isCapacityColumn = new IntList();
        private final IntList isReferenced = new IntList();
        // the distinct owners of the storage the page references
        private final ObjList<BufferOwner> owners = new ObjList<>();
        private final BatchView view;
        // the page that keeps the columns of the rows this page and its secondary page do not reference
        private int copyPage = COPY;
        private boolean hasCopiedColumns;
        private boolean isCompactable;
        private boolean isCopy;
        // the rows of the page keep the row ids of a retaining scan, and locate every column it references, so they can
        // be kept by locator in place of the page, see Policy#PIN_THEN_LOCATE
        private boolean isDemotable;
        // the page holds the secondary columns of the rows of another page, which it reads at their secondary rows
        private boolean isSecondary;
        // the page that keeps the secondary columns of this page's rows, 0 for none
        private int secondaryPage;

        private Page(int columnCount) {
            view = new BatchView(columnCount, 1);
        }

        @Override
        public void close() {
            view.close();
        }

        private void clear() {
            for (int i = 0, n = view.getColumnCount(); i < n; i++) {
                view.getColumn(i).ofAbsent();
            }
            copyPage = COPY;
            secondaryPage = 0;
            isCompactable = false;
            isCopy = false;
            isDemotable = false;
            isSecondary = false;
        }

        /**
         * Whether rows of the page keep column {@code c} in the copy.
         */
        private boolean isCopied(int c) {
            return isReferenced.getQuick(c) == 0 && (secondaryPage == 0 || pages.getQuick(secondaryPage - 1).isReferenced.getQuick(c) == 0);
        }

        private boolean isSame(BatchView input, ColumnView physical, @Nullable ColumnView secondary, boolean defer) {
            if ((secondary == null) != (secondaryPage == 0)) {
                return false;
            }
            final Page columns = secondary != null ? pages.getQuick(secondaryPage - 1) : null;
            for (int i = 0, n = columnTypes.size(); i < n; i++) {
                final ColumnView a = input.getColumn(i);
                final boolean isPrimary = isPaged(input, i, physical, defer);
                final boolean isSecondary = isOnSecondary(input, i, physical, secondary, defer);
                if (isPrimary != (isReferenced.getQuick(i) != 0) || columns != null && isSecondary != (columns.isReferenced.getQuick(i) != 0)) {
                    return false;
                }
                final ColumnView b = isPrimary ? view.getColumn(i) : isSecondary ? columns.view.getColumn(i) : null;
                if (b != null && (a.getDataAddress() != b.getDataAddress() || a.getAuxAddress() != b.getAuxAddress()
                        || a.getLayout() != b.getLayout() || a.getDataSize() != b.getDataSize() || a.getAuxSize() != b.getAuxSize())) {
                    return false;
                }
            }
            return true;
        }

        private void of(BatchView input, ColumnView physical, @Nullable ColumnView secondary, boolean defer) {
            hasCopiedColumns = false;
            isCompactable = false;
            isDemotable = isDemoting && input.hasRowIds();
            isReferenced.setAll(columnTypes.size(), 0);
            isCapacityColumn.setAll(columnTypes.size(), 0);
            for (int i = 0, n = columnTypes.size(); i < n; i++) {
                final ColumnView source = input.getColumn(i);
                final ColumnView column = view.getColumn(i);
                final boolean isPrimary = isPaged(input, i, physical, defer);
                final boolean isSecondary = isOnSecondary(input, i, physical, secondary, defer);
                if (isPrimary) {
                    isReferenced.setQuick(i, 1);
                    column.copyFrom(source);
                    column.mapIdentity(0);
                    addOwner(source);
                } else {
                    column.ofAbsent();
                    hasCopiedColumns |= !isSecondary;
                }
                final BufferOwner owner = source.getDataOwner();
                if ((isPrimary || isSecondary) && owner != null && owner.getCapacity() > 0) {
                    isCapacityColumn.setQuick(i, 1);
                    isCompactable = true;
                }
                isDemotable &= !isPrimary && !isSecondary || locatedColumns.getQuick(i) != 0;
            }
        }

        /**
         * Makes the page the variable-size columns of the batch that the page of {@code physical} does not reference
         * and that share {@code secondary}'s mapping, which rows read at their secondary row.
         */
        private void ofSecondary(BatchView input, ColumnView physical, ColumnView secondary) {
            hasCopiedColumns = false;
            isCompactable = false;
            isSecondary = true;
            isReferenced.setAll(columnTypes.size(), 0);
            isCapacityColumn.setAll(columnTypes.size(), 0);
            for (int i = 0, n = columnTypes.size(); i < n; i++) {
                final ColumnView source = input.getColumn(i);
                final ColumnView column = view.getColumn(i);
                if (isOnSecondary(input, i, physical, secondary, false)) {
                    isReferenced.setQuick(i, 1);
                    column.copyFrom(source);
                    column.mapIdentity(0);
                    addOwner(source);
                } else {
                    column.ofAbsent();
                }
            }
        }

        private void addOwner(ColumnView column) {
            final BufferOwner owner = column.getDataOwner();
            if (owner != null && owners.indexOf(owner) < 0) {
                owners.add(owner);
            }
        }

        private void ofAdopted(Page page, int copyPage, int secondaryPage) {
            hasCopiedColumns = page.hasCopiedColumns;
            isCopy = page.isCopy;
            isSecondary = page.isSecondary;
            isReferenced.clear();
            isReferenced.addAll(page.isReferenced);
            isCapacityColumn.setAll(page.isReferenced.size(), 0);
            owners.addAll(page.owners);
            for (int i = 0, n = view.getColumnCount(); i < n; i++) {
                view.getColumn(i).copyFrom(page.view.getColumn(i));
            }
            this.copyPage = copyPage;
            this.secondaryPage = secondaryPage;
        }

        private void ofCopy(BatchView copy) {
            hasCopiedColumns = false;
            isReferenced.setAll(copy.getColumnCount(), 1);
            isCapacityColumn.setAll(copy.getColumnCount(), 0);
            for (int i = 0, n = view.getColumnCount(); i < n; i++) {
                final ColumnView column = view.getColumn(i);
                column.copyFrom(copy.getColumn(i));
                column.mapIdentity(0);
            }
            isCopy = true;
        }
    }

    /**
     * How rows keep the columns of the batches they are appended from, see {@link #open}.
     */
    enum Policy {
        /**
         * Copies the columns of fixed size, and references the storage of the others where its owner lets the rows
         * hold it, see {@link #canReference}, moving rows to the copy once the storage holds far more than them.
         */
        PIN,
        /**
         * Keeps each row of a batch with the row ids of a retaining scan by its locator, and the columns its
         * {@link RetainedRows} does not locate in the copy: the rows hold no storage of their batches. A batch without
         * row ids, as of an execution that locates no column, is copied whole.
         */
        LOCATE,
        /**
         * Keeps the rows as {@link #PIN} does while the capacity they hold stays within their share of the query's
         * memory limit, see {@link QueryBudget#getPinningRowsByteLimit()}, for an owner that publishes a row once for
         * each of its matches, which a pinned row serves without a read. Past the share, or where the storage holds far
         * more than the rows, the rows of a page whose batch has the row ids of a retaining scan become rows kept by
         * locator, as {@link #LOCATE} keeps them, where {@link #PIN} copies them: their storage goes, and a publish
         * reads their located columns back. A batch with row ids keeps the columns its retained rows do not locate, whose
         * values are too narrow to read back, in the copy as it is appended, so that its page references located columns
         * alone and its rows can move. The rows need the copy's NULL row, see
         * {@link #open(SqlExecutionContext, boolean, RetainedRows, Policy, BatchCopier, BatchView)}.
         */
        PIN_THEN_LOCATE
    }
}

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
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.scan.FetchedRows;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.batch.kernel.NativeGroups;
import io.questdb.griffin.batch.kernel.NativeJoins;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Reads the groups of {@link HashGroups} on one thread, one part after the other, or groups of any parts by their ids, see
 * {@link RetainedGroups}.
 */
final class HashGroupsReader implements FetchedRows.GroupFetcher {
    // by set of the groups: the columns that the reader takes
    private final ObjList<GroupColumns> columns = new ObjList<>();
    private final HashGroups groups;
    private final GroupOutput groupOutput;
    // by set of the groups: the reader of the kernel, or 0 before its first part
    private final LongList handles = new LongList();
    // whether the reader stays for the next execution in HashGroups#release
    private final boolean isKept;
    // read the keys of numbered groups in the kernel, see HashGroups#addNumberedReaders
    private final LongList numberedHandles = new LongList();
    private boolean isKeepingTexts;
    private int set;

    /**
     * A reader of the read columns of the groups. {@code groups}: owns what the reader has in the kernel.
     */
    HashGroupsReader(HashGroups groups) {
        this(groups, groups.getSpec().getReadColumns(), true, false);
    }

    /**
     * A reader of the read columns of the groups, kept between executions when {@code isKept}.
     */
    HashGroupsReader(HashGroups groups, boolean isKept) {
        this(groups, groups.getSpec().getReadColumns(), isKept, false);
    }

    /**
     * A reader of {@code columns} of the groups, or of all for null, which may still change, see {@link #setColumns}.
     * {@code isKept}: whether the reader stays for the next execution.
     */
    HashGroupsReader(HashGroups groups, @Nullable IntHashSet columns, boolean isKept) {
        this(groups, columns, isKept, false);
    }

    HashGroupsReader(HashGroups groups, @Nullable IntHashSet columns, boolean isKept, boolean isKeepingTexts) {
        this.groups = groups;
        this.isKept = isKept;
        this.isKeepingTexts = isKeepingTexts;
        setColumns(columns);
        groups.addReader(this);
        this.groupOutput = new GroupOutput(groups.getSpec());
    }

    /**
     * Starts to read part {@code part} of the groups, which are complete.
     */
    void begin(int part) {
        createReaders(groups.getSet(part));
        NativeGroups.beginPart(handles.getQuick(set), part - groups.getFirstPart(set));
    }

    /**
     * Destroys the readers of the kernel.
     */
    void destroy() {
        for (int i = 0, n = handles.size(); i < n; i++) {
            if (handles.getQuick(i) != 0) {
                NativeGroups.destroyReader(handles.getQuick(i));
            }
        }
        handles.clear();
        destroyNumbered();
    }

    /**
     * Writes the groups added to {@code fetch}, see {@link io.questdb.griffin.batch.kernel.NativeRowFetch}, of groups with a
     * single set of keys, to {@code rows}, whose columns from {@code firstColumn} on are those of the reader then.
     */
    @Override
    public void fetch(long fetch, long rows, int firstColumn) {
        createReaders(groups.getSet(0));
        NativeGroups.fetch(handles.getQuick(set), groups.getAddress(set), fetch, rows);
        groups.readKeys(columns.getQuick(set), numberedHandles, rows, firstColumn);
    }

    /**
     * The place of column {@code columnIndex} of the groups among those that the last {@link #fetch} wrote.
     */
    int getPlace(int columnIndex) {
        return columns.getQuick(set).getPlace(columnIndex);
    }

    SymbolTable getSymbolTable(int columnIndex) {
        return groupOutput.getSymbolTable(columnIndex);
    }

    boolean isKept() {
        return isKept;
    }

    SymbolTable newSymbolTable(int columnIndex) {
        return groupOutput.newSymbolTable(columnIndex);
    }

    /**
     * Writes the next groups of the part to {@code output}, and returns whether it has more.
     */
    boolean next(BatchView output) {
        final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        final long handle = handles.getQuick(set);
        final long groupAddress = groups.getAddress(set);
        final long rowsAddress = rows.getAddress();
        int progress;
        while ((progress = NativeGroups.next(handle, groupAddress, rowsAddress)) == NativeRowBatch.PROGRESS_NOT_DONE) {
            groups.checkCancelled();
        }
        if (NativeRowBatch.rowCount(rowsAddress) > 0) {
            groups.readKeys(columns.getQuick(set), numberedHandles, rowsAddress, 0);
        }
        groupOutput.publish(rows, set, columns.getQuick(set), output);
        return progress == NativeRowBatch.PROGRESS_HAS_OUTPUT;
    }

    /**
     * Opens the reader for groups of the rows of {@code input}, which has their symbols.
     */
    void open(SymbolTableSource input) {
        groupOutput.open(input);
    }

    /**
     * Ends the reading. The groups decide what stays in the kernel, see {@link HashGroups#release}.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        return groupOutput.release(failure);
    }

    /**
     * Makes the readers of the kernel new for the next groups.
     */
    void renew() {
        for (int i = 0, n = handles.size(); i < n; i++) {
            if (handles.getQuick(i) != 0) {
                NativeGroups.renewReader(handles.getQuick(i), groups.excessBytes());
            }
        }
        destroyNumbered();
    }

    /**
     * Has the reader take {@code read} of the columns of the groups, or all for null, from its next part or fetch on.
     */
    void setColumns(@Nullable IntHashSet read) {
        destroy();
        columns.clear();
        for (int i = 0, n = groups.getSpec().getSetCount(); i < n; i++) {
            columns.add(groups.getSpec().getColumns(i, read));
        }
    }

    void setKeepTexts(boolean isKeepingTexts) {
        this.isKeepingTexts = isKeepingTexts;
        for (int i = 0, n = handles.size(); i < n; i++) {
            final long handle = handles.getQuick(i);
            if (handle != 0) {
                NativeGroups.setKeepTexts(handle, isKeepingTexts);
            }
        }
    }

    /**
     * Has the reader read groups of set {@code set}.
     */
    private void createReaders(int set) {
        this.set = set;
        if (handles.size() == 0) {
            handles.setAll(groups.getSpec().getSetCount(), 0);
        }
        if (handles.getQuick(set) == 0) {
            final long handle = groups.createReader(set, columns.getQuick(set).getPicked());
            handles.setQuick(set, handle);
            if (isKeepingTexts) {
                NativeGroups.setKeepTexts(handle, true);
            }
        }
        if (groups.isNumbered() && numberedHandles.size() == 0) {
            groups.addNumberedReaders(columns.getQuick(set), numberedHandles);
        }
    }

    private void destroyNumbered() {
        for (int i = 0, n = numberedHandles.size(); i < n; i++) {
            if (numberedHandles.getQuick(i) != 0) {
                NativeJoins.destroyNumberedReader(numberedHandles.getQuick(i));
            }
        }
        numberedHandles.clear();
    }
}

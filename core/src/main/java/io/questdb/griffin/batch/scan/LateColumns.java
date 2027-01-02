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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;

/**
 * The columns of a table that an operator over the scan passes on and nothing before its output reads. An execution whose
 * scan keeps its rows, see {@link RetainedRows}, reads them late: the operator keeps the locator of each row instead of
 * the columns, and {@link LateRead} reads these for the rows that it puts out.
 */
public final class LateColumns {
    private final IntList columns;
    // the columns that the operator reads
    private final IntHashSet early;
    private final Handle<LateReadRows> handle = new Handle<>("late read rows");
    private final RecordMetadata metadata;
    private final long rowBytes;

    /**
     * Columns {@code columns} of rows of {@code base}, of which the operator reads the columns {@code early}.
     */
    public LateColumns(RecordMetadata base, IntList columns, IntHashSet early) {
        this.columns = columns;
        this.early = early;
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (int i = 0, n = columns.size(); i < n; i++) {
            metadata.add(base.getColumnMetadata(columns.getQuick(i)));
        }
        this.metadata = metadata;
        this.rowBytes = BatchCopier.forValues(metadata).fixedRowBytes();
    }

    /**
     * Asks the scan of {@code segment}, whose output is the rows of the base, to keep its rows for the execution of
     * {@code scope}.
     */
    public LateReadRows build(ExecutionScope scope, DriverSegment segment) {
        final LateReadRows rows = new LateReadRows(segment.retainScanRows(columns, early, RowRetention.Publishing.SCAN_ORDER));
        scope.put(handle, rows);
        return rows;
    }

    /**
     * The columns, in the order of their places.
     */
    RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * The bytes that the values of a row take, or -1 where these vary in size.
     */
    long getRowBytes() {
        return rowBytes;
    }

    /**
     * What {@link #build} built for the execution of {@code scope}.
     */
    public LateReadRows getRows(ExecutionScope scope) {
        return scope.get(handle);
    }

    /**
     * The place of column {@code column} of the base among the columns, or -1.
     */
    public int placeOf(int column) {
        return columns.indexOf(column, 0, columns.size());
    }
}

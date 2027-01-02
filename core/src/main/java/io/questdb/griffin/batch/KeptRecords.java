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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The values of the RECORD columns of the rows that a Rust operator keeps. Functions in Java read the fields of a
 * RECORD, so the values stay here, those of the rows that the operator drops included, and the operator keeps an INT in
 * the place of each, its number.
 */
public final class KeptRecords {
    private final IntList columns;
    private final ObjList<ColumnBuffer> values = new ObjList<>();
    private final ColumnView view = new ColumnView();
    private int rowCount;

    private KeptRecords(IntList columns) {
        this.columns = columns;
    }

    /**
     * The values of the columns of {@code metadata} that are RECORDs, or null when none is.
     */
    public static @Nullable KeptRecords of(RecordMetadata metadata) {
        IntList records = null;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (ColumnType.tagOf(metadata.getColumnType(i)) == ColumnType.RECORD) {
                records = records != null ? records : new IntList();
                records.add(i);
            }
        }
        return records != null ? new KeptRecords(records) : null;
    }

    /**
     * Adds the values of {@code batch}, whose columns {@code descriptors} describes, and describes their numbers in the
     * place of the columns. A caller among several threads holds the monitor of this object until the operator took the
     * numbers, as another batch can move them.
     */
    public void append(BatchView batch, long descriptors) {
        final int rows = batch.getRowCount();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int column = columns.getQuick(i);
            final ColumnBuffer buffer = values.getQuick(i);
            buffer.appendColumnKeepingErrors(batch.getColumn(column), 0, rows, rowCount, true);
            buffer.publish(view, null);
            view.mapIdentity(rowCount);
            view.describe(descriptors + (long) column * NativeExpressions.COLUMN_DESC_SIZE, ColumnType.INT);
        }
        rowCount += rows;
    }

    /**
     * Drops the values, whose rows the operator dropped.
     */
    public void clear() {
        for (int i = 0, n = values.size(); i < n; i++) {
            values.getQuick(i).clear();
        }
        rowCount = 0;
    }

    public void open(@Nullable MemoryTracker tracker) {
        rowCount = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            values.add(new ColumnBuffer(ColumnType.RECORD, tracker, 0));
        }
    }

    /**
     * Makes {@code output}, the numbers that the operator returns for {@code column}, their values, where the column is
     * a RECORD.
     */
    public void publish(int column, ColumnView output) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i) == column) {
                values.getQuick(i).publishRecords(output);
            }
        }
    }

    public @Nullable Throwable release(@Nullable Throwable failure) {
        view.ofAbsent();
        failure = Misc.freeObjListBestEffort(failure, values);
        values.clear();
        return failure;
    }
}

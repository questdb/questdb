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

package io.questdb.griffin.engine.functions.table;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

/**
 * The row groups of a Parquet file as the page frames of a batch scan, the file opened again for each execution.
 */
final class ReadParquetFrames implements TableScan.PageFrames {
    private final @Nullable ObjList<PushdownFilterCondition> conditions;
    private final RecordCursorFactory factory;
    private final boolean isBinaryAsString;
    private final RecordMetadata metadata;
    private final Path path;
    private ReadParquetPageFrameCursor cursor;

    /**
     * Reads the {@code metadata} columns of the file at {@code path}, which {@code factory} owns, skipping the row
     * groups that statistics prove hold no row that meets {@code conditions}. Owns the factory and the conditions.
     */
    ReadParquetFrames(RecordCursorFactory factory, Path path, RecordMetadata metadata,
                      @Nullable ObjList<PushdownFilterCondition> conditions, boolean isBinaryAsString) {
        this.factory = factory;
        this.path = path;
        this.metadata = metadata;
        this.conditions = conditions;
        this.isBinaryAsString = isBinaryAsString;
    }

    @Override
    public void close() {
        final ReadParquetPageFrameCursor cursor = this.cursor;
        this.cursor = null;
        Throwable failure = Misc.freeBestEffort(null, cursor);
        failure = Misc.freeObjListBestEffort(failure, conditions);
        failure = Misc.freeBestEffort(failure, factory);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public PageFrameCursor open(SqlExecutionContext executionContext) throws SqlException {
        if (cursor == null) {
            cursor = new ReadParquetPageFrameCursor(
                    executionContext.getCairoEngine().getConfiguration().getFilesFacade(),
                    metadata,
                    conditions,
                    isBinaryAsString
            );
        }
        try {
            cursor.of(path.$(), executionContext);
        } catch (Throwable th) {
            Misc.free(cursor, th);
            throw th;
        }
        return cursor;
    }

    @Override
    public void release() {
        cursor.close();
    }
}

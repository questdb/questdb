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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.cairo.EmptySymbolMapReader;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;

/**
 * The rows of a read the plan proves empty: none. Each opening checks, through the frames of the reads of tables it
 * replaces, that the context may read what they reference, as a read that delivers rows does, and opens nothing else.
 */
final class EmptyScan implements BatchSource {
    private final ObjList<PartitionFrameCursorFactory> frames;
    private final Closeable owned;

    /**
     * The read of a table, through {@code frames}, which the source owns.
     */
    EmptyScan(PartitionFrameCursorFactory frames) {
        this.frames = new ObjList<>(1);
        this.frames.add(frames);
        this.owned = frames;
    }

    /**
     * A generated input that the source replaces and owns, and never opens: {@code frames} are the frames of the reads
     * of tables the input holds.
     */
    EmptyScan(ObjList<PartitionFrameCursorFactory> frames, BatchSource input) {
        this.frames = frames;
        this.owned = input;
    }

    @Override
    public void close() {
        Misc.free(owned);
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return EmptySymbolMapReader.INSTANCE;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return EmptySymbolMapReader.INSTANCE;
    }

    @Override
    public boolean isInlineSource() {
        return true;
    }

    @Override
    public long reportedSize() {
        return 0;
    }

    @Override
    public @Nullable BatchView next() {
        return null;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        for (int i = 0, n = frames.size(); i < n; i++) {
            frames.getQuick(i).authorizeSelect(executionContext);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return failure;
    }
}

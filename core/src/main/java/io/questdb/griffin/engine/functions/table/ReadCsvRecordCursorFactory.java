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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ProjectableRecordCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.scan.BatchScanProvider;
import io.questdb.griffin.batch.scan.CsvMorselScan;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

/**
 * Factory for the SIMD-vectorized {@code read_csv()} SQL table function.
 * Implements {@link BatchScanProvider} for parallel batch execution in both
 * {@code mmap} and explicit {@code io} / {@code direct_io} read modes, and
 * provides a {@link ReadCsvRecordCursor} for the legacy query engine.
 */
public class ReadCsvRecordCursorFactory extends ProjectableRecordCursorFactory implements BatchScanProvider {
    private final long dataStartOffset;
    private final byte delimiter;
    private final long estimatedRowBytes;
    private final RecordMetadata fileMetadata;
    private final boolean hasHeader;
    private final boolean hasQuotes;
    private @Nullable ReadCsvRecordCursor cursor;
    private Path path;

    public ReadCsvRecordCursorFactory(
            @Transient Path path,
            RecordMetadata fileMetadata,
            byte delimiter,
            boolean hasHeader,
            boolean hasQuotes,
            long dataStartOffset,
            long estimatedRowBytes
    ) {
        super(fileMetadata);
        this.path = new Path().of(path);
        this.fileMetadata = fileMetadata;
        this.delimiter = delimiter;
        this.hasHeader = hasHeader;
        this.hasQuotes = hasQuotes;
        this.dataStartOffset = dataStartOffset;
        this.estimatedRowBytes = estimatedRowBytes;
    }

    @Override
    public ExplainNode explain(ObjList<CharSequence> arguments) {
        final ExplainNode node = new ExplainNode("Function Scan")
                .table("read_csv")
                .detail("path", arguments.getQuick(0));
        node.detail("delimiter", formatDelimiter(delimiter));
        node.detail("header", hasHeader ? "true" : "false");
        return node;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) {
        if (cursor == null) {
            final CairoConfiguration configuration = executionContext.getCairoEngine().getConfiguration();
            cursor = new ReadCsvRecordCursor(
                    configuration.getFilesFacade(),
                    fileMetadata,
                    getMetadata(),
                    delimiter,
                    hasHeader,
                    hasQuotes
            );
        }
        try {
            cursor.of(path.$(), executionContext);
            return cursor;
        } catch (Throwable th) {
            final Throwable failure = Misc.freeBestEffort(th, cursor);
            if (failure != th) {
                CairoException.rethrowCleanupFailure(failure);
            }
            throw th;
        }
    }

    @Override
    public boolean isParquetRead() {
        return false;
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return true;
    }

    @Override
    public MorselScan newExplicitScan(
            ReadPathPolicy.ReadPath readPath,
            CairoConfiguration configuration,
            RecordMetadata metadata,
            @Nullable ObjList<PushdownFilterCondition> conditions
    ) {
        return new CsvMorselScan(
                readPath,
                configuration,
                this,
                path,
                fileMetadata,
                metadata,
                conditions,
                delimiter,
                hasHeader,
                hasQuotes,
                dataStartOffset,
                estimatedRowBytes,
                true
        );
    }

    @Override
    public MorselScan newScan(RecordMetadata metadata, @Nullable ObjList<PushdownFilterCondition> conditions) {
        return new CsvMorselScan(
                null,
                null,
                this,
                path,
                fileMetadata,
                metadata,
                conditions,
                delimiter,
                hasHeader,
                hasQuotes,
                dataStartOffset,
                estimatedRowBytes,
                false
        );
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public boolean supportsExplicitIo() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("csv scan");
        sink.attr("columns").val(getMetadata());
        sink.attr("delimiter").val(formatDelimiter(delimiter));
        sink.attr("header").val(hasHeader);
    }

    @Override
    public boolean usesExternalDataSource() {
        return true;
    }

    @Override
    protected void _close() {
        final ReadCsvRecordCursor c = this.cursor;
        this.cursor = null;
        final Path p = this.path;
        this.path = null;
        Throwable failure = null;
        if (c != null) {
            try {
                c.destroy();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        failure = Misc.freeBestEffort(failure, p);
        CairoException.rethrowCleanupFailure(failure);
    }

    private static String formatDelimiter(byte delimiter) {
        final int b = delimiter & 0xFF;
        if (b == '\t') {
            return "\\t";
        }
        if (b >= 0x20 && b < 0x7F) {
            return String.valueOf((char) b);
        }
        final String hex = Integer.toHexString(b);
        return hex.length() == 1 ? "\\x0" + hex : "\\x" + hex;
    }
}

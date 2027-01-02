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

package io.questdb.griffin.engine.functions.catalogue;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.CursorBatchSource;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;


public class FilesFunctionFactory implements FunctionFactory {
    public static final RecordMetadata METADATA;

    @Override
    public int getExecutionRequirements() {
        // authorizes the caller, see SqlExecutionRequirements
        return SqlExecutionRequirements.DISCLOSES_OBJECTS;
    }

    @Override
    public String getSignature() {
        return "files(s)";
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.CURSOR;
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function arg = args.getQuick(0);
        final CharSequence root = arg.getStrA(null);
        if (Chars.isBlank(root)) {
            throw SqlException.$(position, "root path must be non-empty");
        }
        final Function result = new CursorFunction(new FilesRecordCursorFactory(configuration, root), true);
        Misc.freeObjList(args);
        return result;
    }

    public static class FilesRecordCursorFactory extends AbstractRecordCursorFactory implements BatchSourceProvider {
        public static final Log LOG = LogFactory.getLog(FilesRecordCursorFactory.class);
        private FilesRecordCursor cursor;
        private Path path = new Path(MemoryTag.NATIVE_PATH);

        public FilesRecordCursorFactory(CairoConfiguration configuration, CharSequence root) {
            super(METADATA);
            path.of(root);
            int rootPathLen = path.size();
            cursor = new FilesRecordCursor(configuration.getFilesFacade(), path, rootPathLen);
        }

        @Override
        public ExplainNode explain(ObjList<CharSequence> arguments) {
            return new ExplainNode("Function Scan").table("files").detail("path", arguments.getQuick(0));
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            // Unlike import_files() and export_files(), files() lists any path it is given, the
            // database root included, where table and column file names would disclose every
            // table and its schema. Authorized per execution, since compiled factories are shared.
            executionContext.getSecurityContext().authorizeSystemAdmin();
            executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            cursor.toTop(executionContext.getCircuitBreaker());
            return cursor;
        }

        @Override
        public BatchSource newBatchSource(IntList columnIndexes) {
            return new CursorBatchSource(this, columnIndexes);
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("File Scan: ").val(path);
        }

        @Override
        protected void _close() {
            final FilesRecordCursor cursor = this.cursor;
            this.cursor = null;
            final Path path = this.path;
            this.path = null;
            Throwable failure = Misc.freeBestEffort(null, cursor);
            failure = Misc.freeBestEffort(failure, path);
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    static {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("path", ColumnType.VARCHAR));
        metadata.add(new TableColumnMetadata("diskSize", ColumnType.LONG));
        metadata.add(new TableColumnMetadata("diskSizeHuman", ColumnType.STRING));
        metadata.add(new TableColumnMetadata("modifiedTime", ColumnType.DATE));
        METADATA = metadata;
    }
}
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

package io.questdb.griffin.engine.functions.rnd;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ExplainNode;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.table.TableFunctionArguments;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class LongSequenceFunctionFactory implements FunctionFactory {
    private static final RecordMetadata METADATA;

    public static boolean isLongSequence(RecordCursorFactory factory) {
        return factory instanceof LongSequenceCursorFactory || factory instanceof SeedingLongSequenceCursorFactory;
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args != null) {
            final int argCount = args.size();
            final BoundExpression countExpr = args.getQuick(0);
            final int countType = countExpr.getDataType();

            if (argCount == 1 && ColumnType.isConvertibleFrom(countType, ColumnType.LONG)) {
                if (countExpr instanceof ConstantExpression constant) {
                    SharedRandom.validateConvertibleToLong(constant, position);
                }
                return null;
            }

            if (
                    argCount > 2
                            && ColumnType.isSameOrBuiltInWideningCast(countType, ColumnType.LONG)
                            && ColumnType.isSameOrBuiltInWideningCast(args.getQuick(1).getDataType(), ColumnType.LONG)
                            && ColumnType.isSameOrBuiltInWideningCast(args.getQuick(2).getDataType(), ColumnType.LONG)
            ) {
                return null;
            }
        }
        throw SqlException.position(position).put("invalid arguments");
    }

    @Override
    public String getSignature() {
        return "long_sequence(v)";
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.CURSOR;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        if (args != null) {
            final int argCount = args.size();
            final Function countFunc = args.getQuick(0);

            if (argCount == 1 && ColumnType.isConvertibleFrom(countFunc.getType(), ColumnType.LONG)) {
                try {
                    return new CursorFunction(new LongSequenceCursorFactory(METADATA, countFunc));
                } catch (UnsupportedOperationException ex) {
                    throw SqlException.position(position).put("argument type ")
                            .put(ColumnType.nameOf(countFunc.getType())).put(" is not supported");
                }
            }

            final Function seedLoFunc;
            final Function seedHiFunc;
            if (
                    argCount > 2
                            && ColumnType.isSameOrBuiltInWideningCast(countFunc.getType(), ColumnType.LONG)
                            && ColumnType.isSameOrBuiltInWideningCast((seedLoFunc = args.getQuick(1)).getType(), ColumnType.LONG)
                            && ColumnType.isSameOrBuiltInWideningCast((seedHiFunc = args.getQuick(2)).getType(), ColumnType.LONG)
            ) {
                final Function function = new CursorFunction(
                        new SeedingLongSequenceCursorFactory(METADATA, countFunc, seedLoFunc, seedHiFunc)
                );
                for (int i = 3; i < argCount; i++) {
                    Misc.free(args.getQuick(i));
                }
                return function;
            }
        }
        throw SqlException.position(position).put("invalid arguments");
    }

    private static class LongSequenceCursorFactory extends AbstractRecordCursorFactory implements BatchSourceProvider {
        protected final TableFunctionArguments countArgument;
        private final Function countFunc;
        private final LongSequenceRecordCursor cursor = new LongSequenceRecordCursor();

        public LongSequenceCursorFactory(RecordMetadata metadata, Function countFunc) {
            super(metadata);
            this.countFunc = countFunc;
            this.countArgument = new TableFunctionArguments(countFunc);
            if (countFunc.isConstant()) {
                // a constant count of a type that has no LONG value, such as DOUBLE, fails the call here
                cursor.of(count());
            }
        }

        @Override
        public ExplainNode explain(ObjList<CharSequence> arguments) {
            return new ExplainNode("Function Scan").table("long_sequence").detail("count", arguments.getQuick(0));
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            cursor.of(openCount(executionContext));
            cursor.circuitBreaker = executionContext.getCircuitBreaker();
            cursor.toTop();
            seed(executionContext);
            return cursor;
        }

        @Override
        public BatchSource newBatchSource(IntList columnIndexes) {
            return new LongSequenceBatchSource(this, columnIndexes);
        }
        @Override
        public int getOrderedColumnIndex() {
            return 0;
        }

        // The produced relation is always 1..N; deterministic by construction.
        @Override
        public boolean isNonDeterministic() {
            return false;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("long_sequence");
            sink.meta("count");
            // a runtime-constant count, such as a scalar sub-query, takes its value when the cursor opens
            if (countFunc.isConstant()) {
                sink.val(count());
            } else {
                sink.val(countFunc);
            }
        }

        @Override
        protected void _close() {
            Misc.free(countFunc);
        }

        long openCount(SqlExecutionContext executionContext) throws SqlException {
            try (var ignored = countArgument.open(executionContext)) {
                return count();
            }
        }

        void seed(SqlExecutionContext executionContext) throws SqlException {
        }

        /**
         * Closes the arguments that the waiting step of a batch open evaluated, see {@link TableFunctionArguments#open}.
         */
        @Nullable Throwable closeArguments(@Nullable Throwable failure) {
            return countArgument.release(failure);
        }

        // a negative count produces no rows
        private long count() {
            return Math.max(0L, countFunc.getLong(null));
        }
    }

    static class LongSequenceRecord implements Record {
        private long value;

        @Override
        public long getLong(int col) {
            return value;
        }

        @Override
        public long getRowId() {
            return value;
        }

        long getValue() {
            return value;
        }

        void next() {
            value++;
        }

        void of(long value) {
            this.value = value;
        }
    }

    static class LongSequenceRecordCursor implements RecordCursor {

        private final LongSequenceRecord recordA = new LongSequenceRecord();
        private final LongSequenceRecord recordB = new LongSequenceRecord();
        private SqlExecutionCircuitBreaker circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        private long recordCount;

        @Override
        public void close() {
        }

        @Override
        public Record getRecord() {
            return recordA;
        }

        @Override
        public Record getRecordB() {
            return recordB;
        }

        @Override
        public boolean hasNext() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            if (recordA.getValue() < recordCount) {
                recordA.next();
                return true;
            }
            return false;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            ((LongSequenceRecord) record).of(atRowId);
        }

        @Override
        public long size() {
            return recordCount;
        }

        @Override
        public void toTop() {
            recordA.of(0);
        }

        void of(long recordCount) {
            this.recordCount = recordCount;
        }
    }

    private static class SeedingLongSequenceCursorFactory extends LongSequenceCursorFactory {
        private final Rnd rnd = new Rnd();
        private final TableFunctionArguments seedArguments;
        private final Function seedHiFunc;
        private final Function seedLoFunc;
        // a constant seed, read when the call binds, as a constant count is
        private long seedHi;
        private long seedLo;

        public SeedingLongSequenceCursorFactory(RecordMetadata metadata, Function countFunc, Function seedLoFunc, Function seedHiFunc) {
            super(metadata, countFunc);
            this.seedArguments = new TableFunctionArguments(seedLoFunc, seedHiFunc);
            this.seedLoFunc = seedLoFunc;
            this.seedHiFunc = seedHiFunc;
            if (seedLoFunc.isConstant()) {
                seedLo = seedLoFunc.getLong(null);
            }
            if (seedHiFunc.isConstant()) {
                seedHi = seedHiFunc.getLong(null);
            }
        }

        @Override
        public ExplainNode explain(ObjList<CharSequence> arguments) {
            return super.explain(arguments).detail("seed", arguments.getQuick(1) + ", " + arguments.getQuick(2));
        }

        // The rnd seeds are reset on every open, so even downstream seeded rnd_* draws are reproducible.
        @Override
        void seed(SqlExecutionContext executionContext) throws SqlException {
            try (var ignored = seedArguments.open(executionContext)) {
                rnd.reset(
                        seedLoFunc.isConstant() ? seedLo : seedLoFunc.getLong(null),
                        seedHiFunc.isConstant() ? seedHi : seedHiFunc.getLong(null)
                );
            }
            executionContext.setRandom(rnd);
        }

        @Override
        public void toPlan(PlanSink sink) {
            super.toPlan(sink);
            sink.meta("seedLo");
            seedToPlan(sink, seedLoFunc, seedLo);
            sink.meta("seedHi");
            seedToPlan(sink, seedHiFunc, seedHi);
        }

        @Override
        @Nullable Throwable closeArguments(@Nullable Throwable failure) {
            return seedArguments.release(super.closeArguments(failure));
        }

        @Override
        protected void _close() {
            final Throwable failure = countArgument.closeFunctions(null);
            CairoException.rethrowCleanupFailure(seedArguments.closeFunctions(failure));
        }

        private static void seedToPlan(PlanSink sink, Function seedFunc, long constantSeed) {
            if (seedFunc.isConstant()) {
                sink.val(constantSeed);
            } else {
                sink.val(seedFunc);
            }
        }
    }

    static {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
        METADATA = metadata;
    }

    private static final class LongSequenceBatchSource implements BatchSource {
        private final BatchView batch;
        private final LongSequenceCursorFactory factory;
        private final boolean isXRead;
        private long count;
        private long next;

        private LongSequenceBatchSource(LongSequenceCursorFactory factory, IntList columnIndexes) {
            assert columnIndexes.size() == 0 || columnIndexes.size() == 1 && columnIndexes.getQuick(0) == 0;
            this.factory = factory;
            this.isXRead = columnIndexes.size() > 0;
            this.batch = new BatchView(columnIndexes.size());
        }

        @Override
        public void close() {
            Misc.free(batch);
            Misc.free(factory);
        }

        @Override
        public @Nullable BatchView next() {
            final int rowCount = (int) Math.min(BatchRuntime.BATCH_ROW_COUNT, count - next);
            if (rowCount == 0) {
                return null;
            }
            if (isXRead) {
                final ColumnBuffer buffer = batch.getBuffer(0, ColumnType.LONG);
                buffer.clear();
                for (int i = 1; i <= rowCount; i++) {
                    buffer.appendLong(next + i);
                }
                buffer.publish(batch.getColumn(0), null);
            }
            batch.setRowCount(rowCount);
            next += rowCount;
            return batch;
        }

        /**
         * Evaluates the arguments in a step of the open that can suspend at their waits.
         */
        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            batch.open(open.getExecutionContext().getMemoryTracker());
            next = 0;
            open.await(this::evaluateArguments);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return batch.release(factory.closeArguments(failure));
        }

        private void evaluateArguments(BatchOpen open) throws SqlException {
            final SqlExecutionContext executionContext = open.getExecutionContext();
            count = factory.openCount(executionContext);
            factory.seed(executionContext);
            CairoException.rethrowCleanupFailure(factory.closeArguments(null));
        }

        @Override
        public long reportedSize() {
            return count;
        }
    }
}

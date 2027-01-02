/*******************************************************************************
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

package io.questdb.test.tools;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.tools.TestUtils.CursorFunctionFactory;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;

/**
 * Registers a synthetic FROM/JOIN table function whose cursor factory counts its own closes.
 * <p>
 * This is the fixture for the cursor-factory OWNERSHIP tests: the optimiser instantiates a table
 * function while parsing the FROM clause and holds it in flight until code generation takes it over
 * ({@code TableFunctionSources#takeFactory}), so every compile path that throws in between has to
 * close it exactly once -- a miss leaks, a double close is a use-after-free. The counter deliberately
 * counts every {@code close()} call rather than every effective release, because the guard in
 * {@code AbstractRecordCursorFactory} swallows repeated closes and would hide the double close these
 * tests exist to catch.
 * <p>
 * A function registered with a close failure hands out factories that throw it from every
 * {@code close()}, after they counted the call and closed what they wrap. That is the fixture for the
 * cleanup paths that have to carry on, and report, when a close fails.
 * <p>
 * The factories also count their {@code getCursor()} calls, for tests that check whether a factory a
 * compile created ran.
 */
public final class TableFunctionTestUtils {

    private TableFunctionTestUtils() {
    }

    public static void register(
            CairoEngine engine,
            String functionName,
            int executionRequirements,
            ObjList<CloseCountingRecordCursorFactory> instantiatedFactories
    ) throws SqlException {
        register(engine, functionName, executionRequirements, instantiatedFactories, null);
    }

    public static void register(
            CairoEngine engine,
            String functionName,
            int executionRequirements,
            ObjList<CloseCountingRecordCursorFactory> instantiatedFactories,
            @Nullable RuntimeException closeFailure
    ) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
        descriptors.add(new FunctionFactoryDescriptor(new CursorFunctionFactory() {
            @Override
            public int getExecutionRequirements() {
                return executionRequirements;
            }

            @Override
            public String getSignature() {
                return functionName + "()";
            }

            @Override
            public Function newInstance(
                    int position,
                    ObjList<Function> args,
                    IntList argPositions,
                    CairoConfiguration configuration,
                    SqlExecutionContext executionContext
            ) {
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("permission", ColumnType.VARCHAR));
                final CloseCountingRecordCursorFactory factory =
                        new CloseCountingRecordCursorFactory(new EmptyTableRecordCursorFactory(metadata), closeFailure);
                instantiatedFactories.add(factory);
                return new CursorFunction(factory);
            }
        }));
        Assert.assertNull(engine.getFunctionFactoryCache().getFactories().get(functionName));
        engine.getFunctionFactoryCache().getFactories().put(functionName, descriptors);
    }

    /**
     * Registers {@code pass_cursor(C)}, a table function that returns the rows of its cursor argument, a sub-query
     * binding compiles.
     */
    public static void registerPassCursor(CairoEngine engine) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
        descriptors.add(new FunctionFactoryDescriptor(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "pass_cursor(C)";
            }

            @Override
            public boolean isCursor() {
                return true;
            }

            @Override
            public Function newInstance(
                    int position,
                    ObjList<Function> args,
                    IntList argPositions,
                    CairoConfiguration configuration,
                    SqlExecutionContext executionContext
            ) {
                return args.getQuick(0);
            }
        }));
        Assert.assertNull(engine.getFunctionFactoryCache().getFactories().get("pass_cursor"));
        engine.getFunctionFactoryCache().getFactories().put("pass_cursor", descriptors);
    }

    public static void unregister(CairoEngine engine, String functionName) {
        engine.getFunctionFactoryCache().getFactories().remove(functionName);
    }

    public static class CloseCountingRecordCursorFactory implements RecordCursorFactory, BatchSourceProvider {
        private final @Nullable RuntimeException closeFailure;
        private final RecordCursorFactory delegate;
        private int closeCount;
        private int cursorCount;

        private CloseCountingRecordCursorFactory(RecordCursorFactory delegate, @Nullable RuntimeException closeFailure) {
            this.delegate = delegate;
            this.closeFailure = closeFailure;
        }

        @Override
        public void close() {
            closeCount++;
            delegate.close();
            if (closeFailure != null) {
                throw closeFailure;
            }
        }

        @Override
        public ExplainNode explain(ObjList<CharSequence> arguments) {
            return new ExplainNode("Empty table");
        }

        @Override
        public BatchSource newBatchSource(IntList columnIndexes) {
            return new BatchSource() {
                @Override
                public void close() {
                    CloseCountingRecordCursorFactory.this.close();
                }

                @Override
                public BatchView next() {
                    return null;
                }

                @Override
                public void beginOpen(BatchOpen open) {
                    cursorCount++;
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    return failure;
                }

                @Override
                public long reportedSize() {
                    return 0;
                }
            };
        }

        public int getCloseCount() {
            return closeCount;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            cursorCount++;
            return delegate.getCursor(executionContext);
        }

        public int getCursorCount() {
            return cursorCount;
        }

        @Override
        public RecordMetadata getMetadata() {
            return delegate.getMetadata();
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return delegate.recordCursorSupportsRandomAccess();
        }

        @Override
        public void toPlan(PlanSink sink) {
            delegate.toPlan(sink);
        }
    }
}

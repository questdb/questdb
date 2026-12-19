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

package io.questdb.test.griffin;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.BatchCallback;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.LegacyPlanner;
import io.questdb.griffin.MatViewSqlValidator;
import io.questdb.griffin.SqlCompilerFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.griffin.model.QueryModel;
import io.questdb.legacy.griffin.LegacyPlannerImpl;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Transient;
import io.questdb.test.TestCairoEngineFactory;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The engine's compilers, with legacy compilers that count the statements, batches and view queries they compile, and
 * compilers that count the calls of the entry points that plan with the logical-plan planner whatever
 * {@link io.questdb.cairo.CairoConfiguration#isSqlLegacyPlannerEnabled()} says, so that a test tells which planner
 * served a statement. A test can make those entry points fail, as a defect of the logical-plan planner would.
 */
public final class CountingSqlCompilerFactory implements SqlCompilerFactory {
    private final AtomicInteger legacyCompiles = new AtomicInteger();
    private final AtomicInteger legacyMatViewSqlReads = new AtomicInteger();
    private final AtomicInteger newPlannerCompiles = new AtomicInteger();
    private final AtomicReference<Throwable> newPlannerFailure = new AtomicReference<>();

    /**
     * Engines that compile with this factory.
     */
    public TestCairoEngineFactory engineFactory() {
        return configuration -> new CairoEngine(configuration) {
            @Override
            public SqlCompilerFactory getSqlCompilerFactory() {
                return CountingSqlCompilerFactory.this;
            }
        };
    }

    @Override
    public SqlCompilerImpl getInstance(CairoEngine engine) {
        return new SqlCompilerImpl(engine) {
            @Override
            public ExecutionModel generateExecutionModel(CharSequence sqlText, SqlExecutionContext executionContext) throws SqlException {
                enterNewPlanner();
                return super.generateExecutionModel(sqlText, executionContext);
            }

            @Override
            public RecordCursorFactory generateSelectWithRetries(
                    @Transient QueryModel initialQueryModel,
                    @Transient SqlExecutionContext executionContext,
                    boolean generateProgressLogger
            ) throws SqlException {
                enterNewPlanner();
                return super.generateSelectWithRetries(initialQueryModel, executionContext, generateProgressLogger);
            }

            @Override
            public RecordCursorFactory generateSelectWithoutRetries(
                    @Transient QueryModel queryModel,
                    @Transient SqlExecutionContext executionContext,
                    boolean generateProgressLogger
            ) throws SqlException {
                enterNewPlanner();
                return super.generateSelectWithoutRetries(queryModel, executionContext, generateProgressLogger);
            }

            @Override
            public ExecutionModel generateViewExecutionModel(
                    CharSequence viewSql,
                    SqlExecutionContext executionContext,
                    LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> outDependencies
            ) throws SqlException {
                enterNewPlanner();
                return super.generateViewExecutionModel(viewSql, executionContext, outDependencies);
            }

            @Override
            public void validateMatViewSql(
                    MatViewDefinition viewDefinition,
                    boolean isCompiling,
                    boolean isReadingBareNamesAsColumns,
                    SqlExecutionContext executionContext,
                    MatViewSqlValidator validator
            ) throws SqlException {
                enterNewPlanner();
                super.validateMatViewSql(viewDefinition, isCompiling, isReadingBareNamesAsColumns, executionContext, validator);
            }
        };
    }

    /**
     * The count of statements, batches and view queries the legacy planner compiled.
     */
    public int getLegacyCompiles() {
        return legacyCompiles.get();
    }

    /**
     * The count of the materialized view SQL validations and bare select-list name collections the legacy planner ran.
     */
    public int getLegacyMatViewSqlReads() {
        return legacyMatViewSqlReads.get();
    }

    /**
     * The count of calls of generateExecutionModel(), generateViewExecutionModel(), generateSelectWithRetries() and
     * generateSelectWithoutRetries(), the entry points that plan with the logical-plan planner whatever the legacy
     * switch says.
     */
    public int getNewPlannerCompiles() {
        return newPlannerCompiles.get();
    }

    @Override
    public LegacyPlanner newLegacyPlanner(CairoEngine engine) {
        return new LegacyPlannerImpl(engine, legacyEngine -> new io.questdb.legacy.griffin.SqlCompilerImpl(legacyEngine) {
            @Override
            public @NotNull CompiledQuery compile(@NotNull CharSequence sqlText, @NotNull SqlExecutionContext executionContext) throws SqlException {
                legacyCompiles.incrementAndGet();
                return super.compile(sqlText, executionContext);
            }

            @Override
            public void collectMatViewBareSelectNames(
                    MatViewDefinition viewDefinition,
                    SqlExecutionContext executionContext,
                    LowerCaseCharSequenceHashSet sink
            ) throws SqlException {
                legacyMatViewSqlReads.incrementAndGet();
                super.collectMatViewBareSelectNames(viewDefinition, executionContext, sink);
            }

            @Override
            public void compileBatch(
                    @NotNull CharSequence batchText,
                    @NotNull SqlExecutionContext executionContext,
                    BatchCallback batchCallback,
                    @NotNull io.questdb.griffin.SqlCompiler owner
            ) throws Exception {
                legacyCompiles.incrementAndGet();
                super.compileBatch(batchText, executionContext, batchCallback, owner);
            }

            @Override
            public RecordCursorFactory generateViewFactory(CharSequence viewSql, SqlExecutionContext executionContext) throws SqlException {
                legacyCompiles.incrementAndGet();
                return super.generateViewFactory(viewSql, executionContext);
            }

            @Override
            public void validateMatViewSql(
                    MatViewDefinition viewDefinition,
                    boolean isCompiling,
                    boolean isReadingBareNamesAsColumns,
                    SqlExecutionContext executionContext,
                    io.questdb.legacy.griffin.MatViewSqlValidator validator
            ) throws SqlException {
                legacyMatViewSqlReads.incrementAndGet();
                super.validateMatViewSql(viewDefinition, isCompiling, isReadingBareNamesAsColumns, executionContext, validator);
            }
        });
    }

    /**
     * Makes each entry point {@link #getNewPlannerCompiles()} counts throw {@code failure}, or none when it is null.
     */
    public void setNewPlannerFailure(@Nullable Throwable failure) {
        newPlannerFailure.set(failure);
    }

    private void enterNewPlanner() throws SqlException {
        newPlannerCompiles.incrementAndGet();
        final Throwable failure = newPlannerFailure.get();
        if (failure instanceof SqlException e) {
            throw e;
        }
        if (failure instanceof RuntimeException e) {
            throw e;
        }
        if (failure instanceof Error e) {
            throw e;
        }
    }
}

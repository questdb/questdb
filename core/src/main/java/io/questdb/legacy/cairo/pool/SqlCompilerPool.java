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

package io.questdb.legacy.cairo.pool;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.pool.AbstractMultiTenantPool;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.pool.PoolTenant;
import io.questdb.cairo.pool.ResourcePoolSupervisor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.BatchCallback;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.ExpiryValidationResult;
import io.questdb.griffin.LegacySqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.legacy.griffin.ExpressionParserListener;
import io.questdb.legacy.griffin.MatViewQueryValidator;
import io.questdb.legacy.griffin.MatViewSqlValidator;
import io.questdb.legacy.griffin.QueryBuilder;
import io.questdb.legacy.griffin.SqlCompiler;
import io.questdb.legacy.griffin.SqlCompilerFactory;
import io.questdb.legacy.griffin.SqlUtil;
import io.questdb.legacy.griffin.model.ExecutionModel;
import io.questdb.legacy.griffin.model.ExpressionNode;
import io.questdb.legacy.griffin.model.IQueryModel;
import io.questdb.legacy.griffin.model.InsertModel;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.CharSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public final class SqlCompilerPool extends AbstractMultiTenantPool<SqlCompilerPool.C> {
    // The table tokens below are fake, only needed to satisfy the contract of the base class.
    // These tokens do not represent real tables, so they should never be used in that context.
    // Should be used only as a key for pool entries, and should stay internal to the pool.
    // It also should be kept in mind that some details of these fake tokens can make it into
    // logs, such as the directory names, and they do not (and really should not) exist on disk.
    private static final TableToken[] TOKENS = {
            new TableToken("blue", "/compilers/blue/", null, 0, false, false, false),
            new TableToken("red", "/compilers/red/", null, 0, false, false, false),
            new TableToken("green", "/compilers/green/", null, 0, false, false, false)
    };
    private final SqlCompilerFactory compilerFactory;
    private final CairoEngine engine;
    private final Rnd rnd = new Rnd();

    public SqlCompilerPool(CairoEngine engine, SqlCompilerFactory compilerFactory) {
        // Passing zero as TTL, because SqlCompiler instances are expected to be returned to the pool immediately
        // after usage. The `releaseInactive()` method is also overridden to return with hardcoded 'false' for the
        // same reason. It is not meant to be called.
        super(engine.getConfiguration(), (engine.getConfiguration().getSqlCompilerPoolCapacity() / engine.getConfiguration().getPoolSegmentSize()) + 1, 0L);
        this.engine = engine;
        this.compilerFactory = compilerFactory;
    }

    public C get() {
        return super.get(getRandToken());
    }

    @Override
    public boolean releaseInactive() {
        // noop, should not be used
        return false;
    }

    private TableToken getRandToken() {
        return TOKENS[rnd.nextPositiveInt() % TOKENS.length];
    }

    @Override
    protected byte getListenerSrc() {
        return PoolListener.SRC_SQL_COMPILER;
    }

    @Override
    protected C newTenant(TableToken tableToken, Entry<C> rootEntry, Entry<C> entry, int index, @Nullable ResourcePoolSupervisor<C> supervisor) {
        return new C(
                compilerFactory.getInstance(engine),
                this,
                tableToken,
                rootEntry,
                entry,
                index
        );
    }

    public static class C implements SqlCompiler, LegacySqlCompiler, PoolTenant<C> {
        private final SqlCompiler delegate;
        private final int index;
        private final Entry<C> rootEntry;
        private Entry<C> entry;
        private AbstractMultiTenantPool<C> pool;
        private TableToken tableToken;

        public C(
                SqlCompiler delegate,
                AbstractMultiTenantPool<C> pool,
                TableToken tableToken,
                Entry<C> rootEntry,
                Entry<C> entry,
                int index
        ) {
            this.delegate = delegate;
            this.pool = pool;
            this.tableToken = tableToken;
            this.rootEntry = rootEntry;
            this.entry = entry;
            this.index = index;
        }

        @Override
        public @Nullable String addExplicitColumnNames(
                MatViewDefinition viewDefinition,
                ObjList<CharSequence> viewColumnNames,
                SqlExecutionContext executionContext,
                GenericRecordMetadata sqlColumns
        ) {
            return delegate.addExplicitColumnNames(viewDefinition, viewColumnNames, executionContext, sqlColumns);
        }

        @Override
        public void clear() {
            delegate.clear();
        }

        @Override
        public void collectMatViewBareSelectNames(
                MatViewDefinition viewDefinition,
                SqlExecutionContext executionContext,
                LowerCaseCharSequenceHashSet sink
        ) throws SqlException {
            delegate.collectMatViewBareSelectNames(viewDefinition, executionContext, sink);
        }

        @Override
        public void close() {
            // revert any debug flags
            setFullFatJoins(false);
            // Release what the borrow still owns. A model the caller abandoned - a generateExecutionModel()
            // result nothing generated from - can still hold a factory, and the compiler sits idle in the
            // pool until someone borrows it again. A full clear() would also drop the SQL text and the
            // flyweight CompiledQuery, which the caller may still be reading.
            freeUntransferredTableNameFunctions();
            final SqlCompilerPool pool = (SqlCompilerPool) this.pool;
            if (pool != null && entry != null) {
                if (pool.returnToPool(this)) {
                    return;
                }
            }
            delegate.close();
        }

        @Override
        public void collectOtherReadDependencies(
                CharSequence viewSql,
                SqlExecutionContext executionContext,
                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies,
                SqlUtil.ViewCompileRecord compileRecord,
                boolean isOrderByKept
        ) throws SqlException {
            delegate.collectOtherReadDependencies(viewSql, executionContext, dependencies, compileRecord, isOrderByKept);
        }

        @Override
        public CompiledQuery compile(CharSequence sqlText, SqlExecutionContext ctx) throws SqlException {
            return delegate.compile(sqlText, ctx);
        }

        @Override
        public void compileBatch(CharSequence batchText, SqlExecutionContext sqlExecutionContext, BatchCallback batchCallback, io.questdb.griffin.SqlCompiler owner) throws Exception {
            delegate.compileBatch(batchText, sqlExecutionContext, batchCallback, owner);
        }

        @Override
        public boolean execute(Operation op, SqlExecutionContext executionContext) throws SqlException {
            return delegate.execute(op, executionContext);
        }

        @Override
        public long expiryTimestampThreshold(SqlExecutionContext executionContext, RecordMetadata metadata, CharSequence predicate, CharSequence timestampColumn) {
            return delegate.expiryTimestampThreshold(executionContext, metadata, predicate, timestampColumn);
        }

        @Override
        public void freeUntransferredTableNameFunctions() {
            delegate.freeUntransferredTableNameFunctions();
        }

        @Override
        public boolean isExpiryCleanupReclaiming(SqlExecutionContext executionContext, RecordMetadata metadata, CharSequence predicate) {
            return delegate.isExpiryCleanupReclaiming(executionContext, metadata, predicate);
        }

        @Override
        public ExecutionModel generateExecutionModel(CharSequence sqlText, SqlExecutionContext executionContext) throws SqlException {
            return delegate.generateExecutionModel(sqlText, executionContext);
        }

        @Override
        public RecordCursorFactory generateViewFactory(CharSequence viewSql, SqlExecutionContext executionContext) throws SqlException {
            return delegate.generateViewFactory(viewSql, executionContext);
        }

        @Override
        public RecordCursorFactory generateSelectWithRetries(
                IQueryModel queryModel,
                @Nullable InsertModel insertModel,
                SqlExecutionContext executionContext,
                boolean generateProgressLogger
        ) throws SqlException {
            return delegate.generateSelectWithRetries(queryModel, insertModel, executionContext, generateProgressLogger);
        }

        @Override
        public RecordCursorFactory generateSelectWithoutRetries(
                IQueryModel queryModel,
                SqlExecutionContext executionContext,
                boolean generateProgressLogger
        ) throws SqlException {
            return delegate.generateSelectWithoutRetries(queryModel, executionContext, generateProgressLogger);
        }

        @Override
        public ExecutionModel generateViewExecutionModel(
                CharSequence viewSql,
                SqlExecutionContext executionContext,
                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies
        ) throws SqlException {
            return delegate.generateViewExecutionModel(viewSql, executionContext, dependencies);
        }

        @Override
        public RecordCursorFactory generateViewMetadataFactory(
                CharSequence viewSql,
                SqlExecutionContext executionContext,
                SqlUtil.ViewCompileRecord compileRecord
        ) throws SqlException {
            return delegate.generateViewMetadataFactory(viewSql, executionContext, compileRecord);
        }

        @Override
        public BytecodeAssembler getAsm() {
            return delegate.getAsm();
        }

        public SqlCompiler getDelegate() {
            return delegate;
        }

        @Override
        public CairoEngine getEngine() {
            return delegate.getEngine();
        }

        @Override
        public Entry<C> getEntry() {
            return entry;
        }

        @Override
        public int getIndex() {
            return index;
        }

        @Override
        public Entry<C> getRootEntry() {
            return rootEntry;
        }

        @Override
        public TableToken getTableToken() {
            return tableToken;
        }

        @Override
        public void goodbye() {
            entry = null;
            pool = null;
        }

        @Override
        public ExpressionNode parseExpression(CharSequence expression) throws SqlException {
            return delegate.parseExpression(expression);
        }

        @Override
        public QueryBuilder query() {
            return delegate.query();
        }

        @Override
        public ExpiryValidationResult validateExpiryPredicateOnMetadata(SqlExecutionContext executionContext, RecordMetadata metadata, CharSequence predicate, int position) throws SqlException {
            return delegate.validateExpiryPredicateOnMetadata(executionContext, metadata, predicate, position);
        }

        @Override
        public void refresh(ResourcePoolSupervisor<C> supervisor) {
            clear();
        }

        @Override
        public void setEnableJitNullChecks(boolean value) {
            delegate.setEnableJitNullChecks(value);
        }

        @Override
        public void setFullFatJoins(boolean fullFatJoins) {
            delegate.setFullFatJoins(fullFatJoins);
        }

        @Override
        public ExpressionNode testParseExpression(CharSequence expression, IQueryModel model) throws SqlException {
            return delegate.testParseExpression(expression, model);
        }

        @Override
        public void testParseExpression(CharSequence expression, ExpressionParserListener listener) throws SqlException {
            delegate.testParseExpression(expression, listener);
        }

        @Override
        public void toSink(@NotNull CharSink<?> sink) {
            sink.put("SqlCompilerPool.C{index=").put(index).put(", tableToken=").put(tableToken).put('}');
        }

        @Override
        public void updateTableToken(TableToken tableToken) {
            this.tableToken = tableToken;
        }

        @Override
        public void compileMatViewSql(
                SqlExecutionContext executionContext,
                CharSequence matViewName,
                String sql,
                int sqlPosition,
                MatViewQueryValidator validator
        ) throws SqlException {
            delegate.compileMatViewSql(executionContext, matViewName, sql, sqlPosition, validator);
        }

        @Override
        public void validateMatViewSql(
                MatViewDefinition viewDefinition,
                boolean isCompiling,
                boolean isReadingBareNamesAsColumns,
                SqlExecutionContext executionContext,
                MatViewSqlValidator validator
        ) throws SqlException {
            delegate.validateMatViewSql(viewDefinition, isCompiling, isReadingBareNamesAsColumns, executionContext, validator);
        }
    }
}

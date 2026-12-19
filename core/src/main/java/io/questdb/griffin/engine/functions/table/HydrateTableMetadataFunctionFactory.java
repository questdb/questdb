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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MetadataCacheWriter;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Force re-hydrates the MetadataCache cache.
 * Either give:
 * A wildcard on its own: hydrate_table_metadata('*')
 * or  A set of table names:  hydrate_table_metadata('foo', 'bah')
 * This should only be run when there are no other metadata changes in play, as it will force push re-read metadata.
 */
public class HydrateTableMetadataFunctionFactory implements RecordFreeFunctionFactory {
    private static final Log LOG = LogFactory.getLog(HydrateTableMetadataFunctionFactory.class);
    private static final String SIGNATURE = "hydrate_table_metadata(V)";

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final SqlExecutionContext executionContext = bindContext.getExecutionContext();
        executionContext.getSecurityContext().authorizeSystemAdmin();
        if (args == null || args.size() == 0) {
            throw SqlException.$(position, "no arguments provided");
        }
        final CairoEngine engine = executionContext.getCairoEngine();
        boolean hasValidTable = false;
        if (args.size() == 1) {
            final CharSequence tableName = getBoundTableName(args, argPositions, 0);
            if (tableName.length() == 1 && tableName.charAt(0) == '*') {
                ObjHashSet<TableToken> tableHashSet = new ObjHashSet<>();
                engine.getTableTokens(tableHashSet, false);
                hasValidTable = tableHashSet.size() > 0;
            }
        }
        if (!hasValidTable) {
            for (int i = 0, n = args.size(); i < n; i++) {
                final CharSequence tableName = getBoundTableName(args, argPositions, i);
                if (tableName.length() == 1 && tableName.charAt(0) == '*' && args.size() > 1) {
                    throw SqlException.$(position, "cannot use wildcard alongside other table names");
                }
                if (engine.getTableTokenIfExists(tableName) != null) {
                    hasValidTable = true;
                }
            }
        }
        if (!hasValidTable) {
            throw SqlException.$(position, "no valid table names provided");
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public Constness getConstness() {
        return Constness.ROW;
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        // Authorized before the table names resolve, not only when the function runs: otherwise whether
        // compilation fails with "no valid table names" would disclose which tables exist.
        sqlExecutionContext.getSecurityContext().authorizeSystemAdmin();
        // check if there are no args
        if (args == null || args.size() == 0) {
            throw SqlException.$(position, "no arguments provided");
        }

        final CairoEngine engine = sqlExecutionContext.getCairoEngine();
        ObjList<TableToken> tableTokens = new ObjList<>();

        // check for hydrate_table_metadata('*') case
        if (args.size() == 1) {
            final CharSequence tableName = getTableName(args, argPositions, 0);
            if (tableName.length() == 1 && tableName.charAt(0) == '*') {
                ObjHashSet<TableToken> tableHashSet = new ObjHashSet<>();
                engine.getTableTokens(tableHashSet, false);
                tableTokens = tableHashSet.getList();
                LOG.info().$("rehydrating all tables").$();
            }
        }

        // if we didn't hit the above case, then hydrate based on the other table names
        if (tableTokens.size() == 0) {
            for (int i = 0, n = args.size(); i < n; i++) {
                final CharSequence tableName = getTableName(args, argPositions, i);

                if (tableName.length() == 1 && tableName.charAt(0) == '*' && args.size() > 1) {
                    throw SqlException.$(position, "cannot use wildcard alongside other table names");
                }

                final TableToken tableToken = engine.getTableTokenIfExists(tableName);
                if (tableToken == null) {
                    LOG.error().$("table does not exist [table=").$safe(tableName).I$();
                } else {
                    tableTokens.add(tableToken);
                }
            }
        }

        if (tableTokens.size() > 0) {
            final Function result = new HydrateTableMetadataFunction(tableTokens, engine, position);
            Misc.freeObjList(args);
            return result;
        } else {
            throw SqlException.$(position, "no valid table names provided");
        }
    }

    private static CharSequence getBoundTableName(ObjList<BoundExpression> args, IntList argPositions, int index) throws SqlException {
        final BoundExpression arg = args.getQuick(index);
        final int type = arg.getDataType();
        if (!(arg instanceof ConstantExpression constant)
                || !(ColumnType.isSymbolOrStringOrVarchar(type) || ColumnType.isChar(type) || ColumnType.isNull(type))) {
            throw SqlException.$(argPositions.getQuick(index), "STRING constant expected");
        }
        final CharSequence tableName = ColumnType.isChar(type)
                ? (constant.getCharValue() == 0 ? null : constant.getChars())
                : constant.getStr();
        if (tableName == null) {
            throw SqlException.$(argPositions.getQuick(index), "table name cannot be NULL");
        }
        return tableName;
    }

    /**
     * The table name the argument at the given index spells.
     *
     * @throws SqlException at the argument's position when it is not a text constant or is NULL
     */
    private static CharSequence getTableName(ObjList<Function> args, IntList argPositions, int index) throws SqlException {
        final Function arg = args.getQuick(index);
        final int type = arg.getType();
        if (!arg.isConstant() || !(ColumnType.isSymbolOrStringOrVarchar(type) || ColumnType.isChar(type) || ColumnType.isNull(type))) {
            throw SqlException.$(argPositions.getQuick(index), "STRING constant expected");
        }
        return SqlUtil.getTableName(arg, argPositions.getQuick(index));
    }

    private static class HydrateTableMetadataFunction extends BooleanFunction implements RecordFreeFunctionFactory.Bool {
        private final int functionPosition;
        private final ObjList<TableToken> tableTokens;
        private CairoEngine engine;

        public HydrateTableMetadataFunction(@NotNull ObjList<TableToken> tableTokens, @NotNull CairoEngine engine, int functionPosition) {
            this.tableTokens = tableTokens;
            this.engine = engine;
            this.functionPosition = functionPosition;
        }

        @Override
        public boolean getBool(Record rec) {
            return getBool();
        }

        @Override
        public boolean getBool() {
            return true;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            executionContext.getSecurityContext().authorizeSystemAdmin();
            engine = executionContext.getCairoEngine();
            super.init(symbolTableSource, executionContext);
            for (int i = 0, n = tableTokens.size(); i < n; i++) {
                final TableToken tableToken = tableTokens.getQuick(i);
                if (!tableToken.isSystem()) {
                    try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
                        metadataRW.hydrateTable(tableTokens.getQuick(i));
                    } catch (Throwable e) {
                        if (e instanceof CairoException) {
                            ((CairoException) e).position(functionPosition);
                        }
                        throw e;
                    }
                }
            }
        }

        @Override
        public boolean isThreadSafe() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(SIGNATURE);
        }
    }
}

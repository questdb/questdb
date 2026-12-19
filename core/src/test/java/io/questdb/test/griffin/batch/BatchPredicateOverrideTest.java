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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.engine.functions.eq.EqIntFunctionFactory;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.jit.JitUtil;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class BatchPredicateOverrideTest extends AbstractCairoTest {
    @Test
    public void testJitUsesBoundEquality() throws Exception {
        checkOverride(false);
    }

    @Test
    public void testParquetStatisticsUseBoundEquality() throws Exception {
        checkOverride(true);
    }

    private static int count(String predicate, boolean expectJit) throws SqlException {
        try (RecordCursorFactory factory = select("select i from t where " + predicate);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertEquals(expectJit, factory.usesCompiledFilter());
            int rows = 0;
            while (cursor.hasNext()) {
                rows++;
            }
            return rows;
        }
    }

    private void checkOverride(boolean parquet) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (i int, ts timestamp) timestamp(ts) partition by day bypass wal");
            execute("insert into t values (1,1),(2,2),(3,3),(4,4),(5,'1970-01-02')");
            if (parquet) {
                execute("alter table t convert partition to parquet list '1970-01-01'");
            }
            final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
            final int jitMode = context.getJitMode();
            final boolean pruning = context.isParquetRowGroupPruningEnabled();
            final ObjList<FunctionFactoryDescriptor> equalities = engine.getFunctionFactoryCache().getFactories().get("=");
            final Equality override = new Equality();
            int index = 0;
            while (!equalities.getQuick(index).getFactory().getSignature().equals(override.getSignature())) {
                index++;
            }
            final FunctionFactoryDescriptor original = equalities.getQuick(index);
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                context.setJitMode(parquet ? SqlJitMode.JIT_MODE_DISABLED : SqlJitMode.JIT_MODE_ENABLED);
                context.setParquetRowGroupPruningEnabled(parquet);
                ParquetRowGroupFilter.resetRowGroupsSkipped();
                Assert.assertEquals(0, count("i=99", !parquet && JitUtil.isJitSupported()));
                if (parquet) {
                    Assert.assertEquals(1, ParquetRowGroupFilter.getRowGroupsSkipped());
                }
                equalities.setQuick(index, new FunctionFactoryDescriptor(override));
                for (String predicate : new String[]{"i=99", "i=99 or i=100"}) {
                    override.reads = 0;
                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    Assert.assertEquals(5, count(predicate, false));
                    Assert.assertEquals(5, override.reads);
                    Assert.assertEquals(0, ParquetRowGroupFilter.getRowGroupsSkipped());
                }
            } finally {
                equalities.setQuick(index, original);
                context.setQueryEngine(QueryEngine.LEGACY);
                context.setJitMode(jitMode);
                context.setParquetRowGroupPruningEnabled(pruning);
            }
        });
    }

    private static final class Equality extends EqIntFunctionFactory implements RecordFreeFunctionFactory {
        private int reads;

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            final Function left = args.getQuick(0);
            final Function right = args.getQuick(1);
            class AlwaysTrue extends BooleanFunction implements BinaryFunction, RecordFreeFunctionFactory.Bool {
                @Override
                public boolean getBool() {
                    reads++;
                    return true;
                }

                @Override
                public boolean getBool(Record record) {
                    return getBool();
                }

                @Override
                public Function getLeft() {
                    return left;
                }

                @Override
                public Function getRight() {
                    return right;
                }
            }
            return new AlwaysTrue();
        }
    }
}

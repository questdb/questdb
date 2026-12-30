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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFlags;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.StrBindVariable;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.regex.ILikeSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.regex.LikeSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.regex.MatchSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.regex.SymbolKeySetProvider;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class PlanTablesTest extends AbstractCairoTest {

    @Test
    public void testCachedFactoryKeepsCompileTimeSymbolCount() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_SYMBOL_NOT_EQUALS_COUNT, 3);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', '2024-01-01T00:00:00.000000Z'), ('b', '2024-01-01T00:00:01.000000Z')");
            // FilterOnExcludedValues compile-time symbol-count invalidation is LEGACY-specific;
            // BATCH picks Index Scan vs Frame Scan per selectivity and is verified below.
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = select(compiler, "SELECT * FROM t WHERE s != 'a'", sqlExecutionContext)
            ) {
                Assert.assertEquals(0, engine.getBusyReaderCount());
                planSink.of(factory, sqlExecutionContext);
                TestUtils.assertContains(planSink.getSink(), "FilterOnExcludedValues");
                execute("""
                        INSERT INTO t VALUES
                        ('c', '2024-01-01T00:00:02.000000Z'),
                        ('d', '2024-01-01T00:00:03.000000Z'),
                        ('e', '2024-01-01T00:00:04.000000Z')
                        """);
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("the cached index plan must be rejected once the symbol count passes the limit");
                } catch (TableReferenceOutOfDateException ignored) {
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertQuery("SELECT * FROM t WHERE s != 'a'")
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Index Scan")
                    .withBatchPlanContaining("Table Scan | t", "filter: s != 'a'")
                    .withPlanNotContaining("FilterOnExcludedValues")
                    .timestamp("ts")
                    .returns("""
                            s\tts
                            b\t2024-01-01T00:00:01.000000Z
                            c\t2024-01-01T00:00:02.000000Z
                            d\t2024-01-01T00:00:03.000000Z
                            e\t2024-01-01T00:00:04.000000Z
                            """);
        });
    }

    @Test
    public void testDeclarationAgreesWithInstance() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<FunctionFactory> factories = new ObjList<>();
            factories.add(new LikeSymbolFunctionFactory());
            factories.add(new ILikeSymbolFunctionFactory());
            factories.add(new MatchSymbolFunctionFactory());
            final String[] texts = {"abc", "a%", "%a", "%a%", "a_c", "a\\%", "%", "%%", "", null};
            for (int f = 0, n = factories.size(); f < n; f++) {
                final FunctionFactory factory = factories.getQuick(f);
                for (int s = 0; s < 2; s++) {
                    final boolean isStatic = s == 0;
                    for (String text : texts) {
                        assertAgreement(factory, isStatic, new ConstantExpression().ofString(text, 0), StrConstant.newInstance(text));
                        assertAgreement(factory, isStatic, new ConstantExpression().ofVarchar(text == null ? null : new Utf8String(text), 0),
                                text == null ? VarcharConstant.NULL : new VarcharConstant(text));
                    }
                    assertAgreement(factory, isStatic, new ConstantExpression().ofNull(0), NullConstant.NULL);
                    assertAgreement(factory, isStatic, new ConstantExpression().ofChar('a', 0), new CharConstant('a'));
                    assertAgreement(factory, isStatic, new ConstantExpression().ofChar('%', 0), new CharConstant('%'));
                    assertAgreement(factory, isStatic, new ConstantExpression().ofChar((char) 0, 0), new CharConstant((char) 0));
                    final StrBindVariable bindVariable = new StrBindVariable();
                    assertAgreement(factory, isStatic, new BindVariableExpression().of("$1", ColumnType.STRING,
                            FunctionFlags.of(bindVariable), 0), bindVariable);
                }
            }
        });
    }

    @Test
    public void testCompileAllocationDoesNotScaleWithUnusedColumns() throws Exception {
        assertMemoryLeak(() -> {
            final int unusedColumnCount = 400;
            final StringSink ddl = new StringSink();
            ddl.put("CREATE TABLE wde (ts TIMESTAMP, s SYMBOL, a DOUBLE, b LONG");
            for (int i = 0; i < unusedColumnCount; i++) {
                ddl.put(", c").put(i).put(" DOUBLE");
            }
            ddl.put(") TIMESTAMP(ts) PARTITION BY DAY");
            execute(ddl);
            execute("CREATE TABLE nrw (ts TIMESTAMP, s SYMBOL, a DOUBLE, b LONG) TIMESTAMP(ts) PARTITION BY DAY");
            final String rows = """
                    VALUES
                    ('2024-01-01T00:00:00.000000Z', 'x', 1.5, 1),
                    ('2024-01-01T00:00:01.000000Z', 'y', 2.5, -1)
                    """;
            execute("INSERT INTO wde (ts, s, a, b) " + rows);
            execute("INSERT INTO nrw (ts, s, a, b) " + rows);
            // QueryPlanner detaches planTables and planNodePools into PreparedBatchPlan on BATCH,
            // so PlanTables pool-reuse allocation budgets apply to LEGACY compilation.
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                final long narrowBytes = compileAllocatedBytes(scope.getBean(), compiler, "SELECT ts, a FROM nrw WHERE b > 0 AND s = 'x'");
                final long wideBytes = compileAllocatedBytes(scope.getBean(), compiler, "SELECT ts, a FROM wde WHERE b > 0 AND s = 'x'");
                // the frame factory keeps a reference to the name of every column, 8 bytes at most
                Assert.assertTrue("unused columns add allocation to a compile", wideBytes - narrowBytes <= 16L * unusedColumnCount);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertQuery("SELECT ts, a FROM wde WHERE b > 0 AND s = 'x'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\ta
                            2024-01-01T00:00:00.000000Z\t1.5
                            """);
        });
    }

    @Test
    public void testCompileAllocationPerIndexedSymbolKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'k1'),
                    ('2024-01-01T00:00:01.000000Z', 'x'),
                    ('2024-01-01T00:00:02.000000Z', 'k209')
                    """);
            final int extraKeyCount = 200;
            final String fewKeys = symbolInQuery(10);
            final String manyKeys = symbolInQuery(10 + extraKeyCount);
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                final long fewKeysBytes = compileAllocatedBytes(scope.getBean(), compiler, fewKeys);
                final long manyKeysBytes = compileAllocatedBytes(scope.getBean(), compiler, manyKeys);
                // a key function with its text, about 360 bytes, and the index row cursor factory that reads the key
                Assert.assertTrue("an indexed symbol key allocates more than one key function", manyKeysBytes - fewKeysBytes <= 600L * extraKeyCount);
            }
            assertQuery(manyKeys)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2024-01-01T00:00:00.000000Z\tk1
                            2024-01-01T00:00:02.000000Z\tk209
                            """);
        });
    }

    @Test
    public void testCompileAllocationPerIndexedSymbolBindKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'k1'),
                    ('2024-01-01T00:00:01.000000Z', 'x'),
                    ('2024-01-01T00:00:02.000000Z', 'k1009')
                    """);
            final int extraKeyCount = 1_000;
            bindVariableService.clear();
            for (int i = 0; i < 10 + extraKeyCount; i++) {
                bindVariableService.setStr(i, "k" + i);
            }
            final String fewKeys = bindSymbolInQuery(10);
            final String manyKeys = bindSymbolInQuery(10 + extraKeyCount);
            // QueryPlanner detaches planTables and planNodePools into PreparedBatchPlan on BATCH,
            // so per-bind-key pool-reuse allocation budgets apply to LEGACY compilation.
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                final long fewKeysBytes = compileAllocatedBytes(scope.getBean(), compiler, fewKeys);
                final long manyKeysBytes = compileAllocatedBytes(scope.getBean(), compiler, manyKeys);
                // the bind variable key function and the row cursor factory that reads its key, without the
                // row cursor only a read from a row id needs
                Assert.assertTrue("an indexed symbol bind key allocates more than its key", manyKeysBytes - fewKeysBytes <= 132L * extraKeyCount);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertQuery(manyKeys)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2024-01-01T00:00:00.000000Z\tk1
                            2024-01-01T00:00:02.000000Z\tk1009
                            """);
        });
    }

    @Test
    public void testCompileAllocationPerTimestampInLiteral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 0),
                    ('2024-01-01T00:00:01.000000Z', 1),
                    ('2024-01-01T00:03:29.000000Z', 209)
                    """);
            final int extraLiteralCount = 200;
            final String fewLiterals = timestampInQuery(10);
            final String manyLiterals = timestampInQuery(10 + extraLiteralCount);
            // QueryPlanner detaches planTables and planNodePools into PreparedBatchPlan on BATCH,
            // so per-literal pool-reuse allocation budgets apply to LEGACY compilation.
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                final long fewLiteralsBytes = compileAllocatedBytes(scope.getBean(), compiler, fewLiterals);
                final long manyLiteralsBytes = compileAllocatedBytes(scope.getBean(), compiler, manyLiterals);
                // the text constant the literal binds to, which reads as VARCHAR nowhere, and the point interval of the
                // scan, about 120 bytes together
                Assert.assertTrue("a timestamp IN literal allocates more than its text and its interval", manyLiteralsBytes - fewLiteralsBytes <= 136L * extraLiteralCount);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertQuery(manyLiterals)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tv
                            2024-01-01T00:00:00.000000Z\t0
                            2024-01-01T00:00:01.000000Z\t1
                            2024-01-01T00:03:29.000000Z\t209
                            """);
        });
    }

    @Test
    public void testCompileHoldsOneReaderAtATime() throws Exception {
        assertMemoryLeak(() -> {
            final int tableCount = 20;
            final StringSink sql = new StringSink();
            final StringSink expected = new StringSink();
            expected.put("v\n");
            for (int i = 0; i < tableCount; i++) {
                execute("CREATE TABLE t" + i + " (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t" + i + " VALUES ('a', " + i + ", '2024-01-01T00:00:00.000000Z'), ('b', -1, '2024-01-01T00:00:01.000000Z')");
                if (i > 0) {
                    sql.put(" UNION ALL ");
                }
                sql.put("SELECT v FROM t").put(i).put(i % 2 == 0 ? " WHERE v >= 0" : " WHERE s = 'a'");
                expected.put(i).put('\n');
            }
            final AtomicInteger acquisitions = new AtomicInteger();
            final AtomicInteger maxBusyReaders = new AtomicInteger();
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (factoryType == PoolListener.SRC_READER && (event == PoolListener.EV_GET || event == PoolListener.EV_CREATE)) {
                    acquisitions.incrementAndGet();
                    maxBusyReaders.accumulateAndGet(engine.getBusyReaderCount(), Math::max);
                }
            });
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try (RecordCursorFactory ignored = select(compiler, sql.toString(), sqlExecutionContext)) {
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                Assert.assertEquals(1, maxBusyReaders.getAndSet(0));
                acquisitions.set(0);
                try (RecordCursorFactory ignored = select(compiler, "SELECT x.v, y.v FROM t0 x CROSS JOIN t0 y WHERE x.s = 'a' AND y.s = 'b'",
                        sqlExecutionContext)) {
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                Assert.assertEquals(1, maxBusyReaders.get());
                Assert.assertEquals(2, acquisitions.get());
            } finally {
                engine.setPoolListener(null);
            }
            assertQuery(sql.toString())
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expected.toString());
            assertQuery("SELECT x.v, y.v FROM t0 x CROSS JOIN t0 y WHERE x.s = 'a' AND y.s = 'b'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            v\tv1
                            0\t-1
                            """);
        });
    }

    @Test
    public void testDroppedTableFailsGenerationAndReleasesReaders() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, '2024-01-01T00:00:00.000000Z')");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final ExecutionModel model = compiler.generateExecutionModel("SELECT v FROM t WHERE s = 'a'", sqlExecutionContext);
                Assert.assertEquals(0, engine.getBusyReaderCount());
                execute("DROP TABLE t");
                try {
                    Misc.free(compiler.generateSelectWithRetries(model.getQueryModel(), sqlExecutionContext, false));
                    Assert.fail("generation must fail for a dropped table");
                } catch (SqlException e) {
                    Assert.assertTrue(e.isTableDoesNotExist());
                    Assert.assertEquals(14, e.getPosition());
                    TestUtils.assertEquals("table does not exist [table=t]", e.getFlyweightMessage());
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }
        });
    }

    @Test
    public void testFactoryColumnCopiesAgree() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        s SYMBOL CAPACITY 512 NOCACHE,
                        v DOUBLE PARQUET(plain, zstd(3)),
                        x INT
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS (ts, s)
                    """);
            execute("ALTER TABLE t ALTER COLUMN x TYPE LONG");
            execute("ALTER TABLE t ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (v)");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t");
            final PlanTables tables = new PlanTables();
            final PlanTable table = tables.acquire(token, 0, sqlExecutionContext);
            try (TableReader reader = engine.getReader(token)) {
                final TableReaderMetadata metadata = reader.getMetadata();
                Assert.assertEquals(metadata.getMetadataVersion(), table.getMetadataVersion());
                Assert.assertEquals(metadata.getColumnCount(), table.getColumnCount());
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    assertColumnCopy(TableColumnMetadata.copyOf(metadata, i, metadata.getColumnName(i)),
                            table.newColumnMetadata(i, table.getColumnName(i)));
                }
                final TableColumnMetadata s = metadata.getColumnMetadata(metadata.getColumnIndex("s"));
                Assert.assertTrue(s.isCovering());
                Assert.assertTrue(s.isDedupKeyFlag());
                Assert.assertFalse(s.isSymbolCacheFlag());
                Assert.assertEquals(512, s.getSymbolCapacity());
                Assert.assertNotEquals(0, metadata.getColumnMetadata(metadata.getColumnIndex("v")).getParquetEncodingConfig());
                Assert.assertTrue(metadata.getColumnMetadata(metadata.getColumnIndex("x")).isTypeConverted());
                Assert.assertTrue(table.hasCoveringIndex(metadata.getColumnIndex("s")));
                Assert.assertEquals(0, table.getCoveredPosition(metadata.getColumnIndex("s"), metadata.getColumnIndex("v")));
                Assert.assertEquals(-1, table.getCoveredPosition(metadata.getColumnIndex("s"), metadata.getColumnIndex("x")));
                Assert.assertTrue(table.getTableDescriptor().hasConvertedColumns());
                Assert.assertEquals(metadata.getTimestampType(), table.getTableDescriptor().getTimestampType());
            } finally {
                tables.clear();
            }
        });
    }

    @Test
    public void testInterruptedReaderOpenFailsGenerationAsInterruption() throws Exception {
        // A reader open that fails because the statement was cancelled or timed out fails the generation with that
        // interruption, so that a caller which falls back on a SQL error, such as SHOW CREATE MATERIALIZED VIEW, stops
        // instead. Any other failure to open the reader is a SQL error at the table.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, '2024-01-01T00:00:00.000000Z')");
            final String sql = "SELECT v FROM t WHERE s = 'a'";
            // 0 opens the reader, 1 fails as cancelled, 2 as timed out, 3 with an error of the table
            final AtomicInteger failure = new AtomicInteger();
            try (
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                        @Override
                        public TableReader getReader(TableToken tableToken, long version) {
                            failOpen(failure.get());
                            return super.getReader(tableToken, version);
                        }

                        @Override
                        public TableReader getReader(TableToken tableToken) {
                            failOpen(failure.get());
                            return super.getReader(tableToken);
                        }
                    }.with(AllowAllSecurityContext.INSTANCE);
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                final String[] interruptions = {"cancelled by user", "timeout, query aborted"};
                for (int i = 0; i < interruptions.length; i++) {
                    final ExecutionModel model = compiler.generateExecutionModel(sql, context);
                    failure.set(i + 1);
                    try {
                        Misc.free(compiler.generateSelectWithRetries(model.getQueryModel(), context, false));
                        Assert.fail("generation must fail with the interruption");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        TestUtils.assertEquals(interruptions[i], e.getFlyweightMessage());
                    } finally {
                        failure.set(0);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                final ExecutionModel model = compiler.generateExecutionModel(sql, context);
                failure.set(3);
                try {
                    Misc.free(compiler.generateSelectWithRetries(model.getQueryModel(), context, false));
                    Assert.fail("generation must fail with the error of the table");
                } catch (SqlException e) {
                    Assert.assertEquals(sql.indexOf("t WHERE"), e.getPosition());
                    TestUtils.assertEquals("[-1]: could not open the table", e.getFlyweightMessage());
                } finally {
                    failure.set(0);
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
                assertQuery(sql)
                        .withContext(context)
                        .noLeakCheck()
                        .returns("""
                                v
                                1
                                """);
            }
        });
    }

    @Test
    public void testLatestByJitFilterHoldsOneReaderAtATime() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, k SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('a', 'x', 1, '2024-01-01T00:00:00.000000Z'),
                    ('b', 'x', 2, '2024-01-01T00:00:01.000000Z'),
                    ('a', 'y', 3, '2024-01-01T00:00:02.000000Z'),
                    ('b', 'x', -4, '2024-01-01T00:00:03.000000Z')
                    """);
            final String sql = "SELECT * FROM t WHERE k = 'x' AND v > 0 LATEST ON ts PARTITION BY s";
            final AtomicInteger maxBusyReaders = new AtomicInteger();
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (factoryType == PoolListener.SRC_READER && (event == PoolListener.EV_GET || event == PoolListener.EV_CREATE)) {
                    maxBusyReaders.accumulateAndGet(engine.getBusyReaderCount(), Math::max);
                }
            });
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory ignored = select(compiler, sql, sqlExecutionContext)
            ) {
                Assert.assertEquals(0, engine.getBusyReaderCount());
                Assert.assertEquals(1, maxBusyReaders.get());
            } finally {
                engine.setPoolListener(null);
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Latest By    |       |       1 |
                            |* 1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [s]
                                  timestamp: ts
                              1 - filter: k = 'x' AND v > 0
                                  order: ts desc
                            
                            Note
                              - output ordered by ts
                            """)
                    .withPlanContaining("jit: true")
                    .returns("""
                            s\tk\tv\tts
                            a\tx\t1\t2024-01-01T00:00:00.000000Z
                            b\tx\t2\t2024-01-01T00:00:01.000000Z
                            """);
        });
    }

    @Test
    public void testLockedTableFailsGenerationAndReleasesReaders() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, '2024-01-01T00:00:00.000000Z')");
            final String sql = "SELECT v FROM t WHERE s = 'a'";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final ExecutionModel model = compiler.generateExecutionModel(sql, sqlExecutionContext);
                Assert.assertEquals(0, engine.getBusyReaderCount());
                final TableToken token = engine.verifyTableName("t");
                Assert.assertTrue(engine.lockReaders(token));
                try {
                    Misc.free(compiler.generateSelectWithRetries(model.getQueryModel(), sqlExecutionContext, false));
                    Assert.fail("generation must fail while the table's readers are locked");
                } catch (SqlException e) {
                    Assert.assertEquals(sql.indexOf("t WHERE"), e.getPosition());
                    TestUtils.assertContains(e.getFlyweightMessage(), "table is locked: t");
                } finally {
                    engine.unlockReaders(token);
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .returns("""
                            v
                            1
                            """);
        });
    }

    @Test
    public void testMetadataChangeAfterRefreshOutdatesLatestByJitFactory() throws Exception {
        // Generation reads the table facts again, then compiles the LATEST BY JIT filter from them alone: an ALTER
        // that commits once that read took its reader leaves a factory of the columns the read saw, which its cursor
        // reports out of date, as it does for an ALTER after the compile.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, k SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('a', 'x', 1, '2024-01-01T00:00:00.000000Z'),
                    ('b', 'x', 2, '2024-01-01T00:00:01.000000Z')
                    """);
            final String sql = "SELECT * FROM t WHERE k = 'x' AND v > 0 LATEST ON ts PARTITION BY s";
            final AtomicInteger acquisitions = new AtomicInteger();
            final AtomicBoolean isAltered = new AtomicBoolean();
            final AtomicInteger acquisitionsAfterAlter = new AtomicInteger();
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (factoryType != PoolListener.SRC_READER || (event != PoolListener.EV_GET && event != PoolListener.EV_CREATE)
                        || !Chars.equals(tableToken.getTableName(), "t")) {
                    return;
                }
                if (isAltered.get()) {
                    acquisitionsAfterAlter.incrementAndGet();
                } else if (acquisitions.incrementAndGet() == 2) {
                    try {
                        execute("ALTER TABLE t ADD COLUMN w LONG");
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                    isAltered.set(true);
                }
            });
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = select(compiler, sql, sqlExecutionContext)
            ) {
                Assert.assertTrue(isAltered.get());
                Assert.assertEquals(0, acquisitionsAfterAlter.get());
                Assert.assertEquals(0, engine.getBusyReaderCount());
                // BATCH does not expose LEGACY's usesCompiledFilter() flag on BatchRecordCursorFactory.
                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                    Assert.assertTrue(factory.usesCompiledFilter());
                }
                Assert.assertEquals(4, factory.getMetadata().getColumnCount());
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("the cursor must report the table out of date");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "table schema has changed [table=t");
                }
            } finally {
                engine.setPoolListener(null);
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            s\tk\tv\tts\tw
                            a\tx\t1\t2024-01-01T00:00:00.000000Z\tnull
                            b\tx\t2\t2024-01-01T00:00:01.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testMetadataChangeAfterBindingRebindsStatement() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, '2024-01-01T00:00:00.000000Z')");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final ExecutionModel model = compiler.generateExecutionModel("SELECT * FROM t", sqlExecutionContext);
                Assert.assertEquals(0, engine.getBusyReaderCount());
                execute("ALTER TABLE t ADD COLUMN w LONG");
                try (RecordCursorFactory factory = compiler.generateSelectWithRetries(model.getQueryModel(), sqlExecutionContext, false)) {
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals("w", factory.getMetadata().getColumnName(3));
                }
            }
            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            s\tv\tts\tw
                            a\t1\t2024-01-01T00:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testMetadataChangeDuringCompileRebindsStatement() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, '2024-01-01T00:00:00.000000Z')");
            final AtomicBoolean isAltering = new AtomicBoolean();
            final AtomicBoolean isAltered = new AtomicBoolean();
            final AtomicInteger acquisitionsAfterAlter = new AtomicInteger();
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (factoryType != PoolListener.SRC_READER || (event != PoolListener.EV_GET && event != PoolListener.EV_CREATE)
                        || !Chars.equals(tableToken.getTableName(), "t")) {
                    return;
                }
                if (isAltered.get()) {
                    acquisitionsAfterAlter.incrementAndGet();
                } else if (isAltering.compareAndSet(false, true)) {
                    try {
                        execute("ALTER TABLE t ADD COLUMN w LONG");
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                    isAltered.set(true);
                }
            });
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = select(compiler, "SELECT * FROM t WHERE s = 'a'", sqlExecutionContext)
            ) {
                Assert.assertEquals(0, engine.getBusyReaderCount());
                Assert.assertEquals("w", factory.getMetadata().getColumnName(3));
                Assert.assertEquals(3, acquisitionsAfterAlter.get());
            } finally {
                engine.setPoolListener(null);
            }
        });
    }

    @Test
    public void testPatternDeclarationAgreesInGeneration() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('ab', 1, '2024-01-01T00:00:00.000000Z'),
                    ('ba', 2, '2024-01-01T00:00:01.000000Z'),
                    (null, 3, '2024-01-01T00:00:02.000000Z')
                    """);
            assertPattern("s LIKE 'a%'", "1\n");
            assertPattern("s LIKE '%'", "1\n2\n");
            assertPattern("s LIKE '%%'", "1\n2\n");
            assertPattern("s LIKE ''", "");
            assertPattern("s ILIKE '%B'", "1\n");
            assertPattern("NOT s LIKE 'a%'", "2\n3\n");
            assertPattern("s ~ 'b'", "1\n2\n");
            assertPattern("s ~ '^b'", "2\n");
            assertPattern("s !~ '^b'", "1\n3\n");
            assertPattern("NOT s ~ '^b'", "1\n3\n");
            bindVariableService.clear();
            bindVariableService.setStr(0, "b%");
            assertPattern("s LIKE $1", "2\n");
            bindVariableService.clear();
            bindVariableService.setStr(0, "A");
            assertPattern("s ILIKE $1", "");
            bindVariableService.clear();
            bindVariableService.setStr(0, "a$");
            assertPattern("s ~ $1", "2\n");
            bindVariableService.clear();
        });
    }

    @Test
    public void testReaderReleasedAfterBindError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            String sql = "SELECT nope FROM t";
            assertCompileFailureReleasesReaders(sql, sql.indexOf("nope"), "Invalid column: nope", false);
            sql = "SELECT x.v FROM t x JOIN nope y ON x.s = y.s";
            assertCompileFailureReleasesReaders(sql, sql.indexOf("nope"), "table does not exist [table=nope]", false);
            sql = "UPDATE t SET nope = 1";
            assertCompileFailureReleasesReaders(sql, sql.indexOf("nope"), "Invalid column: nope", false);
            sql = "EXPLAIN SELECT nope FROM t";
            assertCompileFailureReleasesReaders(sql, sql.indexOf("nope"), "Invalid column: nope", false);
        });
    }

    @Test
    public void testReaderReleasedAfterExecutionModelOnlyCompile() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.generateExecutionModel("SELECT v FROM t WHERE s = 'a'", sqlExecutionContext);
                compiler.clear();
                Assert.assertEquals(0, engine.getBusyReaderCount());
                compiler.generateExecutionModel("SELECT v FROM t WHERE s = 'a'", sqlExecutionContext);
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testReaderReleasedAfterExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery query = compiler.compile("EXPLAIN SELECT v FROM t WHERE s = 'a'", sqlExecutionContext);
                Assert.assertEquals(CompiledQuery.EXPLAIN, query.getType());
                Misc.free(query.getRecordCursorFactory());
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }
        });
    }

    @Test
    public void testReaderReleasedAfterGenerationError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', '2024-01-01T00:00:00.000000Z')");
            // JoinOperatorPlanning.validateSplice skips the full-fat rejection on BATCH because BATCH
            // buffers each side once, so trigger the full-fat generation error on LEGACY.
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try {
                final String sql = "SELECT * FROM t x SPLICE JOIN t y WHERE x.s = 'a'";
                assertCompileFailureReleasesReaders(sql, sql.indexOf("SPLICE"), "splice join doesn't support full fat mode", true);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReaderReleasedAfterOptimiserError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cities (country SYMBOL INDEX, year INT, population LONG)");
            execute("INSERT INTO cities VALUES ('NL', 2000, 1), ('US', 2010, 2)");
            execute("CREATE TABLE t1 (k INT, n INT)");
            execute("CREATE TABLE t2 (k INT)");
            final String sql = """
                    WITH p AS (cities PIVOT (SUM(population) FOR year IN (SELECT DISTINCT year FROM cities) GROUP BY country))
                    SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT -1, 2) l ON true
                    CROSS JOIN p
                    """;
            assertCompileFailureReleasesReaders(sql, sql.indexOf("-1"), "LIMIT <negative>, <positive> is not allowed", false);
        });
    }

    @Test
    public void testReaderReleasedAfterViewValidation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            String sql = "CREATE VIEW vw AS (SELECT nope FROM t)";
            assertExceptionNoLeakCheck(sql, sql.indexOf("nope"), "Invalid column: nope", sqlExecutionContext);
            Assert.assertEquals(0, engine.getBusyReaderCount());
            sql = "CREATE MATERIALIZED VIEW mv AS (SELECT ts, max(nope) AS m FROM t SAMPLE BY 1h) PARTITION BY DAY";
            assertExceptionNoLeakCheck(sql, sql.indexOf("nope"), "Invalid column: nope", sqlExecutionContext);
            Assert.assertEquals(0, engine.getBusyReaderCount());
            execute("CREATE VIEW vw AS (SELECT v FROM t WHERE s = 'a')");
            Assert.assertEquals(0, engine.getBusyReaderCount());
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, max(v) AS m FROM t SAMPLE BY 1h) PARTITION BY DAY");
            Assert.assertEquals(0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testWideTableClearAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            final StringSink ddl = new StringSink();
            ddl.put("CREATE TABLE wide_t (ts TIMESTAMP");
            for (int i = 0; i < 600; i++) {
                ddl.put(", c").put(i).put(" INT");
            }
            ddl.put(") TIMESTAMP(ts) PARTITION BY DAY");
            execute(ddl);
            execute("INSERT INTO wide_t (ts, c0, c599) VALUES ('2024-01-01T00:00:00.000000Z', 10, 20)");
            execute("CREATE TABLE narrow_t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO narrow_t VALUES ('2024-01-01T00:00:00.000000Z', 42)");

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertQuery("SELECT c0, c599 FROM wide_t")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                c0\tc599
                                10\t20
                                """);
                assertQuery("SELECT a FROM narrow_t")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                a
                                42
                                """);
            }
        });
    }

    private static void failOpen(int failure) {
        switch (failure) {
            case 1 -> throw CairoException.queryCancelled();
            case 2 -> throw CairoException.queryTimedOut();
            case 3 -> throw CairoException.nonCritical().put("could not open the table");
            default -> {
            }
        }
    }

    private static void assertAgreement(FunctionFactory factory, boolean isStatic, BoundExpression boundPattern, Function pattern) throws Exception {
        final ObjList<BoundExpression> boundArgs = new ObjList<>();
        boundArgs.add(new ColumnExpression().of(0, ColumnType.SYMBOL, 0));
        boundArgs.add(boundPattern);
        final boolean isDeclared = factory.isSymbolKeySetProvider(boundArgs, isStatic);
        final ObjList<Function> args = new ObjList<>();
        args.add(new SymbolColumn(0, isStatic));
        args.add(pattern);
        final IntList positions = new IntList();
        positions.add(0);
        positions.add(10);
        final Function function = factory.newInstance(0, args, positions, configuration, sqlExecutionContext);
        try {
            Assert.assertEquals(factory.getSignature() + " static=" + isStatic + " pattern=" + boundPattern,
                    function instanceof SymbolKeySetProvider, isDeclared);
        } finally {
            Misc.free(function);
        }
    }

    private static void assertCompileFailureReleasesReaders(String sql, int position, String message, boolean isFullFatJoins) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(isFullFatJoins);
            try {
                compiler.compile(sql, sqlExecutionContext);
                Assert.fail("compilation must fail");
            } catch (SqlException e) {
                Assert.assertEquals(position, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), message);
            } finally {
                compiler.setFullFatJoins(false);
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());
        }
    }

    private static void assertColumnCopy(TableColumnMetadata expected, TableColumnMetadata actual) {
        TestUtils.assertEquals(expected.getColumnName(), actual.getColumnName());
        Assert.assertEquals(expected.getColumnType(), actual.getColumnType());
        Assert.assertEquals(expected.getIndexType(), actual.getIndexType());
        Assert.assertEquals(expected.getIndexValueBlockCapacity(), actual.getIndexValueBlockCapacity());
        Assert.assertEquals(expected.isSymbolTableStatic(), actual.isSymbolTableStatic());
        Assert.assertNull(expected.getMetadata());
        Assert.assertNull(actual.getMetadata());
        Assert.assertEquals(expected.getWriterIndex(), actual.getWriterIndex());
        Assert.assertEquals(expected.isDedupKeyFlag(), actual.isDedupKeyFlag());
        Assert.assertEquals(expected.getReplacingIndex(), actual.getReplacingIndex());
        Assert.assertEquals(expected.isSymbolCacheFlag(), actual.isSymbolCacheFlag());
        Assert.assertEquals(expected.getSymbolCapacity(), actual.getSymbolCapacity());
        Assert.assertEquals(expected.getOriginalWriterIndex(), actual.getOriginalWriterIndex());
        Assert.assertEquals(expected.isTypeConverted(), actual.isTypeConverted());
        Assert.assertEquals(expected.getParquetEncodingConfig(), actual.getParquetEncodingConfig());
        Assert.assertNull(expected.getCoveringColumnIndices());
        Assert.assertNull(actual.getCoveringColumnIndices());
    }

    private static long compileAllocatedBytes(com.sun.management.ThreadMXBean threadMXBean, SqlCompiler compiler, String sql) throws Exception {
        for (int i = 0; i < 200; i++) {
            Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
        }
        final int compileCount = 20;
        long minBytes = Long.MAX_VALUE;
        for (int round = 0; round < 5; round++) {
            final long allocatedBefore = threadMXBean.getCurrentThreadAllocatedBytes();
            for (int i = 0; i < compileCount; i++) {
                Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
            }
            minBytes = Math.min(minBytes, threadMXBean.getCurrentThreadAllocatedBytes() - allocatedBefore);
        }
        return minBytes / compileCount;
    }

    private static String bindSymbolInQuery(int keyCount) {
        final StringSink sql = new StringSink();
        sql.put("SELECT * FROM t WHERE s IN (");
        for (int i = 0; i < keyCount; i++) {
            sql.put(i > 0 ? ", $" : "$").put(i + 1);
        }
        return sql.put(')').toString();
    }

    private static String symbolInQuery(int keyCount) {
        final StringSink sql = new StringSink();
        sql.put("SELECT * FROM t WHERE s IN (");
        for (int i = 0; i < keyCount; i++) {
            sql.put(i > 0 ? ", 'k" : "'k").put(i).put('\'');
        }
        return sql.put(')').toString();
    }

    private static String timestampInQuery(int literalCount) {
        final StringSink sql = new StringSink();
        sql.put("SELECT * FROM t WHERE ts IN (");
        for (int i = 0; i < literalCount; i++) {
            sql.put(i > 0 ? ", '" : "'").putISODate(1_704_067_200_000_000L + (i % 2 == 0 ? i : literalCount - i) * 1_000_000L).put('\'');
        }
        return sql.put(')').toString();
    }

    private void assertPattern(String predicate, String expectedValues) throws Exception {
        assertQuery("SELECT v FROM t WHERE " + predicate)
                .noLeakCheck()
                .returns("v\n" + expectedValues);
    }
}

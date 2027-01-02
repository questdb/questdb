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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

/**
 * A cursor whose constructor fails closes itself from the constructor's catch block, before the
 * constructor has assigned all of its fields. These tests throw an Error from inside such a
 * constructor and check that the caller gets that Error, that nothing leaks, and that the query
 * runs once the fault is gone.
 */
public class CursorConstructorFailureTest extends AbstractCairoTest {

    @Test
    public void testAsyncStreamGroupByAtomConstructorFailure() throws Exception {
        assertConstructorFailure(
                "io.questdb.griffin.engine.table.AsyncStreamGroupByAtom",
                "SELECT ts, sym, sum(price) s FROM trades WHERE price > 0 SAMPLE BY 1s",
                """
                        ts\tsym\ts
                        2000-01-01T00:00:00.000000Z\tA\t10.0
                        2000-01-01T00:00:01.000000Z\tB\t20.0
                        2000-01-01T00:00:02.000000Z\tA\t30.0
                        2000-01-01T00:00:03.000000Z\tC\t40.0
                        """,
                q -> q.timestamp("ts").noRandomAccess()
                        .withBatchPlanContaining("Stream Group By")
                        .withPlanContaining("Stream Group By")
        );
    }

    @Test
    public void testAsyncStreamGroupByFactoryConstructorFailure() throws Exception {
        assertConstructorFailure(
                "io.questdb.griffin.engine.table.AsyncStreamGroupByRecordCursorFactory",
                "SELECT ts, sym, sum(price) s FROM trades WHERE price > 0 SAMPLE BY 1s",
                """
                        ts\tsym\ts
                        2000-01-01T00:00:00.000000Z\tA\t10.0
                        2000-01-01T00:00:01.000000Z\tB\t20.0
                        2000-01-01T00:00:02.000000Z\tA\t30.0
                        2000-01-01T00:00:03.000000Z\tC\t40.0
                        """,
                q -> q.timestamp("ts").noRandomAccess()
                        .withBatchPlanContaining("Stream Group By")
                        .withPlanContaining("Stream Group By")
        );
    }

    @Test
    public void testFilterOnExcludedValuesFactoryConstructorFailure() throws Exception {
        assertConstructorFailure(
                "io.questdb.griffin.engine.table.FilterOnExcludedValuesRecordCursorFactory",
                "SELECT si, v, ts FROM ti WHERE si NOT IN ('xyz') AND v = 'def'",
                """
                        si\tv\tts
                        abc\tdef\t2024-01-02T00:30:00.000000Z
                        """,
                q -> q.timestamp("ts")
                        .withBatchPlanContaining("Frame Scan", "key filter: si != 'xyz'", "filter: v = 'def'")
                        .withPlanContaining("FilterOnExcludedValues")
        );
    }

    @Test
    public void testFilterOnSubQueryFactoryConstructorFailure() throws Exception {
        assertConstructorFailure(
                "io.questdb.griffin.engine.table.FilterOnSubQueryRecordCursorFactory",
                "SELECT si, v, ts FROM ti WHERE si IN (SELECT si FROM ti WHERE v = 'abc') AND v = 'def'",
                """
                        si\tv\tts
                        abc\tdef\t2024-01-02T00:30:00.000000Z
                        """,
                q -> q.timestamp("ts")
                        .withBatchPlanContaining("Index Scan", "keys: si IN (subquery #1)", "filter: v = 'def'")
                        .withPlanContaining("FilterOnSubQuery")
        );
    }

    @Test
    public void testHorizonJoinCursorConstructorFailure() throws Exception {
        // PostAggregationCircuitBreaker reads the nanosecond clock while the cursor constructor
        // runs, before it assigns the projection functions that close() releases
        assertConstructorFailure(
                "io.questdb.griffin.engine.table.AsyncHorizonJoinRecordCursor",
                "SELECT t.sym, avg(q.bid) a FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h ORDER BY t.sym",
                // trade A at 0s sees bids 10 (0s) and 50 (1s), trade A at 2s sees 30 and 30;
                // trade B at 1s sees 20 and 60; trade C at 3s sees 40 and 40
                """
                        sym\ta
                        A\t30.0
                        B\t40.0
                        C\t40.0
                        """,
                q -> q.expectSize()
                        .withBatchPlanContaining("Horizon Join", "offsets: [0s, 1s]")
                        .withPlanContaining("Async Horizon Join")
        );
    }

    @Test
    public void testLatestByIndexedFilterCursorConstructorFailure() throws Exception {
        // PageFrameMemoryPool reads the parquet cache size inside the try block of the
        // AbstractPageFrameRecordCursor constructor, before the subclass assigns its filter
        assertConstructorFailure(
                "io.questdb.griffin.engine.table.LatestByValueIndexedFilteredRecordCursor",
                "SELECT si, v, ts FROM ti WHERE si = 'abc' AND v <> 'zzz' LATEST ON ts PARTITION BY si",
                // the later of the two 'abc' rows passes the filter
                """
                        si\tv\tts
                        abc\tdef\t2024-01-02T00:30:00.000000Z
                        """,
                q -> q.timestamp("ts")
                        .withBatchPlanContaining("Latest By", "Index Scan", "keys: si = 'abc'")
                        .withPlanContaining("Index backward scan on: si")
        );
    }

    @Test
    public void testMultiHorizonJoinCursorConstructorFailure() throws Exception {
        // PostAggregationCircuitBreaker reads the nanosecond clock while the cursor constructor
        // runs, before it assigns the projection functions that close() releases
        assertConstructorFailure(
                "io.questdb.griffin.engine.table.AsyncMultiHorizonJoinRecordCursor",
                """
                        SELECT t.sym, avg(b.bid) b, avg(k.ask) k
                        FROM trades t
                        HORIZON JOIN bids b ON (sym)
                        HORIZON JOIN asks k ON (sym)
                        LIST (0s, 1s) AS h
                        ORDER BY t.sym
                        """,
                // the bids repeat the quotes of the single horizon join, and each ask is its bid + 1
                """
                        sym\tb\tk
                        A\t30.0\t31.0
                        B\t40.0\t41.0
                        C\t40.0\t41.0
                        """,
                q -> q.expectSize()
                        .withBatchPlanContaining("Horizon Join", "condition: t.sym = b.sym", "condition: t.sym = k.sym")
                        .withPlanContaining("Async Multi Horizon Join")
        );
    }

    @Test
    public void testSortedSymbolIndexFactoryConstructorFailure() throws Exception {
        assertConstructorFailure(
                "io.questdb.griffin.engine.table.SortedSymbolIndexRecordCursorFactory",
                "SELECT si, v, ts FROM ti WHERE ts IN '2024-01-01' ORDER BY si, ts",
                """
                        si\tv\tts
                        abc\tabc\t2024-01-01T00:00:00.000000Z
                        xyz\txyz\t2024-01-01T01:00:00.000000Z
                        """,
                q -> q.withBatchPlanContaining("Index Scan", "order: si, ts")
                        .withPlanContaining("SortedSymbolIndex")
        );
    }

    // The horizon join factories build their cursor at compile time, and the LATEST ON factory
    // builds its cursor when the first execution resolves the symbol, so the fault fires in either
    // select() or getCursor().
    private void assertConstructorFailure(
            String cursorClassName,
            String query,
            String expected,
            UnaryOperator<QueryAssertion> properties
    ) throws Exception {
        assertMemoryLeak(() -> {
            final FaultingConfiguration faultingConfiguration = new FaultingConfiguration(configuration, cursorClassName);
            try (
                    CairoEngine faultingEngine = new CairoEngine(faultingConfiguration) {{
                        // the circuit breakers read the nanosecond clock only with cooperative polling on
                        enableSqlExecutionCooperativePolling();
                    }};
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(faultingEngine, 1)
            ) {
                context.setParallelHorizonJoinEnabled(true);
                createTables(faultingEngine, context);
                try {
                    // Fault injection targets specific legacy factory/cursor constructors via StackWalker;
                    // BATCH still runs the query and .withBatchPlanContaining() assertion below.
                    if (!isBatchEngine(context)) {
                        Throwable thrown = null;
                        faultingConfiguration.isArmed = true;
                        try (
                                RecordCursorFactory factory = faultingEngine.select(query, context);
                                RecordCursor ignore = factory.getCursor(context)
                        ) {
                            // the cursor constructor fails before the cursor is open
                        } catch (Throwable th) {
                            thrown = th;
                        } finally {
                            faultingConfiguration.isArmed = false;
                        }
                        Assert.assertEquals(1, faultingConfiguration.faultCount.get());
                        Assert.assertSame(faultingConfiguration.fault, thrown);
                        Assert.assertEquals(0, thrown.getSuppressed().length);
                    }

                    properties.apply(assertQuery(query).withEngine(faultingEngine).withContext(context).noLeakCheck())
                            .returns(expected);
                } finally {
                    dropTables(faultingEngine, context);
                }
            }
        });
    }

    private static void createTables(CairoEngine engine, SqlExecutionContextImpl context) throws Exception {
        engine.execute("CREATE TABLE ti (si SYMBOL INDEX, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
        engine.execute("""
                INSERT INTO ti VALUES
                ('abc', 'abc', '2024-01-01T00:00:00.000000Z'),
                ('xyz', 'xyz', '2024-01-01T01:00:00.000000Z'),
                ('abc', 'def', '2024-01-02T00:30:00.000000Z'),
                (NULL, NULL, '2024-01-02T01:00:00.000000Z')
                """, context);
        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)", context);
        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", context);
        engine.execute("CREATE TABLE bids (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts)", context);
        engine.execute("CREATE TABLE asks (ts TIMESTAMP, sym SYMBOL, ask DOUBLE) TIMESTAMP(ts)", context);
        engine.execute("""
                INSERT INTO trades VALUES
                ('2000-01-01T00:00:00.000000Z', 'A', 10.0),
                ('2000-01-01T00:00:01.000000Z', 'B', 20.0),
                ('2000-01-01T00:00:02.000000Z', 'A', 30.0),
                ('2000-01-01T00:00:03.000000Z', 'C', 40.0)
                """, context);
        engine.execute("""
                INSERT INTO quotes VALUES
                ('2000-01-01T00:00:00.000000Z', 'A', 10.0),
                ('2000-01-01T00:00:00.000000Z', 'B', 20.0),
                ('2000-01-01T00:00:00.000000Z', 'C', 40.0),
                ('2000-01-01T00:00:01.000000Z', 'A', 50.0),
                ('2000-01-01T00:00:02.000000Z', 'A', 30.0),
                ('2000-01-01T00:00:02.000000Z', 'B', 60.0)
                """, context);
        engine.execute("INSERT INTO bids SELECT ts, sym, bid FROM quotes", context);
        engine.execute("INSERT INTO asks SELECT ts, sym, bid + 1 FROM quotes", context);
    }

    private static void dropTables(CairoEngine engine, SqlExecutionContextImpl context) throws Exception {
        engine.execute("DROP TABLE IF EXISTS ti", context);
        engine.execute("DROP TABLE IF EXISTS trades", context);
        engine.execute("DROP TABLE IF EXISTS quotes", context);
        engine.execute("DROP TABLE IF EXISTS bids", context);
        engine.execute("DROP TABLE IF EXISTS asks", context);
    }

    // Throws an Error from the configuration getters that the cursor constructors call, but only
    // while the given cursor class is being constructed and only while armed.
    private static class FaultingConfiguration extends CairoConfigurationWrapper {
        private final String cursorClassName;
        private final OutOfMemoryError fault;
        private final AtomicInteger faultCount = new AtomicInteger();
        private volatile boolean isArmed;

        FaultingConfiguration(CairoConfiguration delegate, String cursorClassName) {
            super(delegate);
            this.cursorClassName = cursorClassName;
            this.fault = new OutOfMemoryError("simulated failure in the " + cursorClassName + " constructor");
        }

        @Override
        public @NotNull NanosecondClock getNanosecondClock() {
            failInsideCursorConstructor();
            return super.getNanosecondClock();
        }

        @Override
        public int getSqlParallelFilterDispatchLimit() {
            failInsideCursorConstructor();
            return super.getSqlParallelFilterDispatchLimit();
        }

        @Override
        public long getSqlParquetCacheMemorySize() {
            failInsideCursorConstructor();
            return super.getSqlParquetCacheMemorySize();
        }

        private void failInsideCursorConstructor() {
            if (isArmed && StackWalker.getInstance().walk(frames -> frames.anyMatch(
                    frame -> frame.getClassName().equals(cursorClassName) && frame.getMethodName().equals("<init>")))
            ) {
                faultCount.incrementAndGet();
                throw fault;
            }
        }
    }
}

/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2024 QuestDB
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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.pool.ResourcePoolSupervisor;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.view.ViewCompilerJob;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.std.Chars;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TableFunctionTestUtils;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TripAtCheckCircuitBreaker;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

public class PivotTest extends AbstractSqlParserTest {

    public static String ddlCities = """
            CREATE TABLE cities (
                country VARCHAR, name VARCHAR, year INT, population INT
            );""";
    public static String ddlMonthlySales = "CREATE TABLE monthly_sales (empid INT, amount INT, month TEXT);";
    public static String ddlSensors = """
            CREATE TABLE IF NOT EXISTS sensors (
              timestamp TIMESTAMP,
              vehicle_id SYMBOL,
              sensor_name SYMBOL,
              int_value LONG,
              str_value STRING
            ) timestamp(timestamp) PARTITION BY DAY;
            """;
    public static String ddlTrades = """
            CREATE TABLE 'trades' (
              symbol SYMBOL,
              side SYMBOL,
              price DOUBLE,
              amount DOUBLE,
              timestamp TIMESTAMP
            ) timestamp (timestamp) PARTITION BY NONE""";
    public static String dmlCities =
            """
                    INSERT INTO cities VALUES
                        ('NL', 'Amsterdam', 2000, 1005),
                        ('NL', 'Amsterdam', 2010, 1065),
                        ('NL', 'Amsterdam', 2020, 1158),
                        ('US', 'Seattle', 2000, 564),
                        ('US', 'Seattle', 2010, 608),
                        ('US', 'Seattle', 2020, 738),
                        ('US', 'New York City', 2000, 8015),
                        ('US', 'New York City', 2010, 8175),
                        ('US', 'New York City', 2020, 8772);""";
    public static String dmlMonthlySales = """
             INSERT INTO monthly_sales VALUES
                        (1, 10000, 'JAN'),
                (1, 400, 'JAN'),
                        (2, 4500, 'JAN'),
                        (2, 35000, 'JAN'),
                        (1, 5000, 'FEB'),
                        (1, 3000, 'FEB'),
                        (2, 200, 'FEB'),
                        (2, 90500, 'FEB'),
                        (1, 6000, 'MAR'),
                        (1, 5000, 'MAR'),
                        (2, 2500, 'MAR'),
                        (2, 9500, 'MAR'),
                        (1, 8000, 'APR'),
                        (1, 10000, 'APR'),
                        (2, 800, 'APR'),
                        (2, 4500, 'APR');\
            """;
    public static String dmlSensors = """
            INSERT INTO sensors
            SELECT
                date_trunc('milliseconds', timestamp_sequence('2025-01-01', 1L) + (x / 2000)) AS timestamp,
                'AAA' || lpad(((x / 20) % 100)::string, 3, '0') AS vehicle_id,
                CASE
                    WHEN x % 20 < 10 THEN 'i' || lpad((x % 10)::string, 3, '0')
                    ELSE 's' || lpad(((x % 10))::string, 3, '0')
                END AS sensor_name,
                CASE WHEN x % 20 < 10 THEN rnd_long() % 1000 ELSE NULL END AS int_value,
                CASE WHEN x % 20 >= 10 THEN 'val_' || rnd_int() % 1000 ELSE NULL END AS str_value
            FROM long_sequence(10000) x;""";
    public static String dmlTrades = """
            INSERT INTO trades(symbol,side,price,amount,timestamp)\s
            VALUES ('ADA-USDT','sell',0.9716,94.2581,'2024-12-19T08:10:00.062000Z'),
             ('ADA-USD','sell',0.9716,94.2581,'2024-12-19T08:10:00.062000Z'),
             ('BTC-USDT','buy',101502.2,5.775E-5,'2024-12-19T08:10:00.136000Z'),
             ('BTC-USD','buy',101502.2,5.775E-5,'2024-12-19T08:10:00.136000Z'),
             ('BTC-USDT','sell',101502.1,1.4443E-4,'2024-12-19T08:10:00.138000Z'),
             ('BTC-USD','sell',101502.1,1.4443E-4,'2024-12-19T08:10:00.138000Z'),
             ('BTC-USDT','buy',101502.2,3.4654E-4,'2024-12-19T08:10:00.244000Z'),
             ('BTC-USD','buy',101502.2,3.4654E-4,'2024-12-19T08:10:00.244000Z'),
             ('DOGE-USDT','sell',0.36051,47.831939,'2024-12-19T08:10:00.322000Z'),
             ('DOGE-USD','sell',0.36051,47.831939,'2024-12-19T08:10:00.322000Z'),
             ('DOGE-USDT','sell',0.36046,978.95676,'2024-12-19T08:10:00.322000Z'),
             ('DOGE-USD','sell',0.36046,978.95676,'2024-12-19T08:10:00.322000Z'),
             ('DOGE-USDT','buy',0.36047,8683.359195,'2024-12-19T08:10:00.392000Z'),
             ('DOGE-USD','buy',0.36047,8683.359195,'2024-12-19T08:10:00.392000Z'),
             ('BTC-USDT','buy',101502.2,9.359E-5,'2024-12-19T08:10:00.424000Z'),
             ('BTC-USD','buy',101502.2,9.359E-5,'2024-12-19T08:10:00.424000Z'),
             ('USDT-USDC','buy',0.9994,135.321,'2024-12-19T08:10:00.548000Z'),
             ('ADA-USDT','sell',0.9716,1763.2036,'2024-12-19T08:10:00.552000Z'),
             ('ADA-USD','sell',0.9716,1763.2036,'2024-12-19T08:10:00.552000Z'),
             ('ADA-USDT','sell',0.9716,5117.169,'2024-12-19T08:10:00.559000Z'),
             ('ADA-USD','sell',0.9716,5117.169,'2024-12-19T08:10:00.559000Z'),
             ('BTC-USDT','buy',101502.2,1.4449E-4,'2024-12-19T08:10:00.600000Z'),
             ('BTC-USD','buy',101502.2,1.4449E-4,'2024-12-19T08:10:00.600000Z'),
             ('BTC-USDT','buy',101502.2,1.7339E-4,'2024-12-19T08:10:00.665999Z'),
             ('BTC-USD','buy',101502.2,1.7339E-4,'2024-12-19T08:10:00.665999Z'),
             ('BTC-USDT','buy',101502.2,2.889E-5,'2024-12-19T08:10:00.693000Z'),
             ('BTC-USD','buy',101502.2,2.889E-5,'2024-12-19T08:10:00.693000Z'),
             ('ETH-USDT','sell',3678.25,0.026994,'2024-12-19T08:10:00.700999Z'),
             ('ETH-USD','sell',3678.25,0.026994,'2024-12-19T08:10:00.700999Z'),
             ('BTC-USDT','buy',101502.2,2.889E-5,'2024-12-19T08:10:00.716999Z'),
             ('BTC-USD','buy',101502.2,2.889E-5,'2024-12-19T08:10:00.716999Z'),
             ('BTC-USDT','buy',101502.2,8.3806E-4,'2024-12-19T08:10:00.724000Z'),
             ('BTC-USD','buy',101502.2,8.3806E-4,'2024-12-19T08:10:00.724000Z'),
             ('BTC-USDT','sell',101502.1,0.02973634,'2024-12-19T08:10:00.732999Z'),
             ('BTC-USD','sell',101502.1,0.02973634,'2024-12-19T08:10:00.732999Z'),
             ('BTC-USDT','sell',101502.1,0.06976683,'2024-12-19T08:10:00.732999Z'),
             ('BTC-USD','sell',101502.1,0.06976683,'2024-12-19T08:10:00.732999Z'),
             ('BTC-USDT','sell',101500.9,0.01971311,'2024-12-19T08:10:00.732999Z'),
             ('BTC-USD','sell',101500.9,0.01971311,'2024-12-19T08:10:00.732999Z'),
             ('BTC-USDT','sell',101500.2,0.00621176,'2024-12-19T08:10:00.732999Z'),
             ('BTC-USD','sell',101500.2,0.00621176,'2024-12-19T08:10:00.732999Z'),
             ('BTC-USDT','sell',101500.0,0.04697513,'2024-12-19T08:10:00.732999Z'),
             ('BTC-USD','sell',101500.0,0.04697513,'2024-12-19T08:10:00.732999Z'),
             ('BTC-USDT','sell',101500.0,0.02353103,'2024-12-19T08:10:00.733999Z'),
             ('BTC-USD','sell',101500.0,0.02353103,'2024-12-19T08:10:00.733999Z'),
             ('BTC-USDT','sell',101500.0,0.07167521,'2024-12-19T08:10:00.733999Z'),
             ('BTC-USD','sell',101500.0,0.07167521,'2024-12-19T08:10:00.733999Z'),
             ('DOGE-USDT','sell',0.36045,3400.0,'2024-12-19T08:10:00.733999Z'),
             ('DOGE-USD','sell',0.36045,3400.0,'2024-12-19T08:10:00.733999Z'),
             ('BTC-USDT','sell',101500.0,0.01922527,'2024-12-19T08:10:00.734999Z'),
             ('BTC-USD','sell',101500.0,0.01922527,'2024-12-19T08:10:00.734999Z'),
             ('BTC-USDT','sell',101499.9,4.8784E-4,'2024-12-19T08:10:00.734999Z'),
             ('BTC-USD','sell',101499.9,4.8784E-4,'2024-12-19T08:10:00.734999Z'),
             ('ETH-USDT','sell',3678.25,0.010916,'2024-12-19T08:10:00.736000Z'),
             ('ETH-USD','sell',3678.25,0.010916,'2024-12-19T08:10:00.736000Z'),
             ('DOGE-USDT','sell',0.36044,26.0,'2024-12-19T08:10:00.736999Z'),
             ('DOGE-USD','sell',0.36044,26.0,'2024-12-19T08:10:00.736999Z'),
             ('DOGE-USDT','sell',0.36044,0.050351,'2024-12-19T08:10:00.736999Z'),
             ('DOGE-USD','sell',0.36044,0.050351,'2024-12-19T08:10:00.736999Z'),
             ('ETH-USDC','sell',3676.0,0.255,'2024-12-19T08:10:00.743000Z'),
             ('ETH-USDC','sell',3675.99,0.230546,'2024-12-19T08:10:00.743000Z'),
             ('ETH-USDC','sell',3675.99,0.264415,'2024-12-19T08:10:00.743000Z'),
             ('ETH-USDC','sell',3675.95,0.221131,'2024-12-19T08:10:00.743000Z'),
             ('BTC-USDT','buy',101497.6,8.669E-5,'2024-12-19T08:10:00.744000Z'),
             ('BTC-USD','buy',101497.6,8.669E-5,'2024-12-19T08:10:00.744000Z'),
             ('ETH-USDC','sell',3675.95,0.064454,'2024-12-19T08:10:00.744999Z'),
             ('ETH-USDC','sell',3675.95,0.064454,'2024-12-19T08:10:00.746000Z'),
             ('ETH-USDT','sell',3678.0,0.2,'2024-12-19T08:10:00.759000Z'),
             ('ETH-USD','sell',3678.0,0.2,'2024-12-19T08:10:00.759000Z'),
             ('ETH-USDT','sell',3678.0,1.080001,'2024-12-19T08:10:00.772999Z'),
             ('ETH-USD','sell',3678.0,1.080001,'2024-12-19T08:10:00.772999Z'),
             ('ETH-USDT','buy',3678.01,0.006046,'2024-12-19T08:10:00.887000Z'),
             ('ETH-USD','buy',3678.01,0.006046,'2024-12-19T08:10:00.887000Z'),
             ('DOGE-USDT','sell',0.36041,13873.0,'2024-12-19T08:10:00.898000Z'),
             ('DOGE-USD','sell',0.36041,13873.0,'2024-12-19T08:10:00.898000Z'),
             ('SOL-USDT','sell',210.41,0.037636,'2024-12-19T08:10:00.903000Z'),
             ('SOL-USD','sell',210.41,0.037636,'2024-12-19T08:10:00.903000Z'),
             ('BTC-USDT','buy',101497.6,4.433E-5,'2024-12-19T08:10:00.926000Z'),
             ('BTC-USD','buy',101497.6,4.433E-5,'2024-12-19T08:10:00.926000Z'),
             ('BTC-USDT','sell',101497.5,1.2529056,'2024-12-19T08:10:00.932000Z'),
             ('BTC-USD','sell',101497.5,1.2529056,'2024-12-19T08:10:00.932000Z'),
             ('BTC-USDT','sell',101497.0,9.3655E-4,'2024-12-19T08:10:00.932000Z'),
             ('BTC-USD','sell',101497.0,9.3655E-4,'2024-12-19T08:10:00.932000Z'),
             ('ETH-USDC','sell',3675.95,0.204168,'2024-12-19T08:10:00.935000Z'),
             ('ETH-USDC','sell',3675.86,0.28142,'2024-12-19T08:10:00.935000Z'),
             ('ETH-USDC','sell',3675.86,0.32258,'2024-12-19T08:10:00.935000Z'),
             ('ETH-USDC','sell',3675.75,0.079,'2024-12-19T08:10:00.935000Z'),
             ('ETH-USDC','sell',3675.73,1.56E-4,'2024-12-19T08:10:00.935000Z'),
             ('ETH-USDC','sell',3675.72,0.083852,'2024-12-19T08:10:00.935000Z'),
             ('ETH-USDC','sell',3675.72,0.064412,'2024-12-19T08:10:00.936999Z'),
             ('ETH-USDC','sell',3675.72,0.064412,'2024-12-19T08:10:00.937999Z'),
             ('ETH-USDT','sell',3678.0,0.2,'2024-12-19T08:10:00.950000Z'),
             ('ETH-USD','sell',3678.0,0.2,'2024-12-19T08:10:00.950000Z');""";
    private static final String PIVOT_RACE_RESULT = """
            grp\tX\tY
            A\t10\t20
            B\t30\t40
            """;
    private static final String PIVOT_RACE_SQL = """
            SELECT * FROM data
            PIVOT (
                SUM(val)
                FOR cat IN (SELECT c FROM cats)
                GROUP BY grp
            ) ORDER BY grp""";
    private static final String SQL_HIJACK_DDL = "CREATE TABLE hijack (x INT)";
    private static final String SQL_HIJACK_SELECT = "SELECT 'HIJACK' other_statement FROM long_sequence(1)";
    // the PIVOT IN sub-query race hooks, inert until a test arms them, see setUpStatic()
    private static final AtomicReference<String> raceBorrowedCompilerSql = new AtomicReference<>();
    private static final AtomicInteger raceSchemaChangesLeft = new AtomicInteger();

    /**
     * Stages the race a PIVOT IN sub-query can lose. While {@code raceSchemaChangesLeft} is
     * positive, each open of a reader on {@code cats} at a known metadata version adds a column
     * to {@code cats} just before the open and decrements it, as a concurrent ALTER would just
     * before the compiler opens the reader. While
     * {@code raceBorrowedCompilerSql} is set, every compiler the engine hands out has compiled
     * that statement last, as a pooled compiler has after serving another connection.
     */
    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractCairoTest.engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            public TableReader getReader(TableToken tableToken, long metadataVersion, ResourcePoolSupervisor<TableReader> readerPoolSupervisor) {
                if (metadataVersion > -1
                        && raceSchemaChangesLeft.get() > 0
                        && Chars.equals(tableToken.getTableName(), "cats")) {
                    try (TableWriter writer = TestUtils.getWriter(this, "cats")) {
                        writer.addColumn("extra" + raceSchemaChangesLeft.decrementAndGet(), ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                    }
                }
                return super.getReader(tableToken, metadataVersion, readerPoolSupervisor);
            }

            @Override
            public SqlCompiler getSqlCompiler() {
                final SqlCompiler compiler = super.getSqlCompiler();
                final String sql = raceBorrowedCompilerSql.get();
                if (sql != null) {
                    try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(this)) {
                        final CompiledQuery cq = compiler.compile(sql, context);
                        if (cq.getType() == CompiledQuery.SELECT) {
                            Misc.free(cq.getRecordCursorFactory());
                        } else {
                            Misc.free(cq.getOperation());
                        }
                    } catch (Throwable th) {
                        compiler.close();
                        throw new AssertionError("could not compile the borrowed compiler's last statement", th);
                    }
                }
                return compiler;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @After
    public void tearDown() throws Exception {
        raceBorrowedCompilerSql.set(null);
        raceSchemaChangesLeft.set(0);
        super.tearDown();
    }

    @Test
    public void testPivotNonDirectSymbolMeasurePreservesStaticSymbolTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, grp SYMBOL, k SYMBOL, a SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-05-12T00:00:01.000000Z', 'g1', 'x', 'aa', 1),
                    ('2026-05-12T00:00:01.500000Z', 'g1', 'y', 'bb', 2),
                    ('2026-05-12T00:00:02.000000Z', 'g2', 'x', 'cc', 3)
                    """);
            // Non-direct PIVOT (mixing a symbol aggregate with a compound expression measure) routes through addPivotMeasureProjection
            // while preserving static SYMBOL on the GROUP BY key and verifying all intermediate OutputSchema staticness under PLAN_PARANOIA_MODE.
            String sql = """
                    SELECT * FROM (
                        t PIVOT (first(a) AS sym, sum(v) + 1 AS total FOR k IN ('x', 'y') GROUP BY grp)
                    ) ORDER BY grp
                    """;
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertTrue(factory.getMetadata().isSymbolTableStatic(0));
                Assert.assertFalse(factory.getMetadata().isSymbolTableStatic(1));
                Assert.assertFalse(factory.getMetadata().isSymbolTableStatic(3));
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tx_sym\tx_total\ty_sym\ty_total
                            g1\taa\t2\tbb\t3
                            g2\tcc\t4\t\tnull
                            """);
        });
    }

    @Test
    public void testBasicPivot() throws Exception {
        assertQuery("""
                SELECT *
                FROM cities
                PIVOT (
                    SUM(population)
                    FOR
                        year IN (2000, 2010, 2020)
                    GROUP BY country
                );
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation      | Table  | Workers |
                        ------------------------------------------
                        |  0 | Group By       |        |       1 |
                        |  1 | └─Group By     |        |       1 |
                        |* 2 |   └─Table Scan | cities |       1 |
                        ------------------------------------------
                        
                          0 - keys: [country]
                              values: [first_not_null(switch(year, 2000, SUM(population), null)) AS 2000, first_not_null(switch(year, 2010, SUM(population), null)) AS 2010, first_not_null(switch(year, 2020, SUM(population), null)) AS 2020]
                          1 - keys: [country, year]
                              values: [sum(population) AS SUM(population)]
                          2 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        GroupBy vectorized: false
                          keys: [country]
                          values: [first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year]))]
                            Async JIT Group By workers: 1
                              keys: [country,year]
                              values: [sum(population)]
                              filter: year in [2000,2010,2020]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cities
                        """)
                .returns("country\t2000\t2010\t2020\n", """
                        country\t2000\t2010\t2020
                        NL\t1005\t1065\t1158
                        US\t8579\t8783\t9510
                        """);
    }

    @Test
    public void testPivotAliasedAggregateProtectedColumnNames() throws Exception {
        // Regression: a pivot with an ALIASED aggregate builds a composite output column name
        // (value_aggregate). When the value is a protective-quoted operator token or dotted name,
        // the composite used to embed those quotes mid-name ("in"_s / "FNCL 2.5"_s), which
        // toColumnName could not strip, so the quotes leaked into result set metadata and broke
        // CREATE TABLE AS SELECT. The components are now stripped and the whole composite
        // re-protected, so the names surface clean.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'in', 10),
                        ('A', 'and', 20),
                        ('B', 'in', 30),
                        ('B', 'and', 40);
                    """);

            // operator-token values with an aliased aggregate -> clean in_s / and_s
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (SUM(val) AS s FOR cat IN ('in', 'and') GROUP BY grp)
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tin_s\tand_s
                            A\t10\t20
                            B\t30\t40
                            """);

            // the clean names make the pivot result a valid physical table
            execute("""
                    CREATE TABLE pivoted AS (
                        SELECT * FROM data
                        PIVOT (SUM(val) AS s FOR cat IN ('in', 'and') GROUP BY grp)
                    );
                    """);
            assertQuery("SELECT grp, in_s, and_s FROM pivoted ORDER BY grp")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tin_s\tand_s
                            A\t10\t20
                            B\t30\t40
                            """);

            // dotted values with an aliased aggregate -> clean FNCL 2.5_s (dot stays content, no leaked quotes)
            execute("CREATE TABLE sec (grp SYMBOL, cat STRING, val INT);");
            execute("""
                    INSERT INTO sec VALUES
                        ('A', 'FNCL 2.5', 10),
                        ('A', 'FNCL 3.0', 20),
                        ('B', 'FNCL 2.5', 30),
                        ('B', 'FNCL 3.0', 40);
                    """);
            assertQuery("""
                    SELECT * FROM sec
                    PIVOT (SUM(val) AS s FOR cat IN ('FNCL 2.5', 'FNCL 3.0') GROUP BY grp)
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tFNCL 2.5_s\tFNCL 3.0_s
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotBooleanMeasure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, g INT, b BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('a', 0, true, 1_000_000), ('b', 0, false, 2_000_000), ('a', 0, false, 3_000_000), ('b', 0, true, 4_000_000),
                        ('a', 1, false, 5_000_000), ('c', 1, true, 6_000_000), ('a', 1, true, 7_000_000)
                    """);
            // BOOLEAN has no NULL: an absent cell reads false, as a NULL BOOLEAN does elsewhere.
            assertQuery("SELECT * FROM t PIVOT (first(b) f, last(b) l FOR k IN ('a', 'b', 'c', 'd') GROUP BY g) ORDER BY g")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            g\ta_f\ta_l\tb_f\tb_l\tc_f\tc_l\td_f\td_l
                            0\ttrue\tfalse\tfalse\ttrue\tfalse\tfalse\tfalse\tfalse
                            1\tfalse\ttrue\tfalse\tfalse\ttrue\ttrue\tfalse\tfalse
                            """);
            assertQuery("SELECT * FROM t PIVOT (first(b) f, last(b) l FOR k IN ('a', 'b', 'c'))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_f\ta_l\tb_f\tb_l\tc_f\tc_l
                            true\ttrue\tfalse\ttrue\ttrue\ttrue
                            """);
            assertQuery("SELECT * FROM t PIVOT (last(b) FOR k IN ('a', 'b') g IN (0, 1))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_0\ta_1\tb_0\tb_1
                            false\ttrue\ttrue\tfalse
                            """);
            assertQuery("SELECT * FROM t PIVOT (bool_and(b) ba, bool_or(b) bo, count() > 1 cm FOR k IN ('a', 'c', 'd'))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_ba\ta_bo\ta_cm\tc_ba\tc_bo\tc_cm\td_ba\td_bo\td_cm
                            false\ttrue\ttrue\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse
                            """);
        });
    }

    @Test
    public void testPivotCastOfSubQueryFailsCleanly() throws Exception {
        // Regression: PIVOT names its IN values, FOR expressions, GROUP BY keys and aggregates
        // through ExpressionNode.toSink(), whose cast branch read the token of a sub-query operand,
        // which is null, and threw a NullPointerException. Each statement must fail with the
        // positioned function resolution error instead, as the same cast does outside PIVOT.
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);
            execute("CREATE VIEW v AS (SELECT * FROM cities)");
            drainWalAndViewQueues();

            if (isBatchEngine()) {
                assertQuery("SELECT * FROM cities PIVOT (SUM(population) FOR year IN ((SELECT max(year) FROM v)::INT) GROUP BY country)")
                        .noLeakCheck()
                        .fails(58, "scalar sub-query is not supported inside CAST");
                assertQuery("SELECT * FROM cities PIVOT (SUM(population) FOR year IN (CAST((SELECT max(year) FROM cities) AS INT)) GROUP BY country)")
                        .noLeakCheck()
                        .fails(63, "scalar sub-query is not supported inside CAST");
                assertQuery("SELECT * FROM cities PIVOT (SUM(population) FOR (SELECT 'NL')::VARCHAR IN ('NL') GROUP BY year)")
                        .noLeakCheck()
                        .fails(49, "scalar sub-query is not supported inside CAST");
                assertQuery("SELECT * FROM cities PIVOT (SUM(population) FOR year IN (2000) GROUP BY (SELECT 'NL')::VARCHAR)")
                        .noLeakCheck()
                        .fails(73, "scalar sub-query is not supported inside CAST");
                assertQuery("SELECT * FROM cities PIVOT (SUM((SELECT 1)::INT) FOR year IN (2000) GROUP BY country)")
                        .noLeakCheck()
                        .fails(33, "scalar sub-query is not supported inside CAST");
            } else {
                assertQuery("SELECT * FROM cities PIVOT (SUM(population) FOR year IN ((SELECT max(year) FROM v)::INT) GROUP BY country)")
                        .noLeakCheck()
                        .fails(82, "there is no matching function `cast` with the argument types: (CURSOR, INT)");
                assertQuery("SELECT * FROM cities PIVOT (SUM(population) FOR year IN (CAST((SELECT max(year) FROM cities) AS INT)) GROUP BY country)")
                        .noLeakCheck()
                        .fails(57, "there is no matching function `cast` with the argument types: (CURSOR, INT)");
                assertQuery("SELECT * FROM cities PIVOT (SUM(population) FOR (SELECT 'NL')::VARCHAR IN ('NL') GROUP BY year)")
                        .noLeakCheck()
                        .fails(61, "there is no matching function `cast` with the argument types: (CURSOR, VARCHAR)");
                assertQuery("SELECT * FROM cities PIVOT (SUM(population) FOR year IN (2000) GROUP BY (SELECT 'NL')::VARCHAR)")
                        .noLeakCheck()
                        .fails(85, "there is no matching function `cast` with the argument types: (CURSOR, VARCHAR)");
                assertQuery("SELECT * FROM cities PIVOT (SUM((SELECT 1)::INT) FOR year IN (2000) GROUP BY country)")
                        .noLeakCheck()
                        .fails(42, "there is no matching function `cast` with the argument types: (CURSOR, INT)");
            }
        });
    }

    @Test
    public void testPivotClausesAfterPivotSeeDeclaredVariables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp INT, cat SYMBOL, val INT)");
            execute("INSERT INTO data VALUES (1, 'in', 10), (1, 'out', 5), (2, 'in', 30), (2, 'out', 1), (3, 'in', 20), (3, 'out', 2)");
            final String pivot = "SELECT * FROM data PIVOT (SUM(val) AS s FOR cat IN ('in', 'out') GROUP BY grp) ";
            assertQuery("DECLARE @m := -1 " + pivot + "ORDER BY in_s * @m")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tin_s\tout_s
                            2\t30\t1
                            3\t20\t2
                            1\t10\t5
                            """);
            assertQuery("DECLARE @m := 2 " + pivot + "ORDER BY grp LIMIT @m")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tin_s\tout_s
                            1\t10\t5
                            2\t30\t1
                            """);
            final String large = """
                    grp\tin_s\tout_s
                    2\t30\t1
                    3\t20\t2
                    """;
            assertQuery("DECLARE @m := 10 " + pivot + "HAVING max(in_s) > @m ORDER BY grp")
                    .noLeakCheck()
                    .returns(large);
            assertQuery("DECLARE @m := (SELECT 10) " + pivot + "HAVING max(in_s) > @m ORDER BY grp")
                    .noLeakCheck()
                    .returns(large);
            assertQuery("DECLARE @m := 2 SELECT grp % @m k, sum(in_s) FROM data PIVOT (SUM(val) AS s FOR cat IN ('in', 'out') GROUP BY grp) GROUP BY grp % @m ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tsum
                            0\t30
                            1\t30
                            """);
            execute("CREATE VIEW v AS (DECLARE OVERRIDABLE @m := 10 " + pivot + "HAVING max(in_s) > @m)");
            assertQuery("SELECT * FROM v ORDER BY grp")
                    .noLeakCheck()
                    .returns(large);
            assertQuery("DECLARE @m := 20 SELECT * FROM v ORDER BY grp")
                    .noLeakCheck()
                    .returns("""
                            grp\tin_s\tout_s
                            2\t30\t1
                            """);
        });
    }

    @Test
    public void testPivotClausesDoNotSeeDeclaredVariables() throws Exception {
        // SqlParser.parsePivot() parses the FOR expressions, the IN lists and sub-queries and the
        // aggregates without the declarations in scope, and GROUP BY with those of the pivot model,
        // which holds none, so a declared variable inside the PIVOT clause stays an unknown column.
        // The pre-migration planner shares this: the parser is the only place that substitutes
        // declared variables.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat SYMBOL, val LONG)");
            execute("INSERT INTO data VALUES ('a', 1), ('b', 2), ('c', 3)");
            execute("CREATE TABLE cats (cat SYMBOL, n LONG)");
            execute("INSERT INTO cats VALUES ('a', 1), ('b', 2), ('c', 1)");

            final String[] queries = {
                    "DECLARE @y := 1 SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM cats WHERE n = @y))",
                    "DECLARE @y := 1 SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM cats WHERE cat IN (SELECT cat FROM cats WHERE n = @y)))",
                    "DECLARE @y := 'a' SELECT * FROM data PIVOT (SUM(val) FOR cat IN (@y, 'b'))",
                    "DECLARE @y := 'a' SELECT * FROM data PIVOT (SUM(val) FOR cat IN (@y AS x, 'b'))",
                    "DECLARE @y := 10 SELECT * FROM data PIVOT (SUM(val * @y) FOR cat IN ('a', 'b'))",
                    "DECLARE @y := '!' SELECT * FROM data PIVOT (SUM(val) FOR concat(cat, @y) IN ('a!', 'b!'))",
                    "DECLARE @y := 1 SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('a', 'b') GROUP BY val + @y)",
                    "SELECT * FROM (DECLARE @y := 1 SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM cats WHERE n = @y)))",
                    "WITH p AS (DECLARE @y := 1 SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM cats WHERE n = @y))) SELECT * FROM p",
                    "CREATE VIEW pv AS (DECLARE @y := 1 SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM cats WHERE n = @y)))",
                    "CREATE VIEW pv AS (DECLARE OVERRIDABLE @y := 1 SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM cats WHERE n = @y)))"
            };
            for (String sql : queries) {
                assertExceptionNoLeakCheck(sql, sql.lastIndexOf("@y"), "Invalid column: @y");
            }
            Assert.assertNull(engine.getTableTokenIfExists("pv"));
            // the parser substitutes a declared variable in the pivot's source, WHERE included
            final String reference = "SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM cats WHERE n = 1))";
            final String throughCte = "DECLARE @y := 1 WITH c AS (SELECT cat FROM cats WHERE n = @y) SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM c))";
            assertSqlCursors(reference, throughCte);
            assertQuery(throughCte)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tc
                            1\t3
                            """);
            final String throughWhere = "DECLARE @y := 'b' SELECT * FROM data WHERE cat <> @y PIVOT (SUM(val) FOR cat IN ('a', 'b', 'c'))";
            assertSqlCursors("SELECT * FROM data WHERE cat <> 'b' PIVOT (SUM(val) FOR cat IN ('a', 'b', 'c'))", throughWhere);
            assertQuery(throughWhere)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb\tc
                            1\tnull\t3
                            """);
        });
    }

    @Test
    public void testPivotConstantArgumentAggregate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING)");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'x'),
                        ('A', 'x'),
                        ('B', 'x'),
                        ('B', 'y')
                    """);

            assertQuery("SELECT * FROM data PIVOT (bit_xor(5) AS b, bool_or(false) AS o FOR cat IN ('x', 'y') GROUP BY grp) ORDER BY grp")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tx_b\tx_o\ty_b\ty_o
                            A\t0\tfalse\tnull\tfalse
                            B\t5\tfalse\t5\tfalse
                            """);
        });
    }

    @Test
    public void testPivotDefaultNamingRules() throws Exception {
        assertQuery("""
                trades PIVOT (
                first(price),
                first(price)
                FOR symbol IN ('BTC-USD')
                GROUP BY side
                ) order by side;""")
                .ddl(ddlTrades)
                .mutateWith(dmlTrades)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Sort             |        |       1 |
                        |  1 | └─Group By       |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | trades |       1 |
                        --------------------------------------------
                        
                          0 - keys: [side]
                          1 - keys: [side]
                              values: [first_not_null(switch(symbol, 'BTC-USD', first(price), NaN)) AS BTC-USD_first(price), first_not_null(switch(symbol, 'BTC-USD', first(price), NaN)) AS BTC-USD_first(price)_2]
                          2 - keys: [side, symbol]
                              values: [first(price) AS first(price)]
                          3 - filter: symbol IN ('BTC-USD')
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [side]
                            GroupBy vectorized: false
                              keys: [side]
                              values: [first_not_null(case([first(price),NaN,symbol,switch(symbol,'BTC-USD',first(price),NaN)])),first_not_null(case([first(price)_2,NaN,symbol,switch(symbol,'BTC-USD',first(price)_2,NaN)]))]
                                SelectedRecord
                                    Async JIT Group By workers: 1
                                      keys: [side,symbol]
                                      values: [first(price)]
                                      filter: symbol in [BTC-USD]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                        """)
                .returns("side\tBTC-USD_first(price)\tBTC-USD_first(price)_2\n", """
                        side\tBTC-USD_first(price)\tBTC-USD_first(price)_2
                        buy\t101502.2\t101502.2
                        sell\t101502.1\t101502.1
                        """);
    }

    @Test
    public void testPivotDefaultNamingRules2() throws Exception {
        assertQuery("""
                trades PIVOT (
                first(price),
                first(amount)
                FOR symbol IN ('BTC-USD')
                GROUP BY side
                ) order by side;""")
                .ddl(ddlTrades)
                .mutateWith(dmlTrades)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Sort             |        |       1 |
                        |  1 | └─Group By       |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | trades |       1 |
                        --------------------------------------------
                        
                          0 - keys: [side]
                          1 - keys: [side]
                              values: [first_not_null(switch(symbol, 'BTC-USD', first(price), NaN)) AS BTC-USD_first(price), first_not_null(switch(symbol, 'BTC-USD', first(amount), NaN)) AS BTC-USD_first(amount)]
                          2 - keys: [side, symbol]
                              values: [first(price) AS first(price), first(amount) AS first(amount)]
                          3 - filter: symbol IN ('BTC-USD')
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [side]
                            GroupBy vectorized: false
                              keys: [side]
                              values: [first_not_null(case([first(price),NaN,symbol,switch(symbol,'BTC-USD',first(price),NaN)])),first_not_null(case([first(amount),NaN,symbol,switch(symbol,'BTC-USD',first(amount),NaN)]))]
                                Async JIT Group By workers: 1
                                  keys: [side,symbol]
                                  values: [first(price),first(amount)]
                                  filter: symbol in [BTC-USD]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                        """)
                .returns("side\tBTC-USD_first(price)\tBTC-USD_first(amount)\n", """
                        side\tBTC-USD_first(price)\tBTC-USD_first(amount)
                        buy\t101502.2\t5.775E-5
                        sell\t101502.1\t1.4443E-4
                        """);
    }

    @Test
    public void testPivotDottedValueTruncatedToOperatorTokenDedups() throws Exception {
        // Regression (createExprColumnAlias quote-path dedup gap): at a small generated-alias max size,
        // a dotted pivot value ('in .x') truncates past its dot and its residual 'in ' trims back to the
        // operator token 'in', colliding on the display name with a sibling value 'in'. The dedup must
        // key on the trimmed content and yield distinct, quote-free column names; before the fix the
        // second column surfaced as a second bare 'in', so the projection metadata build threw
        // "Duplicate column [name=in]" and the (otherwise valid) PIVOT failed to compile.
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_GENERATED_MAX_SIZE, 6);
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'in', 10),
                        ('A', 'in .x', 20),
                        ('B', 'in', 30),
                        ('B', 'in .x', 40);
                    """);
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (SUM(val) FOR cat IN ('in', 'in .x') GROUP BY grp)
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	in	i_2
                            A	10	20
                            B	30	40
                            """);
        });
    }

    @Test
    public void testPivotDottedValueWithTrailingSpace() throws Exception {
        // A dotted pivot value with a trailing space ('FNCL 2.5 ') surfaces a clean column name with
        // no bare trailing space (an interop hazard over PG / HTTP / CSV) and dedups against the
        // space-free variant (FNCL 2.5 / FNCL 2.5_2), matching the operator-token trailing-space
        // behavior rather than two columns differing only by a space.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'FNCL 2.5', 10),
                        ('A', 'FNCL 2.5 ', 20),
                        ('B', 'FNCL 2.5', 30),
                        ('B', 'FNCL 2.5 ', 40);
                    """);
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (SUM(val) FOR cat IN ('FNCL 2.5', 'FNCL 2.5 ') GROUP BY grp)
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tFNCL 2.5\tFNCL 2.5_2
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotDuplicateOperatorTokenValuesThroughJoin() throws Exception {
        // Two pivots produce operator-token columns ('in') that collide in the outer wildcard.
        // The dedup must yield clean, quote-free names (in / in1) and the join must compile
        // (regression: the composed reference t2."in" threw "wtf? t2.\"in\"" / Invalid column).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("INSERT INTO data VALUES ('A', 'in', 10), ('B', 'in', 30);");
            assertQuery("""
                    SELECT * FROM
                      (SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('in') GROUP BY grp)) t1
                      CROSS JOIN
                      (SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('in') GROUP BY grp)) t2
                    ORDER BY grp, grp1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	in	grp1	in1
                            A	10	A	10
                            A	10	B	30
                            B	30	A	10
                            B	30	B	30
                            """);
        });
    }

    @Test(timeout = 30000)
    public void testPivotEmptyValue() throws Exception {
        // An empty-string pivot value has no content to build an alias from; it must terminate
        // with a "column" placeholder instead of spinning the compiler forever (regression for
        // the PIVOT IN ('') hang / NegativeArraySizeException).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("INSERT INTO data VALUES ('A', '', 10), ('B', '', 30);");
            assertQuery("""
                    SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('') GROUP BY grp) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	column
                            A	10
                            B	30
                            """);
        });
    }

    @Test
    public void testPivotForUuidColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (u UUID, val LONG)");
            execute("""
                    INSERT INTO data VALUES
                        ('11111111-1111-1111-1111-111111111111', 1),
                        ('22222222-2222-2222-2222-222222222222', 2),
                        ('11111111-1111-1111-1111-111111111111', 5),
                        (NULL, 4)
                    """);
            execute("CREATE TABLE ids (u UUID)");
            execute("INSERT INTO ids VALUES ('11111111-1111-1111-1111-111111111111'), ('33333333-3333-3333-3333-333333333333')");

            final String literal = "SELECT * FROM data PIVOT (SUM(val) FOR u IN ('11111111-1111-1111-1111-111111111111', '33333333-3333-3333-3333-333333333333'))";
            final String subquery = "SELECT * FROM data PIVOT (SUM(val) FOR u IN (SELECT u FROM ids))";
            final String expected = """
                    11111111-1111-1111-1111-111111111111\t33333333-3333-3333-3333-333333333333
                    6\tnull
                    """;
            assertSqlCursors(literal, subquery);
            assertQuery(literal)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery(subquery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testPivotHaving() throws Exception {
        // HAVING after PIVOT filters the groups of an aggregation over the pivoted rows, as GROUP BY there groups them
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat SYMBOL, val INT)");
            execute("INSERT INTO data VALUES ('A', 'in', 10), ('A', 'and', 20), ('B', 'in', 30), ('B', 'and', 40)");
            assertQuery("SELECT * FROM data PIVOT (SUM(val) AS s FOR cat IN ('in', 'and') GROUP BY grp) HAVING max(in_s) > 10")
                    .noLeakCheck()
                    .returns("""
                            grp\tin_s\tand_s
                            B\t30\t40
                            """);
            assertQuery("SELECT * FROM data PIVOT (SUM(val) AS s FOR cat IN ('in', 'and') GROUP BY grp) GROUP BY grp, in_s, and_s HAVING sum(and_s) < 30")
                    .noLeakCheck()
                    .returns("""
                            grp\tin_s\tand_s
                            A\t10\t20
                            """);
            // the clauses after PIVOT read its output under the alias of the PIVOT
            final String aliased = "SELECT p.grp, max(p.in_s) m FROM data PIVOT (SUM(val) AS s FOR cat IN ('in', 'and') GROUP BY grp) p ";
            assertQuery(aliased + "HAVING max(p.in_s) > 10")
                    .noLeakCheck()
                    .returns("""
                            grp\tm
                            B\t30
                            """);
            assertQuery(aliased + "GROUP BY p.grp HAVING max(p.in_s) < 30")
                    .noLeakCheck()
                    .returns("""
                            grp\tm
                            A\t10
                            """);
            assertQuery(aliased + "GROUP BY p.grp ORDER BY p.grp")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tm
                            A\t10
                            B\t30
                            """);
            assertQuery(aliased + "HAVING max(data.in_s) > 10")
                    .noLeakCheck()
                    .fails(111, "Invalid table name or alias");
            assertQuery("SELECT * FROM data PIVOT (SUM(val) AS s FOR cat IN ('in', 'and') GROUP BY grp) HAVING val > 0")
                    .noLeakCheck()
                    .fails(79, "HAVING requires GROUP BY, SAMPLE BY or an aggregate function");
        });
    }

    @Test
    public void testPivotImplicitGroupBy() throws Exception {
        assertQuery("""
                SELECT *
                FROM cities
                PIVOT (
                    SUM(population)
                    FOR
                        year IN (2000, 2010, 2020)
                );
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .noRandomAccess()
                .expectSize()
                .withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation      | Table  | Workers |
                        ------------------------------------------
                        |  0 | Group By       |        |       1 |
                        |  1 | └─Group By     |        |       1 |
                        |* 2 |   └─Table Scan | cities |       1 |
                        ------------------------------------------
                        
                          0 - values: [first_not_null(switch(year, 2000, SUM(population), null)) AS 2000, first_not_null(switch(year, 2010, SUM(population), null)) AS 2010, first_not_null(switch(year, 2020, SUM(population), null)) AS 2020]
                          1 - keys: [year]
                              values: [sum(population) AS SUM(population)]
                          2 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        GroupBy vectorized: false
                          values: [first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year]))]
                            Async JIT Group By workers: 1
                              keys: [year]
                              values: [sum(population)]
                              filter: year in [2000,2010,2020]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cities
                        """)
                .returns("""
                        2000\t2010\t2020
                        null\tnull\tnull
                        """, """
                        2000\t2010\t2020
                        9584\t9848\t10668
                        """);
    }

    @Test
    public void testPivotImplicitGroupByWithAlias() throws Exception {
        assertQuery("""
                SELECT *
                FROM cities
                PIVOT (
                    SUM(population) as sum
                    FOR
                        year IN (2000, 2010, 2020)
                );
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .noRandomAccess()
                .expectSize()
                .withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation      | Table  | Workers |
                        ------------------------------------------
                        |  0 | Group By       |        |       1 |
                        |  1 | └─Group By     |        |       1 |
                        |* 2 |   └─Table Scan | cities |       1 |
                        ------------------------------------------
                        
                          0 - values: [first_not_null(switch(year, 2000, sum, null)) AS 2000_sum, first_not_null(switch(year, 2010, sum, null)) AS 2010_sum, first_not_null(switch(year, 2020, sum, null)) AS 2020_sum]
                          1 - keys: [year]
                              values: [sum(population)]
                          2 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        GroupBy vectorized: false
                          values: [first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year]))]
                            Async JIT Group By workers: 1
                              keys: [year]
                              values: [sum(population)]
                              filter: year in [2000,2010,2020]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cities
                        """)
                .returns("""
                        2000_sum\t2010_sum\t2020_sum
                        null\tnull\tnull
                        """, """
                        2000_sum\t2010_sum\t2020_sum
                        9584\t9848\t10668
                        """);
    }

    @Test
    public void testPivotImplicitGroupByWithAliasNoAs() throws Exception {
        assertQuery("""
                SELECT *
                FROM cities
                PIVOT (
                    SUM(population) sum
                    FOR
                        year IN (2000, 2010, 2020)
                );
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .noRandomAccess()
                .expectSize()
                .withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation      | Table  | Workers |
                        ------------------------------------------
                        |  0 | Group By       |        |       1 |
                        |  1 | └─Group By     |        |       1 |
                        |* 2 |   └─Table Scan | cities |       1 |
                        ------------------------------------------
                        
                          0 - values: [first_not_null(switch(year, 2000, sum, null)) AS 2000_sum, first_not_null(switch(year, 2010, sum, null)) AS 2010_sum, first_not_null(switch(year, 2020, sum, null)) AS 2020_sum]
                          1 - keys: [year]
                              values: [sum(population)]
                          2 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        GroupBy vectorized: false
                          values: [first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year]))]
                            Async JIT Group By workers: 1
                              keys: [year]
                              values: [sum(population)]
                              filter: year in [2000,2010,2020]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cities
                        """)
                .returns("""
                        2000_sum\t2010_sum\t2020_sum
                        null\tnull\tnull
                        """, """
                        2000_sum\t2010_sum\t2020_sum
                        9584\t9848\t10668
                        """);
    }

    @Test
    public void testPivotImplicitGroupByWithOrderBy() throws Exception {
        assertQuery("""
                SELECT *
                FROM cities
                PIVOT (
                    SUM(population)
                    FOR
                        year IN (2000, 2010, 2020)
                ) ORDER BY "2000";
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .noRandomAccess()
                .withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation      | Table  | Workers |
                        ------------------------------------------
                        |  0 | Group By       |        |       1 |
                        |  1 | └─Group By     |        |       1 |
                        |* 2 |   └─Table Scan | cities |       1 |
                        ------------------------------------------
                        
                          0 - values: [first_not_null(switch(year, 2000, SUM(population), null)) AS 2000, first_not_null(switch(year, 2010, SUM(population), null)) AS 2010, first_not_null(switch(year, 2020, SUM(population), null)) AS 2020]
                          1 - keys: [year]
                              values: [sum(population) AS SUM(population)]
                          2 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        GroupBy vectorized: false
                          values: [first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year]))]
                            Async JIT Group By workers: 1
                              keys: [year]
                              values: [sum(population)]
                              filter: year in [2000,2010,2020]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cities
                        """)
                .returns("""
                        2000\t2010\t2020
                        null\tnull\tnull
                        """, """
                        2000\t2010\t2020
                        9584\t9848\t10668
                        """);
    }

    @Test
    public void testPivotInSubqueryFilteredBySymbolInSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat SYMBOL, val LONG)");
            execute("INSERT INTO data VALUES ('a', 1), ('b', 2), ('c', 3), (NULL, 4)");
            execute("CREATE TABLE cats (cat SYMBOL)");
            execute("INSERT INTO cats VALUES ('a'), ('b'), ('c')");
            execute("CREATE TABLE picks (cat SYMBOL)");
            execute("INSERT INTO picks VALUES ('c'), ('a'), ('z')");

            final String in = "SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM cats WHERE cat IN (SELECT cat FROM picks)))";
            assertSqlCursors("SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('a', 'c'))", in);
            assertQuery(in)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tc
                            1\t3
                            """);
            final String notIn = "SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM cats WHERE cat NOT IN (SELECT cat FROM picks)))";
            assertSqlCursors("SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('b'))", notIn);
            assertQuery(notIn)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            b
                            2
                            """);

            execute("CREATE VIEW pv AS (" + in + ")");
            assertQuery("SELECT * FROM pv")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tc
                            1\t3
                            """);
        });
    }

    @Test
    public void testPivotInSubqueryRejectsVarcharInSubquery() throws Exception {
        // Only a SYMBOL key compares with a sub-query (in(KC)); the STRING and VARCHAR overloads
        // take a constant list, as before the migration (InVarcharTest#testNonConstExpression).
        // A cast of the key to SYMBOL compares with the sub-query.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val LONG)");
            execute("INSERT INTO data VALUES ('a', 1), ('b', 2), ('c', 3)");
            execute("CREATE TABLE cats (cat VARCHAR, s STRING)");
            execute("INSERT INTO cats VALUES ('a', 'a'), ('b', 'b'), ('c', 'c')");
            execute("CREATE TABLE picks (cat VARCHAR, s STRING)");
            execute("INSERT INTO picks VALUES ('c', 'c'), ('a', 'a'), ('z', 'z')");

            for (String key : new String[]{"cat", "s"}) {
                final String query = "SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM cats WHERE " + key + " IN (SELECT " + key + " FROM picks)))";
                final String view = "CREATE VIEW pv AS (" + query + ")";
                if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                    // BATCH lowers VARCHAR/STRING IN (SELECT ...) subqueries natively via Hash Semi Join, unlike LEGACY which rejects non-SYMBOL IN subqueries.
                    assertQuery(query)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    a\tc
                                    1\t3
                                    """);
                    execute(view);
                    try {
                        assertQuery("SELECT * FROM pv")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("""
                                        a\tc
                                        1\t3
                                        """);
                    } finally {
                        execute("DROP VIEW pv");
                    }
                } else {
                    assertExceptionNoLeakCheck(query, query.lastIndexOf("SELECT"), "constant expected");
                    assertExceptionNoLeakCheck(view, view.lastIndexOf("SELECT"), "constant expected");
                    Assert.assertNull(engine.getTableTokenIfExists("pv"));
                }

                final String cast = "SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM cats WHERE " + key + "::SYMBOL IN (SELECT " + key + " FROM picks)))";
                assertSqlCursors("SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('a', 'c'))", cast);
                assertQuery(cast)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                a\tc
                                1\t3
                                """);
            }
        });
    }

    @Test
    public void testPivotInUnion() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        SUM(population)
                        FOR year IN (2000, 2010)
                        GROUP BY country
                    )
                    UNION ALL
                    SELECT * FROM cities
                    PIVOT (
                        SUM(population)
                        FOR year IN (2000, 2010)
                        GROUP BY country
                    )
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            country\t2000\t2010
                            NL\t1005\t1065
                            US\t8579\t8783
                            NL\t1005\t1065
                            US\t8579\t8783
                            """);
        });
    }

    @Test
    public void testPivotLong256Measures() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (grp SYMBOL, k SYMBOL, l LONG256, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('A', 'a', 0x8000000000000000000000000000000000000000000000000000000000000001, 1_000_000),
                        ('A', 'a', 0x02, 2_000_000),
                        ('A', 'b', NULL, 3_000_000),
                        ('B', 'b', 0x018000000000000000, 4_000_000),
                        ('B', 'c', 0x03, 5_000_000)
                    """);
            assertQuery("SELECT * FROM t PIVOT (sum(l) s, first(l) f, last(l) la FOR k IN ('a', 'b') GROUP BY grp) ORDER BY grp")
                    .expectSize()
                    .returns("""
                            grp\ta_s\ta_f\ta_la\tb_s\tb_f\tb_la
                            A\t0x8000000000000000000000000000000000000000000000000000000000000003\t0x8000000000000000000000000000000000000000000000000000000000000001\t0x02\t\t\t
                            B\t\t\t\t0x018000000000000000\t0x018000000000000000\t0x018000000000000000
                            """);
            assertQuery("""
                    SELECT * FROM t
                    PIVOT (
                        sum(l) s, first(l) f, last(l) la
                        FOR k IN ('a', 'b')
                            grp IN ('A', 'B')
                    )
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_A_s\ta_A_f\ta_A_la\ta_B_s\ta_B_f\ta_B_la\tb_A_s\tb_A_f\tb_A_la\tb_B_s\tb_B_f\tb_B_la
                            0x8000000000000000000000000000000000000000000000000000000000000003\t0x8000000000000000000000000000000000000000000000000000000000000001\t0x02\t\t\t\t\t\t\t0x018000000000000000\t0x018000000000000000\t0x018000000000000000
                            """);
        });
    }

    @Test
    public void testPivotMaxProducedColumnsExceededByForCombinations() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_PIVOT_MAX_PRODUCED_COLUMNS, 5);
            execute(ddlMonthlySales);
            assertQuery("""
                    SELECT * FROM monthly_sales
                    PIVOT (
                        SUM(amount)
                        FOR month IN ('JAN', 'FEB', 'MAR', 'APR')
                          empid IN (1, 2)
                    )
                    """)
                    .fails(104, "PIVOT produces too many columns: 8, limit is 5");
        });
    }

    @Test
    public void testPivotMaxProducedColumnsExceededByTotalColumnCount() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_PIVOT_MAX_PRODUCED_COLUMNS, 10);
            execute(ddlMonthlySales);
            assertQuery("""
                    SELECT * FROM monthly_sales
                    PIVOT (
                        SUM(amount),
                        AVG(amount),
                        COUNT(amount)
                        FOR month IN ('JAN', 'FEB', 'MAR', 'APR')
                        GROUP BY empid
                    )
                    """)
                    .fails(28, "PIVOT produces too many columns: 12, limit is 10");
        });
    }

    @Test
    public void testPivotInSubqueryChecksCircuitBreakerPerRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (cat SYMBOL, v LONG)");
            execute("INSERT INTO t VALUES ('a', 1), ('b', 2)");
            execute("CREATE TABLE cats AS (SELECT 'a'::SYMBOL c FROM long_sequence(1_000))");
            final String query = "SELECT * FROM t PIVOT (sum(v) FOR cat IN (SELECT c FROM cats))";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            final TripAtCheckCircuitBreaker tripping = new TripAtCheckCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, 500);
            try {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                try (RecordCursorFactory ignore = select(query)) {
                    Assert.assertTrue("checks: " + counting.getCheckCount(), counting.getCheckCount() >= 1_000);
                }
                ((SqlExecutionContextImpl) sqlExecutionContext).with(tripping);
                try (RecordCursorFactory ignore = select(query)) {
                    Assert.fail("the PIVOT compiled past the tripped circuit breaker");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                    Assert.assertEquals(500, tripping.getCheckCount());
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a
                            1
                            """);
        });
    }

    @Test
    public void testPivotInSubqueryStoresEachDistinctValueOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (cat VARCHAR, v LONG)");
            execute("INSERT INTO t VALUES (rpad('a', 1_000, 'x'), 1), ('b', 2)");
            final String query = "SELECT * FROM t PIVOT (sum(v) FOR cat IN (SELECT rpad('a', 1_000, 'x') FROM long_sequence(2_000)))";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final CompiledQuery cq = compiler.compile(query, sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    Assert.assertEquals(1, factory.getMetadata().getColumnCount());
                    Assert.assertTrue("capacity: " + compiler.getCharacterStoreCapacity(), compiler.getCharacterStoreCapacity() < 100 * 1_000);
                } finally {
                    cq.closeAllButSelect();
                }
            }
        });
    }

    @Test
    public void testPivotMaxProducedColumnsExceededByForCombinationsBeyondInt() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_PIVOT_MAX_PRODUCED_COLUMNS, Integer.MAX_VALUE);
            execute("CREATE TABLE t (a LONG, b LONG, c LONG, v LONG)");
            execute("INSERT INTO t VALUES (1, 1, 1, 10)");
            final StringBuilder query = new StringBuilder(
                    "SELECT * FROM t PIVOT (sum(v) FOR a IN (SELECT x FROM long_sequence(2_048)) b IN (SELECT x FROM long_sequence(1_024)) c IN (1"
            );
            for (int i = 2; i <= 1_024; i++) {
                query.append(", ").append(i);
            }
            query.append("))");
            assertQuery(query.toString())
                    .fails(query.indexOf(" c IN") + 1, "PIVOT produces too many columns: 2147483648, limit is 2147483647");
        });
    }

    @Test
    public void testPivotMaxProducedColumnsExceededByTotalColumnCountBeyondInt() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_PIVOT_MAX_PRODUCED_COLUMNS, Integer.MAX_VALUE);
            execute("CREATE TABLE t (a LONG, b LONG, v LONG)");
            execute("INSERT INTO t VALUES (1, 1, 10)");
            assertQuery("SELECT * FROM t PIVOT (sum(v), count(v) FOR a IN (SELECT x FROM long_sequence(32_768)) b IN (SELECT x FROM long_sequence(32_768)))")
                    .fails(16, "PIVOT produces too many columns: 2147483648, limit is 2147483647");
        });
    }

    @Test
    public void testPivotMeasureAliasDuplicatesColumn() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinTables();
            final String forName = "SELECT * FROM q PIVOT (sum(px) sym, count() c FOR sym IN ('a', 'b'))";
            assertExceptionNoLeakCheck(forName, forName.indexOf("sym,"), "Duplicate column [name=sym]");
            final String measureName = "SELECT * FROM q PIVOT (sum(px) x, count() x FOR sym IN ('a', 'b'))";
            assertExceptionNoLeakCheck(measureName, measureName.indexOf("x FOR"), "Duplicate column [name=x]");
            final String groupName = "SELECT * FROM t PIVOT (sum(v) ts FOR s IN ('a', 'b') GROUP BY ts)";
            assertExceptionNoLeakCheck(groupName, groupName.indexOf("ts FOR"), "Duplicate column [name=ts]");
        });
    }

    @Test
    public void testPivotMultiForProtectedColumnNames() throws Exception {
        // Regression: a multi-FOR pivot concatenates one value alias per FOR column (value1_value2).
        // Protective-quoted operator-token values used to embed their quotes mid-name ("in"_"and");
        // the components are now stripped so the composite surfaces clean (in_and).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, c1 STRING, c2 STRING, val INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'in', 'and', 10),
                        ('B', 'in', 'and', 30);
                    """);
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR c1 IN ('in')
                            c2 IN ('and')
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tin_and
                            A\t10
                            B\t30
                            """);
        });
    }

    @Test
    public void testPivotNamedWindow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, 1_000_000), ('b', 2, 2_000_000), ('a', 3, 3_000_000), ('b', 4, 4_000_000), ('a', 5, 5_000_000)");
            assertQuery("""
                    SELECT * FROM t PIVOT (SUM(sum(v) OVER w) FOR s IN ('a', 'b'))
                    WINDOW w AS (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb
                            15.0\t10.0
                            """);

            // the PIVOT reads the window past the GROUP BY and HAVING after it. The sums of each row and the one before
            // it are 1, 3, 5, 7 and 9.
            final String perSymbol = "SELECT s, max(m) x FROM t PIVOT (SUM(sum(v) OVER w) FOR v % 2 IN (0 AS e, 1 AS m) GROUP BY s) ";
            final String window = " WINDOW w AS (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)";
            assertQuery(perSymbol + "GROUP BY s" + window + " ORDER BY s")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tx
                            a\t15.0
                            b\tnull
                            """);
            assertQuery(perSymbol + "HAVING max(m) > 10" + window)
                    .noLeakCheck()
                    .returns("""
                            s\tx
                            a\t15.0
                            """);
            // a sub-query does not read the windows of the query around it
            assertQuery("SELECT * FROM (t PIVOT (SUM(sum(v) OVER w) FOR s IN ('a', 'b')))" + window)
                    .noLeakCheck()
                    .fails(40, "window 'w' is not defined");
            assertQuery("SELECT * FROM (SELECT * FROM t PIVOT (SUM(sum(v) OVER w) FOR s IN ('a', 'b')) HAVING max(a) > 0)" + window)
                    .noLeakCheck()
                    .fails(54, "window 'w' is not defined");
        });
    }

    @Test
    public void testPivotNarrowIntegerMeasure() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT CASE WHEN x % 3 = 0 THEN 'a' WHEN x % 3 = 1 THEN 'b' ELSE 'c' END k, x % 4 g,
                            (x - 1)::BYTE b, (x * -100)::SHORT sh
                        FROM long_sequence(24)
                    )""");
            assertQuery("SELECT * FROM t PIVOT (first(b) fb, last(sh) ls FOR k IN ('a', 'b', 'c', 'd') GROUP BY g) ORDER BY g")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            g\ta_fb\ta_ls\tb_fb\tb_ls\tc_fb\tc_ls\td_fb\td_ls
                            0\t11\t-2400\t3\t-1600\t7\t-2000\tnull\tnull
                            1\t8\t-2100\t0\t-1300\t4\t-1700\tnull\tnull
                            2\t5\t-1800\t9\t-2200\t1\t-1400\tnull\tnull
                            3\t2\t-1500\t6\t-1900\t10\t-2300\tnull\tnull
                            """);
            assertQuery("SELECT * FROM t PIVOT (first(b) FOR k IN ('a', 'b') g IN (0, 1))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_0\ta_1\tb_0\tb_1
                            11\t8\t3\t0
                            """);
        });
    }

    @Test
    public void testPivotNestedPivot() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            assertQuery("""
                    SELECT * FROM (
                        SELECT * FROM cities
                        PIVOT (
                            SUM(population)
                            FOR year IN (2000, 2010, 2020)
                            GROUP BY country
                        )
                    ) PIVOT (
                        SUM("2000" + "2010" + "2020")
                        FOR country IN ('NL', 'US')
                        GROUP BY country
                    ) order by country
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            country	NL	US
                            NL	3228	null
                            US	null	26872
                            """);
        });
    }

    @Test
    public void testPivotNestedInSubqueryInListOfSubquery() throws Exception {
        // the PIVOT nested in the IN subquery ends before the PIVOT around it, which a sub-query holds and ALTER VIEW
        // parses as one, and which still reads its own closing bracket
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final String pivot = "SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT 'a' FROM (SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('b')))))";
            assertQuery("SELECT * FROM (" + pivot + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a
                            42
                            """);
            execute("CREATE VIEW pv AS (SELECT 1 x FROM long_sequence(1))");
            execute("ALTER VIEW pv AS " + pivot);
            assertViewSql("pv", pivot);
        });
    }

    @Test
    public void testPivotOHLC() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlTrades);
            execute(dmlTrades);
            drainWalQueue();

            String pivotQuery = """
                    trades PIVOT (
                    first(price) as open,
                    max(price) as high,
                    min(price) as low,
                    last(price) as close
                    FOR symbol IN ('BTC-USD')
                    GROUP BY side
                    ) order by side;""";

            String result = """
                    side\tBTC-USD_open\tBTC-USD_high\tBTC-USD_low\tBTC-USD_close
                    buy\t101502.2\t101502.2\t101497.6\t101497.6
                    sell\t101502.1\t101502.1\t101497.0\t101497.0
                    """;

            assertQuery(pivotQuery)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation        | Table  | Workers |
                            --------------------------------------------
                            |  0 | Sort             |        |       1 |
                            |  1 | └─Group By       |        |       1 |
                            |  2 |   └─Group By     |        |       1 |
                            |* 3 |     └─Table Scan | trades |       1 |
                            --------------------------------------------
                            
                              0 - keys: [side]
                              1 - keys: [side]
                                  values: [first_not_null(switch(symbol, 'BTC-USD', open, NaN)) AS BTC-USD_open, first_not_null(switch(symbol, 'BTC-USD', high, NaN)) AS BTC-USD_high, first_not_null(switch(symbol, 'BTC-USD', low, NaN)) AS BTC-USD_low, first_not_null(switch(symbol, 'BTC-USD', close, NaN)) AS BTC-USD_close]
                              2 - keys: [side, symbol]
                                  values: [first(price) AS open, max(price) AS high, min(price) AS low, last(price) AS close]
                              3 - filter: symbol IN ('BTC-USD')
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [side]
                                GroupBy vectorized: false
                                  keys: [side]
                                  values: [first_not_null(case([open,NaN,symbol,switch(symbol,'BTC-USD',open,NaN)])),first_not_null(case([high,NaN,symbol,switch(symbol,'BTC-USD',high,NaN)])),first_not_null(case([low,NaN,symbol,switch(symbol,'BTC-USD',low,NaN)])),first_not_null(case([close,NaN,symbol,switch(symbol,'BTC-USD',close,NaN)]))]
                                    Async JIT Group By workers: 1
                                      keys: [side,symbol]
                                      values: [first(price),max(price),min(price),last(price)]
                                      filter: symbol in [BTC-USD]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                            """)
                    .returns(result);
        });
    }

    @Test
    public void testPivotOperatorTokenColumnCollidesWithSiblingColumn() throws Exception {
        // An operator-token pivot column ('in') surfaces bare as `in` via toColumnName, so a SELECT *
        // that pairs it with a same-named sibling column must deduplicate on the DISPLAY name, not the
        // raw compiler alias: the dedup used to key on the quote-protected "in", missing the collision
        // with a bare in, so the projection metadata build threw "duplicate column [name=in]"
        // (regression). Both representation orders are covered.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("INSERT INTO data VALUES ('A', 'in', 10), ('B', 'in', 30);");

            // bare column `in` beside a protective-quoted "in" pivot column -> in / in1
            execute("CREATE TABLE t1 (\"in\" INT);");
            execute("INSERT INTO t1 VALUES (99);");
            assertQuery("""
                    SELECT * FROM t1
                      CROSS JOIN (SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('in') GROUP BY grp)) p
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            in	grp	in1
                            99	A	10
                            99	B	30
                            """);

            // protective-quoted "in" pivot column beside a bare `in` user alias -> in / in1
            assertQuery("""
                    SELECT * FROM (SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('in') GROUP BY grp)) p
                      CROSS JOIN (SELECT 1 AS "in") k
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	in	in1
                            A	10	1
                            B	30	1
                            """);
        });
    }

    @Test
    public void testPivotOperatorTokenValueThroughJoin() throws Exception {
        // An operator-token pivot column ('in') referenced through a join wildcard produces the
        // composed reference t1."in"; it must resolve against the join metadata (stored bare as
        // t1.in) and surface the clean name (regression: threw "wtf? t1.\"in\"" at compile time).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("INSERT INTO data VALUES ('A', 'in', 10), ('B', 'in', 30);");
            assertQuery("""
                    SELECT * FROM
                      (SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('in') GROUP BY grp)) t1
                      CROSS JOIN (SELECT 1 x) t2
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	in	x
                            A	10	1
                            B	30	1
                            """);
        });
    }

    @Test
    public void testPivotOperatorTokenValueWithTrailingSpace() throws Exception {
        // Regression: an operator-token pivot value ('in') and the same token plus trailing
        // whitespace ('in ') both reduce to the display name `in` - the space is trimmed from the
        // bare alias. The un-suffixed bare 'in ' candidate used to skip the quoted-sibling check and
        // surface a second column also named `in`, so the projection metadata build threw
        // "Duplicate column [name=in]". The dedup must now yield clean, quote-free names in / in_2,
        // and CREATE TABLE AS SELECT over the pivot must succeed. Both value orders are covered:
        // the result set was scan-order dependent (non-deterministic for a dynamic pivot) before.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'in', 10),
                        ('A', 'in ', 20),
                        ('B', 'in', 30),
                        ('B', 'in ', 40);
                    """);
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (SUM(val) FOR cat IN ('in', 'in ') GROUP BY grp)
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	in	in_2
                            A	10	20
                            B	30	40
                            """);
            // reverse value order collides the other way but still dedups cleanly to in / in_2
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (SUM(val) FOR cat IN ('in ', 'in') GROUP BY grp)
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	in	in_2
                            A	20	10
                            B	40	30
                            """);
            // the clean names make the pivot result a valid physical table
            execute("""
                    CREATE TABLE pivoted AS (
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('in', 'in ') GROUP BY grp)
                    );
                    """);
            assertQuery("SELECT grp, \"in\", in_2 FROM pivoted ORDER BY grp")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	in	in_2
                            A	10	20
                            B	30	40
                            """);
        });
    }

    @Test
    public void testPivotPositionalGroupByNotAllowed() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        SUM(population)
                        FOR year IN (2000, 2010, 2020)
                        GROUP BY 1
                    )
                    """)
                    .fails(97, "cannot use positional group by inside `PIVOT`");
        });
    }

    @Test
    public void testPivotProtectedColumnNotReferenceableFromEnclosingQuery() throws Exception {
        // Documented limitation: a compiler-protected operator-token pivot value is not referenceable
        // by name from an enclosing query, because the protective quotes cannot survive to the outer
        // reference. It must keep failing cleanly in the parser with a SqlException, never a "wtf?"
        // AssertionError from an unresolved compile-time lookup (a future refactor of the resolution
        // path could regress it). A dotted user alias, by contrast, resolves by its quoted name.
        assertMemoryLeak(() -> {
            assertQuery("SELECT \"a.b\" FROM (SELECT 1 AS \"a.b\")")
                    .noLeakCheck()
                    .expectSize()
                    .returns("a.b\n1\n");
            assertQuery("SELECT * FROM (SELECT 1 AS \"a.b\") ORDER BY \"a.b\"")
                    .noLeakCheck()
                    .expectSize()
                    .returns("a.b\n1\n");

            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("INSERT INTO data VALUES ('A', 'in', 10), ('B', 'in', 30);");
            assertQuery("SELECT t1.\"in\" FROM (SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('in') GROUP BY grp)) t1")
                    .fails(7, "Invalid column: t1.in");
        });
    }

    @Test
    public void testPivotProtectedColumnReferenceableThroughJoinScope() throws Exception {
        // The counterpart of testPivotProtectedColumnNotReferenceableFromEnclosingQuery: a join scope names its
        // inputs' columns bare, so the composed reference t1."in" resolves through a join, a LATERAL body and a
        // temporal join, and the enclosing query projects and aliases it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY;");
            execute("INSERT INTO data VALUES ('A', 'in', 10, '2024-01-01T00:00:00.000000Z'), ('B', 'in', 30, '2024-01-01T01:00:00.000000Z');");
            assertQuery("""
                    SELECT t1."in" AS v FROM
                      (SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('in') GROUP BY grp)) t1
                      CROSS JOIN (SELECT 1 x) t2
                    ORDER BY v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v
                            10
                            30
                            """);
            assertQuery("""
                    SELECT l.y FROM
                      (SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('in') GROUP BY grp)) t1
                      CROSS JOIN LATERAL (SELECT t1."in" + 1 AS y FROM long_sequence(1)) l
                    ORDER BY l.y
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            y
                            11
                            31
                            """);
            assertQuery("""
                    SELECT t1."in" AS v FROM
                      (SELECT * FROM (SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('in') GROUP BY ts)) TIMESTAMP(ts)) t1
                      ASOF JOIN data t2
                    ORDER BY v
                    """)
                    .noLeakCheck()
                    .returns("""
                            v
                            10
                            30
                            """);
        });
    }

    @Test
    public void testPivotQuotedContentValueCollidesWithOperatorToken() throws Exception {
        // Regression: a pivot value whose data is literally "in" displays as in (the documented
        // quoted-content-value tradeoff) and collides with the operator-token value 'in'. The dedup
        // must yield clean in / in_2, not in / "in"_2 - the leaked quotes broke result set metadata
        // and CREATE TABLE AS SELECT, and were non-deterministic for a dynamic pivot (scan order
        // decided the collision).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'in', 10),
                        ('A', '"in"', 20),
                        ('B', 'in', 30),
                        ('B', '"in"', 40);
                    """);
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (SUM(val) FOR cat IN ('in', '"in"') GROUP BY grp)
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tin\tin_2
                            A\t10\t20
                            B\t30\t40
                            """);
            // the clean names make the pivot result a valid physical table
            execute("""
                    CREATE TABLE pivoted AS (
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('in', '"in"') GROUP BY grp)
                    );
                    """);
            assertQuery("SELECT grp, \"in\", in_2 FROM pivoted ORDER BY grp")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tin\tin_2
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotRejectsScalarOverloadOfAggregate() throws Exception {
        // array_elem_sum() of one array aggregates, of several arrays it adds them element by element in each row
        assertMemoryLeak(() -> {
            execute("CREATE TABLE arrays (x LONG, a DOUBLE[])");
            execute("INSERT INTO arrays VALUES (1, ARRAY[1.0, 2.0]), (2, ARRAY[3.0, 4.0]), (1, ARRAY[5.0, 6.0])");
            for (String sql : new String[]{
                    "SELECT * FROM arrays PIVOT (array_elem_sum(a, a) FOR x IN (1, 2))",
                    "SELECT * FROM arrays PIVOT (array_elem_sum(a, a) s FOR x IN (1, 2) GROUP BY a)",
                    "SELECT * FROM arrays PIVOT (count() c, array_elem_sum(a, a) s FOR x IN (1, 2))"
            }) {
                assertExceptionNoLeakCheck(sql, sql.indexOf("array_elem_sum"), "expected aggregate function [col=array_elem_sum(a, a)]");
            }
            assertQuery("SELECT * FROM arrays PIVOT (array_elem_sum(a) FOR x IN (1, 2))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            1\t2
                            [6.0,8.0]\t[3.0,4.0]
                            """);
        });
    }

    @Test
    public void testPivotStaticListWithCaseVariantOperatorTokenValues() throws Exception {
        // 'in' and 'IN' are distinct values (the duplicate-value guard is case-sensitive) but
        // collide in the case-insensitive alias space, so the second gets a dedup suffix. The
        // suffix turns the operator token into a plain identifier, so the protective quotes must
        // not leak into the column name (regression: the old name was the literal "IN_2", which
        // also broke CREATE TABLE AS SELECT over the pivot).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'in', 10),
                        ('A', 'IN', 20),
                        ('B', 'in', 30),
                        ('B', 'IN', 40);
                    """);
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (SUM(val) FOR cat IN ('in', 'IN') GROUP BY grp)
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	in	IN_2
                            A	10	20
                            B	30	40
                            """);
            // the clean names make the pivot result a valid physical table
            execute("""
                    CREATE TABLE pivoted AS (
                        SELECT * FROM data
                        PIVOT (SUM(val) FOR cat IN ('in', 'IN') GROUP BY grp)
                    );
                    """);
            assertQuery("""
                    SELECT grp, "in", "IN_2" FROM pivoted ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	in	IN_2
                            A	10	20
                            B	30	40
                            """);
        });
    }

    @Test
    public void testPivotStaticListWithDottedValues() throws Exception {
        // A static IN-list dotted value goes through the SqlParser alias path (distinct from the
        // dynamic subquery path the *Type tests cover); its column name must be clean.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'FNCL 2.5', 10),
                        ('A', 'FNCL 3.0', 20),
                        ('B', 'FNCL 2.5', 30),
                        ('B', 'FNCL 3.0', 40);
                    """);
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (SUM(val) FOR cat IN ('FNCL 2.5', 'FNCL 3.0') GROUP BY grp)
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	FNCL 2.5	FNCL 3.0
                            A	10	20
                            B	30	40
                            """);
        });
    }

    @Test
    public void testPivotStaticListWithOperatorTokenValues() throws Exception {
        // Values that collide with operator tokens ('in', 'and') are quote-protected internally;
        // the result set surfaces the clean names, not "in" / "and".
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'in', 10),
                        ('A', 'and', 20),
                        ('B', 'in', 30),
                        ('B', 'and', 40);
                    """);
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (SUM(val) FOR cat IN ('in', 'and') GROUP BY grp)
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	in	and
                            A	10	20
                            B	30	40
                            """);
        });
    }

    @Test
    public void testPivotStaticListWithQuotedContentValue() throws Exception {
        // Documented limitation: a pivot value whose data genuinely begins and ends with a double
        // quote AND contains a dot (or matches an operator token) cannot be distinguished from a
        // compiler-protected alias, so toColumnName strips those quotes and the column surfaces as
        // 'a.b' rather than '"a.b"'. This pins the tradeoff so it cannot drift silently; preserving
        // such quotes would require tracking alias provenance out-of-band.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', '"a.b"', 10),
                        ('B', '"a.b"', 20);
                    """);
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (SUM(val) FOR cat IN ('"a.b"') GROUP BY grp)
                    ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	a.b
                            A	10
                            B	20
                            """);
        });
    }

    @Test
    public void testPivotSubqueryAcceptsAdministrativeTableFunctionInUnreadColumn() throws Exception {
        // A sub-query nested in a view's PIVOT IN subquery runs only if the subquery's plan keeps it. One in a column or
        // a variable that nothing reads never runs, so the view may use an administrative function there; one in a
        // column that DISTINCT reads runs, and the view rejects the function there.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories = new ObjList<>();
            TableFunctionTestUtils.register(
                    engine,
                    "admin_cursor",
                    SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT,
                    factories
            );
            try {
                final String column = "CASE WHEN val > (SELECT count() FROM admin_cursor()) THEN 1 ELSE 0 END n";
                execute("CREATE VIEW v_column AS (SELECT cat, " + column + " FROM data)");
                execute("""
                        CREATE VIEW v_declare AS (
                            DECLARE @n := (SELECT count() FROM admin_cursor()) SELECT cat FROM data
                        )""");
                execute("CREATE VIEW v_distinct AS (SELECT DISTINCT cat, " + column + " FROM data)");
                // CREATE VIEW reads the first row of the view it creates, as its caller
                final int cursorCount = cursorCount(factories);
                for (String source : new String[]{"v_column", "v_declare"}) {
                    final String query = "SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM " + source + "))";
                    execute("CREATE VIEW pv AS (" + query + ")");
                    execute("ALTER VIEW pv AS (" + query + ")");
                    execute("CREATE OR REPLACE VIEW pv AS (" + query + ")");
                    execute("COMPILE VIEW pv");
                    drainViewQueue();
                    try (SqlExecutionContext startupContext = engine.createViewCompilerContext(1)) {
                        ViewCompilerJob.compileAllViews(engine, startupContext, new ObjList<>());
                    }
                    assertViewStatus("valid", "");
                    assertQuery("SELECT * FROM pv")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    a
                                    42
                                    """);
                    execute("DROP VIEW pv");
                }
                Assert.assertEquals(cursorCount, cursorCount(factories));

                final String create = """
                        CREATE VIEW pv AS (
                            SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM v_distinct))
                        )""";
                final int factoryCount = factories.size();
                assertQuery(create)
                        .noLeakCheck()
                        .fails(
                                create.lastIndexOf("v_distinct"),
                                "administrative function cannot be used in view PIVOT IN subquery: admin_cursor"
                        );
                Assert.assertNull(engine.getTableTokenIfExists("pv"));
                Assert.assertEquals(cursorCount, cursorCount(factories));
                assertClosedOnce(factories, factoryCount);
                assertViewCompileFlagsClear();
                assertNothingBusy();
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_cursor");
            }
        });
    }

    @Test
    public void testPivotSubqueryAcceptsCatalogueFunctionInView() throws Exception {
        assertViewPivotAccepts("SELECT table_name FROM tables() WHERE table_name = 'data'");
    }

    @Test
    public void testPivotSubqueryAcceptsNestedCatalogueFunctionInView() throws Exception {
        // the IN subquery's plan keeps the nested sub-query, so the deferred check of its catalogue function runs
        assertViewPivotAccepts("SELECT CASE WHEN (SELECT count() FROM tables()) > 0 THEN 'data' ELSE 'other' END FROM long_sequence(1)");
    }

    @Test
    public void testPivotSubqueryAcceptsNestedShowStatementInView() throws Exception {
        assertViewPivotAccepts("SELECT CASE WHEN (SELECT count() FROM (SHOW TABLES)) > 0 THEN 'data' ELSE 'other' END FROM long_sequence(1)");
    }

    @Test
    public void testPivotSubqueryAcceptsNestedTableFunctionInView() throws Exception {
        assertViewPivotAccepts("SELECT CASE WHEN (SELECT count() FROM long_sequence(3)) > 0 THEN 'data' ELSE 'other' END FROM long_sequence(1)");
    }

    @Test
    public void testPivotSubqueryAcceptsShowStatementInView() throws Exception {
        assertViewPivotAccepts("SELECT table_name FROM (SHOW TABLES) WHERE table_name = 'data'");
    }

    @Test
    public void testPivotSubqueryCompilerRejectsAgainAfterDeferredCheck() throws Exception {
        // A compiler that left the check of a sub-query nested in a view's PIVOT IN subquery to code generation when it
        // compiled last must still reject administrative table functions and scalars in the next PIVOT IN subquery.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories = new ObjList<>();
            TableFunctionTestUtils.register(
                    engine,
                    "admin_cursor",
                    SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT,
                    factories
            );
            final AtomicInteger constructionCount = new AtomicInteger();
            registerAdminScalar(new AtomicInteger(SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT), constructionCount);
            try (
                    SqlCompiler parser = engine.getSqlCompiler();
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                execute("""
                        CREATE VIEW v_column AS (
                            SELECT cat, CASE WHEN val > (SELECT count() FROM admin_cursor()) THEN 1 ELSE 0 END n FROM data
                        )""");
                // compiler derives pv's columns: binding leaves the check of admin_cursor(), in the column of v_column that
                // pv's PIVOT IN subquery does not read, to code generation, which never generates its sub-query, and
                // accepts the view
                final CompiledQuery cq = parser.compile(
                        "CREATE VIEW pv AS (SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM v_column)))",
                        sqlExecutionContext
                );
                try (Operation op = cq.getOperation()) {
                    compiler.execute(op, sqlExecutionContext);
                }
                Assert.assertNotNull(engine.getTableTokenIfExists("pv"));

                // a later view compile flags the context like this for its PIVOT IN subquery
                final String[][] subqueries = {
                        {"SELECT admin_scalar() FROM data", "admin_scalar"},
                        {"SELECT permission FROM admin_cursor()", "admin_cursor"}
                };
                for (String[] subquery : subqueries) {
                    sqlExecutionContext.setViewMetadataSubquery(true);
                    try {
                        Misc.free(compiler.compile(subquery[0], sqlExecutionContext).getRecordCursorFactory());
                        Assert.fail("expected " + subquery[1] + " to be rejected");
                    } catch (SqlException e) {
                        TestUtils.assertContains(
                                e.getFlyweightMessage(),
                                "administrative function cannot be used in view PIVOT IN subquery: " + subquery[1]
                        );
                        Assert.assertEquals(subquery[0].indexOf(subquery[1]), e.getPosition());
                    } finally {
                        sqlExecutionContext.setViewMetadataSubquery(false);
                    }
                }
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_cursor");
                TableFunctionTestUtils.unregister(engine, "admin_scalar");
            }
            Assert.assertEquals(0, constructionCount.get());
            assertViewCompileFlagsClear();
            assertNothingBusy();
        });
    }

    @Test
    public void testPivotSubqueryOutOfDateDoesNotReparseBorrowedDdl() throws Exception {
        // Every compiler the engine hands out last compiled a CREATE TABLE. The PIVOT used to
        // borrow one, and re-parsing its lexer on the sub-query's behalf would hand the PIVOT a
        // CREATE TABLE model.
        assertCompileRetriesPivotOutOfDate(null, SQL_HIJACK_DDL, assertQuery(PIVOT_RACE_SQL), PIVOT_RACE_RESULT);
    }

    @Test
    public void testPivotSubqueryOutOfDateDoesNotReparseBorrowedSelect() throws Exception {
        // Every compiler the engine hands out last compiled another SELECT. The PIVOT used to
        // borrow one, and re-parsing its lexer on the sub-query's behalf would pivot on that
        // statement's values.
        assertCompileRetriesPivotOutOfDate(null, SQL_HIJACK_SELECT, assertQuery(PIVOT_RACE_SQL), PIVOT_RACE_RESULT);
    }

    @Test
    public void testPivotSubqueryOutOfDateExhaustsCreateTableAsSelectRetries() throws Exception {
        // Every attempt of the statement loses the race. Each one must cost the statement's retry
        // loop exactly one attempt and leave nothing open when the loop gives up.
        assertMemoryLeak(() -> {
            createPivotRaceTables();
            raceBorrowedCompilerSql.set(SQL_HIJACK_SELECT);
            final int schemaChangeBudget = 1_000;
            final String createSql = "CREATE TABLE pivoted AS (" + PIVOT_RACE_SQL + ")";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(createSql, sqlExecutionContext);
                raceSchemaChangesLeft.set(schemaChangeBudget);
                try (Operation op = cq.getOperation()) {
                    try (OperationFuture ignore = op.execute(sqlExecutionContext, null)) {
                        Assert.fail("expected the CREATE TABLE AS SELECT retries to run out");
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "table schema has changed [table=cats");
                        // the start of the SELECT text
                        Assert.assertEquals(createSql.indexOf('(') + 1, e.getPosition());
                    }
                }
            }
            Assert.assertEquals(
                    configuration.getMaxSqlRecompileAttempts() + 1,
                    schemaChangeBudget - raceSchemaChangesLeft.get()
            );
            Assert.assertNull(engine.getTableTokenIfExists("pivoted"));
            assertNothingBusy();
        });
    }

    @Test
    public void testPivotSubqueryOutOfDateRetriedByAlterView() throws Exception {
        assertExecuteRetriesPivotOutOfDate(
                "CREATE VIEW pv AS (SELECT 'A' grp)",
                "ALTER VIEW pv AS (" + PIVOT_RACE_SQL + ")"
        );
    }

    @Test
    public void testPivotSubqueryOutOfDateRetriedByCreateTableAsSelect() throws Exception {
        // CREATE TABLE AS SELECT recompiles its SELECT when it executes, and retries that compile
        // when a table it reads goes out of date. A schema change racing the PIVOT IN sub-query
        // must reach that retry.
        assertMemoryLeak(() -> {
            createPivotRaceTables();
            raceBorrowedCompilerSql.set(SQL_HIJACK_SELECT);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("CREATE TABLE pivoted AS (" + PIVOT_RACE_SQL + ")", sqlExecutionContext);
                // armed after the compile, so the schema changes under the SELECT that the
                // execution recompiles
                raceSchemaChangesLeft.set(1);
                try (
                        Operation op = cq.getOperation();
                        OperationFuture fut = op.execute(sqlExecutionContext, null)
                ) {
                    fut.await();
                }
            }
            Assert.assertEquals(0, raceSchemaChangesLeft.get());
            assertQuery("pivoted")
                    .noLeakCheck()
                    .expectSize()
                    .returns(PIVOT_RACE_RESULT);
            assertNothingBusy();
        });
    }

    @Test
    public void testPivotSubqueryOutOfDateRetriedByCreateView() throws Exception {
        assertExecuteRetriesPivotOutOfDate(null, "CREATE VIEW pv AS (" + PIVOT_RACE_SQL + ")");
    }

    @Test
    public void testPivotSubqueryOutOfDateRetriedByExplain() throws Exception {
        // EXPLAIN runs the PIVOT IN sub-query to learn the plan's columns.
        final String expectedPlan = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH
                ? """
                QUERY PLAN
                -------------------------------------------
                | Id | Operation        | Table | Workers |
                -------------------------------------------
                |  0 | Sort             |       |       1 |
                |  1 | └─Group By       |       |       1 |
                |  2 |   └─Group By     |       |       1 |
                |* 3 |     └─Table Scan | data  |       1 |
                -------------------------------------------
                
                  0 - keys: [grp]
                  1 - keys: [grp]
                      values: [first_not_null(switch(cat, 'X', SUM(val), null)) AS X, first_not_null(switch(cat, 'Y', SUM(val), null)) AS Y]
                  2 - keys: [grp, cat]
                      values: [sum(val) AS SUM(val)]
                  3 - filter: cat IN ('X', 'Y')
                """
                : """
                QUERY PLAN
                Encode sort light
                  keys: [grp]
                    GroupBy vectorized: false
                      keys: [grp]
                      values: [first_not_null(case([SUM(val),nullL,cat,switch(cat,'X',SUM(val),nullL)])),first_not_null(case([SUM(val),nullL,cat,switch(cat,'Y',SUM(val),nullL)]))]
                        Async JIT Group By workers: 1
                          keys: [grp,cat]
                          values: [sum(val)]
                          filter: cat in [X,Y]
                            PageFrame
                                Row forward scan
                                Frame forward scan on: data
                """;
        assertCompileRetriesPivotOutOfDate(
                null,
                SQL_HIJACK_SELECT,
                assertQuery("EXPLAIN " + PIVOT_RACE_SQL).noRandomAccess(),
                expectedPlan
        );
    }

    @Test
    public void testPivotSubqueryOutOfDateRetriedByViewExpansion() throws Exception {
        // A view body's PIVOT is bound as part of the statement that reads the view.
        assertCompileRetriesPivotOutOfDate(
                "CREATE VIEW pv AS (" + PIVOT_RACE_SQL + ")",
                SQL_HIJACK_SELECT,
                assertQuery("SELECT * FROM pv ORDER BY grp"),
                PIVOT_RACE_RESULT
        );
    }

    @Test
    public void testPivotSubqueryPivotInAggregateKeepsGeneratedAliases() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, 0), ('b', 2, 1), ('x', 3, 2)");
            assertQuery("""
                    SELECT * FROM t PIVOT (
                        sum(CASE WHEN ts = (SELECT max(ts) FROM (t PIVOT (max(ts) FOR k IN ('max(v)') GROUP BY ts))) THEN v END) s,
                        max(v)
                        FOR k IN ('a', 'b')
                    )
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_s	a_max(v)	b_s	b_max(v)
                            null	1	null	2
                            """);
        });
    }

    @Test
    public void testPivotSubqueryPivotInValueListKeepsDuplicateCheck() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR k IN ('a', (SELECT first(x) FROM (t PIVOT (sum(v) FOR k IN ('x')))), 'a'))")
                    .noLeakCheck()
                    .fails(103, "duplicate value in PIVOT IN list: 'a'");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR k IN ('a', (SELECT first(b) FROM (t PIVOT (sum(v) FOR k IN ('b')))), 'b'))")
                    .noLeakCheck()
                    .fails(46, "constant expected");
        });
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeScalarAtViewName() throws Exception {
        // A function written in a view surfaces its requirements at the view's name in the compiled SQL, in a PIVOT IN
        // subquery too.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final AtomicInteger requirements = new AtomicInteger(SqlExecutionRequirements.NONE);
            final AtomicInteger constructionCount = new AtomicInteger();
            registerAdminScalar(requirements, constructionCount);
            try {
                // stored while the function needs no caller, as a definition stored before the restriction: pv_direct
                // calls it in its own IN subquery, pv_nested through the view its IN subquery reads, pv_subquery in the
                // IN subquery of a PIVOT that a WHERE subquery of the view reads, and pv_outer through pv_direct, which
                // its WHERE subquery reads: the error names pv_outer, not pv_direct at its position in pv_outer's body
                execute("CREATE VIEW names AS (SELECT admin_scalar() cat FROM long_sequence(1))");
                execute("""
                        CREATE VIEW pv_direct AS (
                            SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT admin_scalar() FROM long_sequence(1)))
                        )""");
                execute("""
                        CREATE VIEW pv_nested AS (
                            SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM names))
                        )""");
                execute("""
                        CREATE VIEW pv_subquery AS (
                            SELECT * FROM data WHERE val > (
                                SELECT count() FROM (SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT admin_scalar() FROM long_sequence(1))))
                            )
                        )""");
                execute("CREATE VIEW pv_outer AS (SELECT * FROM data WHERE val > (SELECT count() FROM pv_direct))");
                execute("CREATE VIEW other AS (SELECT 1 x FROM long_sequence(1))");
                requirements.set(SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT);
                constructionCount.set(0);
                for (String pivotView : new String[]{"pv_direct", "pv_nested", "pv_subquery", "pv_outer"}) {
                    for (String sql : new String[]{
                            "CREATE VIEW reader AS (SELECT * FROM " + pivotView + ")",
                            "ALTER VIEW other AS SELECT * FROM " + pivotView,
                            "CREATE OR REPLACE VIEW other AS SELECT * FROM " + pivotView
                    }) {
                        assertQuery(sql)
                                .noLeakCheck()
                                .fails(
                                        sql.lastIndexOf(pivotView),
                                        "administrative function cannot be used in view PIVOT IN subquery: admin_scalar"
                                );
                    }
                }
                // a PIVOT that the statement writes itself names no view, so the error names the view its IN
                // subquery reads, which binding enters while it binds that view
                final String direct = """
                        CREATE VIEW reader AS (
                            SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM names))
                        )""";
                assertQuery(direct)
                        .noLeakCheck()
                        .fails(
                                direct.lastIndexOf("names"),
                                "administrative function cannot be used in view PIVOT IN subquery: admin_scalar"
                        );
                Assert.assertEquals(0, constructionCount.get());
                Assert.assertNull(engine.getTableTokenIfExists("reader"));
                assertViewSql("other", "SELECT 1 x FROM long_sequence(1)");
                assertViewCompileFlagsClear();
                assertNothingBusy();
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_scalar");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeScalarAtViewNameInLiveView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            execute("CREATE TABLE base (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicInteger requirements = new AtomicInteger(SqlExecutionRequirements.NONE);
            final AtomicInteger constructionCount = new AtomicInteger();
            registerAdminScalar(requirements, constructionCount);
            try {
                execute("""
                        CREATE VIEW pv AS (
                            SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT admin_scalar() FROM long_sequence(1)))
                        )""");
                requirements.set(SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT);
                constructionCount.set(0);
                final String select = "SELECT ts, v, count(*) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn "
                        + "FROM base WHERE v < (SELECT a FROM pv)";
                final String createSql = "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + select;
                assertQuery(createSql)
                        .noLeakCheck()
                        .fails(createSql.lastIndexOf("pv"), "administrative function cannot be used in live view: admin_scalar");
                Assert.assertEquals(0, constructionCount.get());
                Assert.assertNull(engine.getTableTokenIfExists("lv"));
                assertNothingBusy();
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_scalar");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeScalarAtViewNameInMatView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            execute("CREATE TABLE base (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            final AtomicInteger requirements = new AtomicInteger(SqlExecutionRequirements.NONE);
            final AtomicInteger constructionCount = new AtomicInteger();
            registerAdminScalar(requirements, constructionCount);
            try {
                execute("""
                        CREATE VIEW pv AS (
                            SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT admin_scalar() FROM long_sequence(1)))
                        )""");
                final String matViewSql = "SELECT base.ts, count() c FROM base CROSS JOIN pv SAMPLE BY 1h";
                execute("CREATE MATERIALIZED VIEW mv WITH BASE base AS (" + matViewSql + ") PARTITION BY DAY");
                // the first refresh compiles the stored SQL, after the function started to need a caller
                requirements.set(SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT);
                constructionCount.set(0);
                drainWalAndMatViewQueues();
                assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'mv'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(
                                "view_status\tinvalidation_reason\n"
                                        + "invalid\t[" + matViewSql.lastIndexOf("pv")
                                        + "]: administrative function cannot be used in materialized view: admin_scalar\n"
                        );
                Assert.assertEquals(0, constructionCount.get());
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_scalar");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeScalarInNestedLateral() throws Exception {
        // The LATERAL body of the kept nested sub-query reads m.y, so the plan computes y for the join, and decorrelation
        // builds the body's domain from a copy of the projection that computes it, which keeps the administrative fact.
        // Master constructs y in code generation as well and rejects it (cd8749a10a).
        assertViewPivotRejectsKeptAdministrativeScalar("""
                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                    SELECT cat FROM data WHERE val > (
                        SELECT count() FROM (SELECT x, concat(admin_scalar(), '') y FROM long_sequence(2)) m
                        CROSS JOIN LATERAL (SELECT count() c FROM long_sequence(2) l WHERE l.x::varchar < m.y) b
                    )
                ))""");
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeScalarInNestedLiftedKey() throws Exception {
        // The grouping key k of the kept nested sub-query is arithmetic over x and a constant, so the optimiser computes
        // it in the projection above the aggregate, from a copy that binding did not build as a root of its own. Master
        // keeps every grouping key and constructs k in code generation (cd8749a10a).
        assertViewPivotRejectsKeptAdministrativeScalar("""
                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                    SELECT cat FROM data WHERE val > (
                        SELECT max(k) FROM (SELECT x, x + length(admin_scalar()) k, count() c FROM long_sequence(2))
                    )
                ))""");
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeScalarInNestedPivot() throws Exception {
        // the IN subquery of a PIVOT nested in another PIVOT's IN subquery runs while the view compile derives metadata too
        assertViewPivotRejectsAdministrativeScalar(
                "SELECT 'a' FROM (SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT admin_scalar() FROM long_sequence(1))))"
        );
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeScalarInNestedSubquery() throws Exception {
        // Binding constructs the scalars of a sub-query nested in the IN subquery, and code generation adopts them, so
        // the view compile rejects the sub-query when it generates it, which it does only for a sub-query the plan keeps.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            registerAdminScalar(new AtomicInteger(SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT), new AtomicInteger());
            try {
                final String nested = "CASE WHEN (SELECT admin_scalar()) = 'a' THEN 'a' ELSE 'b' END";
                execute("CREATE VIEW names AS (SELECT " + nested + " cat, 'a' plain FROM long_sequence(1))");
                final String message = "administrative function cannot be used in view PIVOT IN subquery: admin_scalar";
                final String fromView = "CREATE VIEW pv AS (SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM names)))";
                assertQuery(fromView).noLeakCheck().fails(fromView.lastIndexOf("names"), message);
                final String direct = "CREATE VIEW pv AS (SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT " + nested + " FROM long_sequence(1))))";
                assertQuery(direct).noLeakCheck().fails(direct.indexOf("admin_scalar"), message);
                execute("CREATE TABLE events (cat VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                final String betweenBound = """
                        CREATE VIEW pv AS (SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM events
                            WHERE ts BETWEEN (SELECT min(ts) FROM events WHERE cat = admin_scalar()) AND (SELECT max(ts) FROM events)
                        )))""";
                assertQuery(betweenBound).noLeakCheck().fails(betweenBound.indexOf("admin_scalar"), message);
                Assert.assertNull(engine.getTableTokenIfExists("pv"));

                // the plan of this IN subquery does not keep the nested sub-query, which never runs
                execute("CREATE VIEW pv AS (SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT plain FROM names)))");
                assertQuery("SELECT * FROM pv")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                a
                                42
                                """);
                assertViewCompileFlagsClear();
                assertNothingBusy();
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_scalar");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeScalarInStoredView() throws Exception {
        // COMPILE VIEW, the view compiler job and the compile of every view at startup derive the view's columns
        // detached from any caller, so they reject the function as CREATE VIEW does
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final AtomicInteger requirements = new AtomicInteger(SqlExecutionRequirements.NONE);
            final AtomicInteger constructionCount = new AtomicInteger();
            registerAdminScalar(requirements, constructionCount);
            try {
                // stored while the function needs no caller, as a definition stored before the restriction
                execute("""
                        CREATE VIEW pv AS (
                            SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT admin_scalar() FROM long_sequence(1)))
                        )""");
                drainViewQueue();
                assertViewStatus("valid", "");
                final String message = "administrative function cannot be used in view PIVOT IN subquery: admin_scalar";
                requirements.set(SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT);
                constructionCount.set(0);
                // COMPILE VIEW fails at the view's name, and queues the view compiler job, which invalidates the view
                assertQuery("COMPILE VIEW pv").noLeakCheck().fails(13, message);
                drainViewQueue();
                assertViewStatus("invalid", message);
                Assert.assertEquals(0, constructionCount.get());

                requirements.set(SqlExecutionRequirements.NONE);
                execute("COMPILE VIEW pv");
                drainViewQueue();
                assertViewStatus("valid", "");
                requirements.set(SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT);
                constructionCount.set(0);
                try (SqlExecutionContext startupContext = engine.createViewCompilerContext(1)) {
                    ViewCompilerJob.compileAllViews(engine, startupContext, new ObjList<>());
                }
                assertViewStatus("invalid", message);
                Assert.assertEquals(0, constructionCount.get());

                // a read of the view runs the subquery as its reader
                assertQuery("SELECT * FROM pv")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                a
                                42
                                """);
                Assert.assertTrue(constructionCount.get() > 0);
                assertViewCompileFlagsClear();
                assertNothingBusy();
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_scalar");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeScalarInViewSelect() throws Exception {
        assertViewPivotRejectsAdministrativeScalar("SELECT admin_scalar() FROM long_sequence(1)");
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeScalarInViewWhere() throws Exception {
        assertViewPivotRejectsAdministrativeScalar("SELECT 'a' FROM long_sequence(1) WHERE admin_scalar() = 'a'");
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeTableFunctionAfterNestedSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories = new ObjList<>();
            TableFunctionTestUtils.register(
                    engine,
                    "admin_cursor",
                    SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT,
                    factories
            );
            try {
                // The IN subquery reads its UNION ALL branch whatever its plan keeps, so once binding left the nested
                // sub-query before the branch, the view compile rejects the function before it constructs it.
                assertViewPivotRejects(
                        "admin_cursor",
                        """
                                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                    SELECT CASE WHEN (SELECT count() FROM long_sequence(1)) > 0 THEN 'a' ELSE 'b' END FROM long_sequence(1)
                                    UNION ALL SELECT permission FROM admin_cursor()
                                ))
                                """,
                        factories::size,
                        """
                                a
                                42
                                """
                );
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_cursor");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeTableFunctionAtViewName() throws Exception {
        // Binding creates a PIVOT IN subquery's table functions. A table function written in a view surfaces at the
        // view's name in the compiled SQL.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> stored = new ObjList<>();
            // stored while the function needs no caller, as a definition stored before the restriction
            TableFunctionTestUtils.register(engine, "admin_cursor", SqlExecutionRequirements.NONE, stored);
            try {
                execute("""
                        CREATE VIEW pv AS (
                            SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                SELECT 'a' FROM long_sequence(1) UNION ALL SELECT permission FROM admin_cursor()
                            ))
                        )""");
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_cursor");
            }
            execute("CREATE VIEW other AS (SELECT 1 x FROM long_sequence(1))");
            final ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories = new ObjList<>();
            TableFunctionTestUtils.register(
                    engine,
                    "admin_cursor",
                    SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT,
                    factories
            );
            try {
                for (String sql : new String[]{
                        "CREATE VIEW reader AS (SELECT * FROM pv)",
                        "ALTER VIEW other AS SELECT * FROM pv",
                        "CREATE OR REPLACE VIEW other AS SELECT * FROM pv"
                }) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .fails(
                                    sql.lastIndexOf("pv"),
                                    "administrative function cannot be used in view PIVOT IN subquery: admin_cursor"
                            );
                }
                Assert.assertEquals(0, factories.size());
                Assert.assertNull(engine.getTableTokenIfExists("reader"));
                assertViewSql("other", "SELECT 1 x FROM long_sequence(1)");
                assertViewCompileFlagsClear();
                assertNothingBusy();
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_cursor");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeTableFunctionInNestedSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories = new ObjList<>();
            TableFunctionTestUtils.register(
                    engine,
                    "admin_cursor",
                    SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT,
                    factories
            );
            try {
                // Binding creates the table function of a sub-query nested in the IN subquery before the subquery's plan
                // shows whether it keeps the sub-query, so the view compile rejects the function once code generation
                // generates the sub-query, before its cursor opens.
                assertViewPivotRejects(
                        "admin_cursor",
                        """
                                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                    SELECT CASE WHEN (SELECT count() FROM admin_cursor()) = 0 THEN 'a' ELSE 'b' END FROM long_sequence(1)
                                ))
                                """,
                        () -> cursorCount(factories),
                        """
                                a
                                42
                                """
                );
                assertClosedOnce(factories, 0);
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_cursor");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeTableFunctionInView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sales (region VARCHAR, product VARCHAR, amount INT)");
            execute("INSERT INTO sales VALUES ('East', 'p1', 10)");
            final ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories = new ObjList<>();
            TableFunctionTestUtils.register(
                    engine,
                    "admin_cursor",
                    SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT,
                    factories
            );
            try {
                // Binding creates a FROM-clause table function, so the view compile flags the IN subquery while it
                // binds it, here that of the second FOR column.
                assertViewPivotRejects(
                        "admin_cursor",
                        """
                                SELECT * FROM sales
                                PIVOT (SUM(amount) FOR region IN ('East') product IN (
                                    SELECT 'p1' FROM long_sequence(1) UNION ALL SELECT permission FROM admin_cursor()
                                ))
                                """,
                        factories::size,
                        """
                                East_p1
                                10
                                """
                );
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_cursor");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsFirstKeptAdministrativeScalarInNestedSubquery() throws Exception {
        // A column of the kept nested sub-query calls two administrative functions. Master's FunctionParser constructs
        // calls in the order PostOrderTreeTraversalAlgo visits them, the right operand of = before the left one, and
        // rejects the first it constructs (cd8749a10a), so it names the right one; so does code generation here,
        // whether it adopts the root binding built or builds the root anew.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            registerAdminScalar(new AtomicInteger(SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT), new AtomicInteger());
            registerAdminVarchar();
            try {
                for (String[] functions : new String[][]{{"admin_scalar", "admin_varchar"}, {"admin_varchar", "admin_scalar"}}) {
                    final String query = """
                            SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                SELECT cat FROM data WHERE cat = (
                                    SELECT y FROM (SELECT 1 x, CASE WHEN %s() = %s() THEN 'a' END y FROM long_sequence(1))
                                )
                            ))""".formatted(functions[0], functions[1]);
                    final String create = "CREATE VIEW pv AS (" + query + ")";
                    assertQuery(create)
                            .noLeakCheck()
                            .fails(create.indexOf(functions[1]), "administrative function cannot be used in view PIVOT IN subquery: " + functions[1]);
                    Assert.assertNull(engine.getTableTokenIfExists("pv"));
                    assertQuery(query)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    a
                                    42
                                    """);
                }
                assertViewCompileFlagsClear();
                assertNothingBusy();
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_scalar");
                TableFunctionTestUtils.unregister(engine, "admin_varchar");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedAggregate() throws Exception {
        // code generation builds an aggregate anew from its description rather than adopting the root binding built
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (SELECT max(c) FROM (SELECT count() c, max(admin_scalar()) y FROM long_sequence(1)))
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE cat = (SELECT max(admin_scalar()) FROM long_sequence(1))
                        ))""",
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedCast() throws Exception {
        // binding keeps the call under a CAST to the type the call already has, at the CAST's position
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (SELECT max(x) FROM (SELECT 1 x, admin_scalar()::varchar y FROM long_sequence(1)))
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE cat = (SELECT y FROM (SELECT 1 x, admin_scalar()::varchar y FROM long_sequence(1)))
                        ))""",
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedCastFold() throws Exception {
        // Binding folds the call to its constant value and the CAST of that value to another type to a constant, which
        // keeps the call. Master's FunctionParser constructs the call before it folds the CAST, so it rejects the call.
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (SELECT max(x) FROM (SELECT 1 x, admin_scalar()::string y FROM long_sequence(1)))
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE cat = (SELECT y FROM (SELECT 1 x, admin_scalar()::string y FROM long_sequence(1)))
                        ))""",
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedConnective() throws Exception {
        // The comparison of the call's constant value folds to TRUE, so AND returns its other operand; master's
        // FunctionParser constructs both operands first, so the description that code generation builds still shows
        // the call.
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (
                                SELECT max(x) FROM (SELECT x, CASE WHEN x > 0 AND admin_scalar() = 'a' THEN 'a' END y FROM long_sequence(1))
                            )
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE cat = (
                                SELECT y FROM (SELECT x, CASE WHEN x > 0 AND admin_scalar() = 'a' THEN 'a' END y FROM long_sequence(1))
                            )
                        ))""",
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeConstantInNestedImplicitConversion() throws Exception {
        // admin_int() returns the constant 1, which binding converts to the DECIMAL parameter of + and folds; the
        // converted constant keeps the call
        assertViewPivotRejectsOnlyKeptAdministrativeConstant(
                "admin_int",
                () -> IntConstant.newInstance(1),
                "CASE WHEN 1.5m + admin_int() > 2 THEN 'a' END"
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeConstantInNestedTimestampEquality() throws Exception {
        // A TIMESTAMP cannot hold the nanosecond value admin_text() spells, so binding folds = to FALSE, a constant that
        // keeps the call
        assertViewPivotRejectsOnlyKeptAdministrativeConstant(
                "admin_text",
                () -> new VarcharConstant("2020-01-01T00:00:00.000000001"),
                "CASE WHEN x::timestamp = admin_text() THEN 'b' ELSE 'a' END"
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeConstantInNestedTimestampRange() throws Exception {
        // Binding replaces the nanosecond bound admin_text() spells with its value at the precision of the TIMESTAMP
        // operand; the replacement keeps the call
        assertViewPivotRejectsOnlyKeptAdministrativeConstant(
                "admin_text",
                () -> new VarcharConstant("2020-01-01T00:00:00.000000001"),
                "CASE WHEN x::timestamp < admin_text() THEN 'a' END"
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedCte() throws Exception {
        // the nested sub-query reads its own WITH clause
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (
                                WITH c AS (SELECT 1 x, admin_scalar() y FROM long_sequence(1)) SELECT max(x) FROM c
                            )
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE cat = (
                                WITH c AS (SELECT 1 x, admin_scalar() y FROM long_sequence(1)) SELECT y FROM c
                            )
                        ))""",
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedDeclare() throws Exception {
        // A DECLARE of the view itself does not reach into its PIVOT IN subquery, so the nested sub-query reads a view
        // whose column is the variable. A function written in a view surfaces its requirements at the view's name.
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                "v_declare",
                "DECLARE @y := admin_scalar() SELECT 1 x, @y y FROM long_sequence(1)",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (SELECT max(x) FROM v_declare)
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE cat = (SELECT y FROM v_declare)
                        ))""",
                "v_declare"
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedFilter() throws Exception {
        // the nested sub-query filters on y, so its plan computes y, although it returns x only
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (SELECT max(x) FROM (SELECT 1 x, admin_scalar() y FROM long_sequence(1)))
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (SELECT max(x) FROM (SELECT 1 x, admin_scalar() y FROM long_sequence(1)) WHERE y = 'a')
                        ))""",
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedCount() throws Exception {
        // a count reads no column of its input, so the nested sub-query computes y only where its filter reads it
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (SELECT count() FROM (SELECT 1 x, admin_scalar() y FROM long_sequence(1)))
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (SELECT count() FROM (SELECT 1 x, admin_scalar() y FROM long_sequence(1)) WHERE y = 'a')
                        ))""",
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedCountOverLateral() throws Exception {
        // the count reads no column of the decorrelated join, whose master computes only the column a the body reads
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (
                                SELECT count() FROM (SELECT x, x + 1 a, admin_scalar() y FROM long_sequence(2)) m
                                CROSS JOIN LATERAL (SELECT count() c FROM long_sequence(3) WHERE x > m.a) l
                            )
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (
                                SELECT count() FROM (SELECT x, x + 1 a, admin_scalar() y FROM long_sequence(2)) m
                                CROSS JOIN LATERAL (SELECT count() c FROM long_sequence(3) WHERE x > m.a) l
                                WHERE m.y = 'a'
                            )
                        ))""",
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedCountOverTopK() throws Exception {
        // the sort with a LIMIT under the count reads x only
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (
                                SELECT count() FROM (SELECT x, admin_scalar() y FROM long_sequence(2) ORDER BY x DESC LIMIT 1)
                            )
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (
                                SELECT count() FROM (SELECT x, admin_scalar() y FROM long_sequence(2) ORDER BY x DESC LIMIT 1) WHERE y = 'a'
                            )
                        ))""",
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedResidualFilter() throws Exception {
        // Interval extraction takes the timestamp conjunct of the nested sub-query's filter, and code generation builds
        // the conjunct that remains.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            execute("CREATE TABLE events (cat VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO events VALUES ('a', '2024-01-01T00:00:00.000000Z')");
            registerAdminScalar(new AtomicInteger(SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT), new AtomicInteger());
            registerAdminVarchar();
            try {
                for (String function : new String[]{"admin_scalar", "admin_varchar"}) {
                    assertViewPivotRejectsOnlyKeptCall(
                            function,
                            """
                                    SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                        SELECT cat FROM data WHERE val > (
                                            SELECT max(n) FROM (SELECT 1 n, %s() y FROM events WHERE ts > '2020-01-01')
                                        )
                                    ))""".formatted(function),
                            """
                                    SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                        SELECT cat FROM data WHERE val > (
                                            SELECT count() FROM events WHERE ts > '2020-01-01' AND cat = %s()
                                        )
                                    ))""".formatted(function),
                            function,
                            null
                    );
                }
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_scalar");
                TableFunctionTestUtils.unregister(engine, "admin_varchar");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedSubquery() throws Exception {
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (SELECT max(x) FROM (SELECT 1 x, admin_scalar() y FROM long_sequence(1)))
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE cat = (SELECT y FROM (SELECT 1 x, admin_scalar() y FROM long_sequence(1)))
                        ))""",
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedUnionAll() throws Exception {
        // a UNION ALL that reads only x prunes y from both branches
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (
                                SELECT max(x) FROM (
                                    SELECT 1 x, 'b' y FROM long_sequence(1) UNION ALL SELECT 2 x, admin_scalar() y FROM long_sequence(1)
                                )
                            )
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE cat = (
                                SELECT y FROM (
                                    SELECT 1 x, 'b' y FROM long_sequence(1) UNION ALL SELECT 2 x, admin_scalar() y FROM long_sequence(1)
                                ) WHERE x = 2
                            )
                        ))""",
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInNestedView() throws Exception {
        // a function written in a view surfaces its requirements at the view's name in the compiled SQL
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                "inner_v",
                "SELECT 1 x, admin_scalar() y FROM long_sequence(1)",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (SELECT max(x) FROM inner_v)
                        ))""",
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE cat = (SELECT y FROM inner_v)
                        ))""",
                "inner_v"
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInSubSubquery() throws Exception {
        // the column y of the kept nested sub-query holds a sub-query, which runs only where the nested sub-query reads y
        final String nested = "(SELECT 1 x, CASE WHEN (SELECT admin_scalar()) = 'a' THEN 'a' ELSE 'b' END y FROM long_sequence(1))";
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (SELECT max(x) FROM %s)
                        ))""".formatted(nested),
                """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE cat = (SELECT y FROM %s)
                        ))""".formatted(nested),
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeScalarInViewCte() throws Exception {
        // the view's WITH clause is read only by the sub-query nested in its PIVOT IN subquery
        assertViewPivotRejectsOnlyKeptAdministrativeScalar(
                null,
                null,
                """
                        WITH c AS (SELECT 1 x, admin_scalar() y FROM long_sequence(1))
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE val > (SELECT max(x) FROM c)
                        ))""",
                """
                        WITH c AS (SELECT 1 x, admin_scalar() y FROM long_sequence(1))
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT cat FROM data WHERE cat = (SELECT y FROM c)
                        ))""",
                null
        );
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeTableFunctionInNestedLateral() throws Exception {
        // The view lv correlates a LATERAL body with the administrative table function through a non-equality, so
        // decorrelation reads a copy of the function source for its domain. A sub-query in the column y of the kept
        // nested sub-query reads lv; a table function written in a view surfaces its requirements at the view's name.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories = new ObjList<>();
            TableFunctionTestUtils.register(
                    engine,
                    "admin_cursor",
                    SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT,
                    factories
            );
            try {
                execute("""
                        CREATE VIEW lv AS (
                            SELECT count() n FROM admin_cursor() m
                            CROSS JOIN LATERAL (SELECT count() c FROM long_sequence(1) WHERE x::varchar > m.permission) l
                        )""");
                // CREATE VIEW reads the first row of the view it creates, as its caller
                final int cursorCount = cursorCount(factories);
                final String nested = "(SELECT 1 x, CASE WHEN (SELECT n FROM lv) >= 0 THEN 1 ELSE 0 END y FROM long_sequence(1))";
                assertViewPivotRejectsOnlyKeptCall(
                        "admin_cursor",
                        """
                                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                    SELECT cat FROM data WHERE val > (SELECT max(x) FROM %s)
                                ))""".formatted(nested),
                        """
                                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                    SELECT cat FROM data WHERE val > (SELECT max(x) FROM %s WHERE y >= 0)
                                ))""".formatted(nested),
                        "lv",
                        () -> {
                            Assert.assertEquals(cursorCount, cursorCount(factories));
                            assertClosedOnce(factories, 0);
                        }
                );
                Assert.assertTrue(cursorCount(factories) > cursorCount);
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_cursor");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsAdministrativeScalarThroughSimplifications() throws Exception {
        final String[] queries = {
                """
                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                    SELECT cat FROM data WHERE val > (SELECT coalesce(max(val), 0) FROM data WHERE false AND admin_scalar() = 'a')
                ))""",
                """
                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                    SELECT cat FROM data WHERE val > (SELECT coalesce(max(val), 0) - 100 FROM data WHERE COALESCE(val > 0, admin_scalar() = 'a'))
                ))""",
                """
                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                    SELECT cat FROM data WHERE val > (SELECT coalesce(max(val), 0) - 100 FROM data WHERE replace(cat, '', admin_scalar()) = 'a')
                ))""",
                """
                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                    SELECT cat FROM data WHERE val > (SELECT coalesce(max(val), 0) - 100 FROM data WHERE admin_scalar() = 'a')
                ))""",
                """
                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                    SELECT cat FROM data WHERE val > (SELECT count(CASE WHEN admin_scalar() = 'a' THEN 1 ELSE NULL END) - 100 FROM data)
                ))"""
        };
        for (String query : queries) {
            assertViewPivotRejectsKeptAdministrativeScalar(query);
            execute("DROP TABLE data");
        }
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeTableFunctionInTableFunctionArgument() throws Exception {
        // Binding compiles the sub-query argument of pass_cursor(), and with it admin_cursor(), while it binds the
        // nested sub-query, where it admits the function. The source of pass_cursor() records what binding its call
        // admitted, so code generation rejects it where it takes that source while it generates the PIVOT IN subquery.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories = new ObjList<>();
            TableFunctionTestUtils.register(
                    engine,
                    "admin_cursor",
                    SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT,
                    factories
            );
            TableFunctionTestUtils.registerPassCursor(engine);
            try {
                final String source = "(SELECT count() FROM pass_cursor((SELECT permission FROM admin_cursor())))";
                assertViewPivotRejectsOnlyKeptCall(
                        "admin_cursor",
                        """
                                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                    SELECT cat FROM data WHERE val > (
                                        SELECT max(x) FROM (SELECT 1 x, CASE WHEN %s >= 0 THEN 1 ELSE 0 END y FROM long_sequence(1))
                                    )
                                ))""".formatted(source),
                        """
                                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                    SELECT cat FROM data WHERE val > %s
                                ))""".formatted(source),
                        "admin_cursor",
                        null
                );
                assertClosedOnce(factories, 0);
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_cursor");
                TableFunctionTestUtils.unregister(engine, "pass_cursor");
            }
        });
    }

    @Test
    public void testPivotInSubqueryReadsTableFunctionOverFilteredScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 1), ('b', 2), ('c', 3)");
            TableFunctionTestUtils.registerPassCursor(engine);
            try {
                final String sql = "SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM pass_cursor((SELECT cat FROM data WHERE val > 1))))";
                assertSqlCursors("SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM data WHERE val > 1))", sql);
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                b\tc
                                2\t3
                                """);
                assertQuery("SELECT cat FROM pass_cursor((SELECT cat FROM data WHERE val > 1))")
                        .noLeakCheck()
                        .returns("""
                                cat
                                b
                                c
                                """);
            } finally {
                TableFunctionTestUtils.unregister(engine, "pass_cursor");
            }
        });
    }

    @Test
    public void testPivotSubqueryRejectsOnlyKeptAdministrativeTableFunctionInSubSubquery() throws Exception {
        // Binding creates the table function of a sub-query in a column of the kept nested sub-query. One in a column
        // that nothing reads never runs, one in a column the nested sub-query filters on does, and the view compile
        // rejects it before its cursor opens.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories = new ObjList<>();
            TableFunctionTestUtils.register(
                    engine,
                    "admin_cursor",
                    SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT,
                    factories
            );
            try {
                final String nested = "(SELECT 1 x, CASE WHEN (SELECT count() FROM admin_cursor()) >= 0 THEN 1 ELSE 0 END y FROM long_sequence(1))";
                assertViewPivotRejectsOnlyKeptCall(
                        "admin_cursor",
                        """
                                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                    SELECT cat FROM data WHERE val > (SELECT max(x) FROM %s)
                                ))""".formatted(nested),
                        """
                                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                    SELECT cat FROM data WHERE val > (SELECT max(x) FROM %s WHERE y >= 0)
                                ))""".formatted(nested),
                        "admin_cursor",
                        () -> {
                            // neither view compile, nor the read of the accepted view, opens the function's cursor
                            Assert.assertEquals(0, cursorCount(factories));
                            assertClosedOnce(factories, 0);
                        }
                );
                Assert.assertTrue(cursorCount(factories) > 0);
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_cursor");
            }
        });
    }

    @Test
    public void testPivotSubqueryReturnsEmptyResultSet() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        SUM(population)
                        FOR year IN (SELECT year FROM cities WHERE year > 9999)
                        GROUP BY country
                    )
                    """)
                    .fails(66, "PIVOT IN subquery returned empty result set");
        });
    }

    @Test
    public void testPivotSubqueryReturnsMultipleColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        SUM(population)
                        FOR year IN (SELECT year, country FROM cities)
                        GROUP BY country
                    )
                    """)
                    .fails(66, "PIVOT IN subquery must return exactly one column, got 2");
        });
    }

    @Test
    public void testPivotSubqueryWithArrayType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat DOUBLE[], val INT);");
            execute("CREATE TABLE cats (c DOUBLE[]);");
            execute("INSERT INTO cats VALUES (array[1, 2]), (array[3, 4]);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', array[1, 2], 10),
                        ('A', array[3, 4], 20),
                        ('B', array[1, 2], 30),
                        ('B', array[3, 4], 40);
                    """);
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .fails(56, "unsupported PIVOT FOR column type: DOUBLE[]");
        });
    }

    @Test
    public void testPivotSubqueryWithBinaryType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat BINARY, val INT);");
            execute("CREATE TABLE cats (c BINARY);");
            execute("INSERT INTO cats VALUES (from_base64('QQ==')), (from_base64('Qg=='));");
            execute("""
                    INSERT INTO data VALUES
                        ('A', from_base64('QQ=='), 10),
                        ('A', from_base64('Qg=='), 20),
                        ('B', from_base64('QQ=='), 30),
                        ('B', from_base64('Qg=='), 40);
                    """);
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .fails(56, "unsupported PIVOT FOR column type: BINARY");
        });
    }

    @Test
    public void testPivotSubqueryWithBooleanType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat BOOLEAN, val INT);");
            execute("CREATE TABLE cats (c BOOLEAN);");
            execute("INSERT INTO cats VALUES (true), (false);");
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .fails(48, "there is no matching operator `IN` with the argument type: BOOLEAN");
        });
    }

    @Test
    public void testPivotSubqueryWithByteType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat BYTE, val INT);");
            execute("CREATE TABLE cats (c BYTE);");
            execute("INSERT INTO cats VALUES (1), (2);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 1, 10),
                        ('A', 2, 20),
                        ('B', 1, 30),
                        ('B', 2, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\t1\t2
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithCharType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat CHAR, val INT);");
            execute("CREATE TABLE cats (c CHAR);");
            execute("INSERT INTO cats VALUES ('X'), ('Y');");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'X', 10),
                        ('A', 'Y', 20),
                        ('B', 'X', 30),
                        ('B', 'Y', 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tX\tY
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithDateType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat DATE, val INT);");
            execute("CREATE TABLE cats (c DATE);");
            execute("INSERT INTO cats VALUES ('2024-01-01'), ('2024-01-02');");
            execute("""
                    INSERT INTO data VALUES
                        ('A', '2024-01-01', 10),
                        ('A', '2024-01-02', 20),
                        ('B', '2024-01-01', 30),
                        ('B', '2024-01-02', 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	2024-01-01T00:00:00.000Z	2024-01-02T00:00:00.000Z
                            A	10	20
                            B	30	40
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithDecimal128Type() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat DECIMAL(20, 2), val INT);");
            execute("CREATE TABLE cats (c DECIMAL(20, 2));");
            execute("INSERT INTO cats VALUES (1.50m), (2.75m);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 1.50m, 10),
                        ('A', 2.75m, 20),
                        ('B', 1.50m, 30),
                        ('B', 2.75m, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .fails(48, "there is no matching operator `IN` with the argument type: DECIMAL(20,2)");
        });
    }

    @Test
    public void testPivotSubqueryWithDecimal16Type() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat DECIMAL(4, 2), val INT);");
            execute("CREATE TABLE cats (c DECIMAL(4, 2));");
            execute("INSERT INTO cats VALUES (1.50m), (2.75m);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 1.50m, 10),
                        ('A', 2.75m, 20),
                        ('B', 1.50m, 30),
                        ('B', 2.75m, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .fails(48, "there is no matching operator `IN` with the argument type: DECIMAL(4,2)");
        });
    }

    @Test
    public void testPivotSubqueryWithDecimal256Type() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat DECIMAL(40, 2), val INT);");
            execute("CREATE TABLE cats (c DECIMAL(40, 2));");
            execute("INSERT INTO cats VALUES (1.50m), (2.75m);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 1.50m, 10),
                        ('A', 2.75m, 20),
                        ('B', 1.50m, 30),
                        ('B', 2.75m, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .fails(48, "there is no matching operator `IN` with the argument type: DECIMAL(40,2)");
        });
    }

    @Test
    public void testPivotSubqueryWithDecimal32Type() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat DECIMAL(9, 2), val INT);");
            execute("CREATE TABLE cats (c DECIMAL(9, 2));");
            execute("INSERT INTO cats VALUES (1.50m), (2.75m);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 1.50m, 10),
                        ('A', 2.75m, 20),
                        ('B', 1.50m, 30),
                        ('B', 2.75m, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .fails(48, "there is no matching operator `IN` with the argument type: DECIMAL(9,2)");
        });
    }

    @Test
    public void testPivotSubqueryWithDecimal64Type() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat DECIMAL(10, 2), val INT);");
            execute("CREATE TABLE cats (c DECIMAL(10, 2));");
            execute("INSERT INTO cats VALUES (1.50m), (2.75m);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 1.50m, 10),
                        ('A', 2.75m, 20),
                        ('B', 1.50m, 30),
                        ('B', 2.75m, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .fails(48, "there is no matching operator `IN` with the argument type: DECIMAL(10,2)");
        });
    }

    @Test
    public void testPivotSubqueryWithDecimal8Type() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat DECIMAL(2, 1), val INT);");
            execute("CREATE TABLE cats (c DECIMAL(2, 1));");
            execute("INSERT INTO cats VALUES (1.5m), (2.5m);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 1.5m, 10),
                        ('A', 2.5m, 20),
                        ('B', 1.5m, 30),
                        ('B', 2.5m, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .fails(48, "there is no matching operator `IN` with the argument type: DECIMAL(2,1)");
        });
    }

    @Test
    public void testPivotSubqueryWithDoubleType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat DOUBLE, val INT);");
            execute("CREATE TABLE cats (c DOUBLE);");
            execute("INSERT INTO cats VALUES (1.5), (2.5);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 1.5, 10),
                        ('A', 2.5, 20),
                        ('B', 1.5, 30),
                        ('B', 2.5, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	1.5	2.5
                            A	10	20
                            B	30	40
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithFewDistinctValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat SYMBOL, val INT);");
            execute("CREATE TABLE cats AS (SELECT 'cat_' || (x%10)::string as c FROM long_sequence(2000000));");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'cat_1', 10),
                        ('A', 'cat_2', 20),
                        ('B', 'cat_1', 30),
                        ('B', 'cat_2', 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	cat_1	cat_2	cat_3	cat_4	cat_5	cat_6	cat_7	cat_8	cat_9	cat_0
                            A	10	20	null	null	null	null	null	null	null	null
                            B	30	40	null	null	null	null	null	null	null	null
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithFloatType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat FLOAT, val INT);");
            execute("CREATE TABLE cats (c FLOAT);");
            execute("INSERT INTO cats VALUES (1.5), (2.5);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 1.5, 10),
                        ('A', 2.5, 20),
                        ('B', 1.5, 30),
                        ('B', 2.5, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	1.5	2.5
                            A	10	20
                            B	30	40
                            """);
            execute("INSERT INTO data VALUES ('A', 0.1, 1), ('B', 0.1, 3)");
            assertQuery("SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT DISTINCT cat FROM data WHERE cat < 1) GROUP BY grp) ORDER BY grp")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	0.1
                            A	1
                            B	3
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithGeoHashType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat GEOHASH(4c), val INT);");
            execute("CREATE TABLE cats (c GEOHASH(4c));");
            execute("INSERT INTO cats VALUES (#u09t), (#u09v);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', #u09t, 10),
                        ('A', #u09v, 20),
                        ('B', #u09t, 30),
                        ('B', #u09v, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .fails(48, "there is no matching operator `IN` with the argument type: GEOHASH(4c)");
            for (String type : new String[]{"GEOHASH(1c)", "GEOHASH(2c)", "GEOHASH(8c)"}) {
                execute("CREATE TABLE data_g (grp SYMBOL, cat " + type + ", val INT)");
                execute("CREATE TABLE cats_g (c " + type + ")");
                execute("INSERT INTO cats_g VALUES (#u09tunqu), (#v09tunqu)");
                assertExceptionNoLeakCheck("SELECT * FROM data_g PIVOT (SUM(val) FOR cat IN (SELECT c FROM cats_g) GROUP BY grp)", 41,
                        "there is no matching operator `IN` with the argument type: " + type.replace(" ", ""));
                execute("DROP TABLE data_g");
                execute("DROP TABLE cats_g");
            }
        });
    }

    @Test
    public void testPivotSubqueryWithUuidType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat UUID, val INT)");
            execute("CREATE TABLE cats (c UUID)");
            execute("INSERT INTO cats VALUES ('11111111-1111-1111-1111-111111111111'), ('22222222-2222-2222-2222-222222222222'), (null)");
            execute("""
                    INSERT INTO data VALUES
                        ('A', '11111111-1111-1111-1111-111111111111', 10), ('A', '22222222-2222-2222-2222-222222222222', 20), ('A', null, 30),
                        ('B', '11111111-1111-1111-1111-111111111111', 100), ('B', null, 300)
                    """);
            assertQuery("SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT c FROM cats) GROUP BY grp) ORDER BY grp")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\t11111111-1111-1111-1111-111111111111\t22222222-2222-2222-2222-222222222222\tNULL
                            A\t10\t20\t30
                            B\t100\tnull\t300
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithIPv4Type() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat IPv4, val INT);");
            execute("CREATE TABLE cats (c IPv4);");
            execute("INSERT INTO cats VALUES ('192.168.1.1'), ('192.168.1.2');");
            execute("""
                    INSERT INTO data VALUES
                        ('A', '192.168.1.1', 10),
                        ('A', '192.168.1.2', 20),
                        ('B', '192.168.1.1', 30),
                        ('B', '192.168.1.2', 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	192.168.1.1	192.168.1.2
                            A	10	20
                            B	30	40
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithIntType() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);
            execute("CREATE TABLE years (y INT);");
            execute("INSERT INTO years VALUES (2000), (2010);");

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        SUM(population)
                        FOR year IN (SELECT y FROM years)
                        GROUP BY country
                    ) ORDER BY country
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            country\t2000\t2010
                            NL\t1005\t1065
                            US\t8579\t8783
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithLong128Type() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat LONG128, val INT);");
            execute("CREATE TABLE cats (c LONG128);");
            execute("INSERT INTO cats VALUES (to_long128(1, 1)), (to_long128(2, 2));");
            execute("""
                    INSERT INTO data VALUES
                        ('A', to_long128(1, 1), 10),
                        ('A', to_long128(2, 2), 20),
                        ('B', to_long128(1, 1), 30),
                        ('B', to_long128(2, 2), 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .fails(48, "there is no matching operator `IN` with the argument type: LONG128");
        });
    }

    @Test
    public void testPivotSubqueryWithLong256Type() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat LONG256, val INT);");
            execute("CREATE TABLE cats (c LONG256);");
            execute("INSERT INTO cats VALUES " +
                    "(to_long256(1, 1, 1, 1)), " +
                    "(to_long256(2, 2, 2, 2));");
            execute("""
                    INSERT INTO data VALUES
                        ('A', to_long256(1, 1, 1, 1), 10),
                        ('A', to_long256(2, 2, 2, 2), 20),
                        ('B', to_long256(1, 1, 1, 1), 30),
                        ('B', to_long256(2, 2, 2, 2), 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .fails(56, "unsupported PIVOT FOR column type: LONG256");
        });
    }

    @Test
    public void testPivotSubqueryWithLongType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat LONG, val INT);");
            execute("CREATE TABLE cats (c LONG);");
            execute("INSERT INTO cats VALUES (1000000000000), (2000000000000);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 1000000000000, 10),
                        ('A', 2000000000000, 20),
                        ('B', 1000000000000, 30),
                        ('B', 2000000000000, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\t1000000000000\t2000000000000
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithManyDistinctValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat SYMBOL, val INT);");
            execute("CREATE TABLE cats AS (SELECT 'cat_' || x::string as c FROM long_sequence(100000));");
            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    )
                    """)
                    .fails(56, "PIVOT produces too many columns: 5001, limit is 5000");
        });
    }

    @Test
    public void testPivotSubqueryWithMultipleForColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sales (region SYMBOL, product SYMBOL, quarter SYMBOL, amount INT);");
            execute("CREATE TABLE products AS (SELECT 'prod_' || x::string as p FROM long_sequence(3));");
            execute("CREATE TABLE quarters AS (SELECT 'Q' || x::string as q FROM long_sequence(2));");
            execute("""
                    INSERT INTO sales VALUES
                        ('East', 'prod_1', 'Q1', 100),
                        ('East', 'prod_1', 'Q2', 150),
                        ('East', 'prod_2', 'Q1', 200),
                        ('East', 'prod_2', 'Q2', 250),
                        ('West', 'prod_1', 'Q1', 300),
                        ('West', 'prod_1', 'Q2', 350),
                        ('West', 'prod_2', 'Q1', 400),
                        ('West', 'prod_2', 'Q2', 450);
                    """);

            assertQuery("""
                    SELECT * FROM sales
                    PIVOT (
                        SUM(amount)
                        FOR product IN (SELECT p FROM products)
                            quarter IN (SELECT q FROM quarters)
                        GROUP BY region
                    ) ORDER BY region
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            region\tprod_1_Q1\tprod_1_Q2\tprod_2_Q1\tprod_2_Q2\tprod_3_Q1\tprod_3_Q2
                            East\t100\t150\t200\t250\tnull\tnull
                            West\t300\t350\t400\t450\tnull\tnull
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithNullIntValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat INT, val INT);");
            execute("CREATE TABLE cats (c INT);");
            execute("INSERT INTO cats VALUES (1), (null);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 1, 10),
                        ('A', null, 20),
                        ('B', 1, 30),
                        ('B', null, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\t1\tNULL
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithNullValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat SYMBOL, val INT);");
            execute("CREATE TABLE cats (c SYMBOL);");
            execute("INSERT INTO cats VALUES ('X'), (null);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'X', 10),
                        ('A', null, 20),
                        ('B', 'X', 30),
                        ('B', null, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tX\tNULL
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithShortType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat SHORT, val INT);");
            execute("CREATE TABLE cats (c SHORT);");
            execute("INSERT INTO cats VALUES (1), (2);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 1, 10),
                        ('A', 2, 20),
                        ('B', 1, 30),
                        ('B', 2, 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\t1\t2
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithStringType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("CREATE TABLE cats (c STRING);");
            execute("INSERT INTO cats VALUES ('X'), ('Y');");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'X', 10),
                        ('A', 'Y', 20),
                        ('B', 'X', 30),
                        ('B', 'Y', 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tX\tY
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithSymbolType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat SYMBOL, val INT);");
            execute("CREATE TABLE cats (c SYMBOL);");
            execute("INSERT INTO cats VALUES ('X'), ('Y');");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'X', 10),
                        ('A', 'Y', 20),
                        ('B', 'X', 30),
                        ('B', 'Y', 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tX\tY
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithTimestampType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat TIMESTAMP, val INT);");
            execute("CREATE TABLE cats (c TIMESTAMP);");
            execute("INSERT INTO cats VALUES ('2024-01-01T00:00:00.000000Z'), ('2024-01-02T00:00:00.000000Z');");
            execute("""
                    INSERT INTO data VALUES
                        ('A', '2024-01-01T00:00:00.000000Z', 10),
                        ('A', '2024-01-02T00:00:00.000000Z', 20),
                        ('B', '2024-01-01T00:00:00.000000Z', 30),
                        ('B', '2024-01-02T00:00:00.000000Z', 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	2024-01-01T00:00:00.000000Z	2024-01-02T00:00:00.000000Z
                            A	10	20
                            B	30	40
                            """);
        });
    }

    @Test
    public void testPivotSubqueryWithVarcharType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat VARCHAR, val INT);");
            execute("CREATE TABLE cats (c VARCHAR);");
            execute("INSERT INTO cats VALUES ('X'), ('Y');");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'X', 10),
                        ('A', 'Y', 20),
                        ('B', 'X', 30),
                        ('B', 'Y', 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR cat IN (SELECT c FROM cats)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tX\tY
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotToTableWithDottedColumnNamesFailsCleanly() throws Exception {
        // Documented limitation: a dotted pivot value yields a display column name that contains a
        // dot (FNCL 2.5), which is not a valid PHYSICAL column name - TableUtils.isValidColumnName
        // rejects '.'. So CREATE TABLE AS SELECT (and a materialized view) over such a pivot cannot
        // materialize the column and must fail cleanly with an "invalid column name" SqlException,
        // never a crash. Operator-token pivot values (in, and) ARE valid physical names and CTAS
        // succeeds - see testPivotToTableWithOperatorTokenColumnNames. The dotted display name still
        // works for plain SELECT and over the wire; only physical persistence is unsupported.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("INSERT INTO data VALUES ('A', 'FNCL 2.5', 10), ('B', 'FNCL 2.5', 30);");
            final String sql = "CREATE TABLE pivoted AS (SELECT * FROM data PIVOT (SUM(val) FOR cat IN ('FNCL 2.5') GROUP BY grp))";
            assertExceptionNoLeakCheck(sql, sql.indexOf('*'), "invalid column name [name=FNCL 2.5");
        });
    }

    @Test
    public void testPivotOverHorizonJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('a', 1, '2024-01-01T00:00:00Z'), ('b', 2, '2024-01-01T00:00:01Z'), ('a', 3, '2024-01-01T00:00:02Z'),
                        ('b', 4, '2024-01-01T00:00:03Z'), ('c', 5, '2024-01-01T00:00:04Z')
                    """);
            execute("CREATE TABLE q (sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO q VALUES ('a', 10.0, '2024-01-01T00:00:00Z'), ('b', 20.0, '2024-01-01T00:00:01Z'), ('a', 30.0, '2024-01-01T00:00:01.5Z')");
            assertQuery("SELECT * FROM t HORIZON JOIN q ON (t.s = q.sym) RANGE FROM 0s TO 1s STEP 1s AS h PIVOT (SUM(px) FOR s IN ('a', 'b'))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb
                            80.0\t80.0
                            """);
            assertQuery("SELECT * FROM t HORIZON JOIN q ON (t.s = q.sym) LIST (0s, 1s) AS h WHERE v > 1 PIVOT (SUM(px), COUNT() FOR s IN ('a', 'b'))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_SUM(px)\ta_COUNT()\tb_SUM(px)\tb_COUNT()
                            60.0\t2\t80.0\t4
                            """);
            assertQuery("SELECT * FROM t HORIZON JOIN q ON (t.s = q.sym) LIST (0s, 1s) AS h PIVOT (AVG(px) FOR s IN ('a', 'b') GROUP BY h.offset) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            h.offset\ta\tb
                            0\t20.0\t20.0
                            1000000\t20.0\t20.0
                            """);
        });
    }

    @Test
    public void testPivotInSubqueryFloatingValuesMatchAsEquals() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DOUBLE, f FLOAT, v LONG)");
            execute("INSERT INTO t VALUES (0.0, 0.0, 1), (-0.0, -0.0, 2), (0.1, 0.5, 4), (0.1 + 1e-12, 0.5, 8), (0.3, 0.25, 16)");
            execute("CREATE TABLE vals (d DOUBLE, f FLOAT)");
            execute("INSERT INTO vals VALUES (0.0, 0.0), (-0.0, -0.0), (0.1, 0.5), (0.1 + 1e-12, 0.5), (0.3, 0.25)");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (SELECT d FROM vals))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            0.0\t0.1\t0.3
                            3\t12\t16
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR f IN (SELECT f FROM vals))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            0.0\t0.5\t0.25
                            3\t12\t16
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (0.0, 0.1, 0.3))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            0.0\t0.1\t0.3
                            3\t12\t16
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (0.1, 0.1 + 1e-12, -0.0))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            0.1\t0.1 + 1e-12\t-(0.0)
                            12\t12\t3
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (SELECT d FROM vals WHERE d > 0.2 OR d < 0.05))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            0.0\t0.3
                            3\t16
                            """);
        });
    }

    @Test
    public void testPivotFillerBindsOnceUnlessItReadsAForKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, v LONG)");
            execute("INSERT INTO t VALUES ('a', 1), ('b', 2), ('a', 4)");
            final AtomicInteger constructionCount = new AtomicInteger();
            registerAdminScalar(new AtomicInteger(SqlExecutionRequirements.NONE), constructionCount);
            try {
                final String[] lists = {"'a', 'c'", "'a', 'c', 'd', 'e', 'f', 'g'"};
                final int[] counts = new int[lists.length];
                for (int i = 0; i < lists.length; i++) {
                    constructionCount.set(0);
                    Misc.free(select("SELECT * FROM t PIVOT (count() + length(admin_scalar()) FOR k IN (" + lists[i] + "))"));
                    counts[i] = constructionCount.get();
                }
                Assert.assertEquals(counts[0], counts[1]);
                for (int i = 0; i < lists.length; i++) {
                    constructionCount.set(0);
                    Misc.free(select("SELECT * FROM t PIVOT (count() + length(admin_scalar()) + length(k) FOR k IN (" + lists[i] + "))"));
                    counts[i] = constructionCount.get();
                }
                Assert.assertEquals(counts[0] + 4, counts[1]);

                final String expected = """
                        a\tc\td
                        3\t1\t1
                        """;
                assertQuery("SELECT * FROM t PIVOT (count() + length(admin_scalar()) FOR k IN ('a', 'c', 'd'))")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                assertQuery("""
                        SELECT count(CASE WHEN k = 'a' THEN 1 END) + length('a') a, count(CASE WHEN k = 'c' THEN 1 END) + length('a') c,
                            count(CASE WHEN k = 'd' THEN 1 END) + length('a') d
                        FROM t
                        """)
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                final String keyed = """
                        a\tc\tdd
                        4\t2\t3
                        """;
                assertQuery("SELECT * FROM t PIVOT (count() + length(admin_scalar()) + length(k) FOR k IN ('a', 'c', 'dd'))")
                        .noRandomAccess()
                        .expectSize()
                        .returns(keyed);
                assertQuery("""
                        SELECT count(CASE WHEN k = 'a' THEN 1 END) + length('a') + length('a') a,
                            count(CASE WHEN k = 'c' THEN 1 END) + length('a') + length('c') c,
                            count(CASE WHEN k = 'dd' THEN 1 END) + length('a') + length('dd') dd
                        FROM t
                        """)
                        .noRandomAccess()
                        .expectSize()
                        .returns(keyed);
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_scalar");
            }
        });
    }

    @Test
    public void testPivotFloatingKeyBindsLinearlyInItsInValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DOUBLE, f FLOAT, l LONG, v LONG)");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (String key : new String[]{"d", "f", "l"}) {
                    final boolean isFloating = !key.equals("l");
                    final int count100 = boundFunctionCount(compiler, inListPivot(key, 100, isFloating));
                    final int count200 = boundFunctionCount(compiler, inListPivot(key, 200, isFloating));
                    final int count400 = boundFunctionCount(compiler, inListPivot(key, 400, isFloating));
                    Assert.assertEquals(key, 2 * (count200 - count100), count400 - count200);
                }
            }
        });
    }

    @Test
    public void testPivotFloatingKeyInListAtColumnLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DOUBLE, v LONG)");
            execute("INSERT INTO t VALUES (0.5, 1), (1.5, 2), (1.5 + 5e-11, 4), (4999.5, 8), (7000.5, 16), (NULL, 32)");
            final String expected = """
                    c0\tc1\tc2\tc4999
                    1\t6\tnull\t8
                    """;
            assertQuery("SELECT c0, c1, c2, c4999 FROM (" + inListPivot("d", 5_000, true) + ")")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("""
                    SELECT sum(CASE WHEN d = 0.5 THEN v END) c0, sum(CASE WHEN d = 1.5 THEN v END) c1,
                        sum(CASE WHEN d = 2.5 THEN v END) c2, sum(CASE WHEN d = 4999.5 THEN v END) c4999
                    FROM t
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testPivotFloatingKeyInValuesOfOtherTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DOUBLE, f FLOAT, v LONG)");
            execute("""
                    INSERT INTO t VALUES (0.0, 0.0, 1), (-0.0, -0.0, 2), (1.0, 1.0, 4), (2.0, 2.0, 8), (3.0, 3.0, 16),
                        (NULL, NULL, 32), (2.00000000005, 2.0, 64)
                    """);
            final String expected = """
                    i\tz\ts\tl\tf\tn
                    3\t3\t4\t72\t16\t32
                    """;
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (0 AS i, 0.0 AS z, 1::short AS s, 2::long AS l, 3::float AS f, NULL AS n))")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("""
                    SELECT sum(CASE WHEN d = 0 THEN v END) i, sum(CASE WHEN d = 0.0 THEN v END) z, sum(CASE WHEN d = 1::short THEN v END) s,
                        sum(CASE WHEN d = 2::long THEN v END) l, sum(CASE WHEN d = 3::float THEN v END) f, sum(CASE WHEN d = NULL THEN v END) n
                    FROM t
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR f IN (0 AS i, 0.0 AS z, 1::short AS s, 2::long AS l, 3::float AS f, NULL AS n))")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("""
                    SELECT sum(CASE WHEN f = 0 THEN v END) i, sum(CASE WHEN f = 0.0 THEN v END) z, sum(CASE WHEN f = 1::short THEN v END) s,
                        sum(CASE WHEN f = 2::long THEN v END) l, sum(CASE WHEN f = 3::float THEN v END) f, sum(CASE WHEN f = NULL THEN v END) n
                    FROM t
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            bindVariableService.clear();
            bindVariableService.setDouble(0, 0.0);
            bindVariableService.setDouble(1, 1.0);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN ($1, $2))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            $1\t$2
                            3\t4
                            """);
            assertQuery("SELECT sum(CASE WHEN d = $1 THEN v END) a, sum(CASE WHEN d = $2 THEN v END) b FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb
                            3\t4
                            """);
        });
    }

    @Test
    public void testPivotFloatingKeyRuntimeConstantInValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DOUBLE, f FLOAT, s SYMBOL, v LONG)");
            execute("""
                    INSERT INTO t VALUES (0.5, 0.5, 'a', 1), (1.5, 1.5, 'a', 2), (1.5, 1.5, 'b', 4), (0.5, 0.5, 'b', 8),
                        (1.50000000005, 1.5, 'a', 16), (2.5, 2.5, 'b', 32), (NULL, NULL, 'a', 64)
                    """);
            final String twoColumns = """
                    a_a\ta_b\tb_a\tb_b
                    1\t8\t18\t4
                    """;
            final String oneColumn = """
                    a\tb
                    9\t22
                    """;
            final String reference = """
                    SELECT sum(CASE WHEN d = 0.5 AND s = 'a' THEN v END) a_a, sum(CASE WHEN d = 0.5 AND s = 'b' THEN v END) a_b,
                        sum(CASE WHEN d = $1 AND s = 'a' THEN v END) b_a, sum(CASE WHEN d = $1 AND s = 'b' THEN v END) b_b
                    FROM t
                    """;
            bindVariableService.clear();
            bindVariableService.setDouble(0, 1.5);
            for (String key : new String[]{"d", "f"}) {
                assertQuery("SELECT * FROM t PIVOT (sum(v) FOR " + key + " IN (0.5 AS a, $1 AS b) s IN ('a' AS a, 'b' AS b))")
                        .noRandomAccess()
                        .expectSize()
                        .returns(twoColumns);
                assertQuery("SELECT * FROM t PIVOT (sum(v) FOR " + key + " IN (0.5 AS a, $1 AS b))")
                        .noRandomAccess()
                        .expectSize()
                        .returns(oneColumn);
            }
            assertQuery(reference).noRandomAccess().expectSize().returns(twoColumns);
            assertQuery("SELECT sum(CASE WHEN d = 0.5 THEN v END) a, sum(CASE WHEN d = $1 THEN v END) b FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .returns(oneColumn);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (0.5, $1) s IN ('a', 'b'))")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("keyFunctions: [__pivot_snap([d,0.5,$0::double])]")
                    .withBatchPlanContaining("keys: [__pivot_snap(d, 0.5, $1) AS d, s]")
                    .returns("""
                            0.5_a\t0.5_b\t$1_a\t$1_b
                            1\t8\t18\t4
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (0.5, 1.5) s IN ('a', 'b'))")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("keyFunctions: [__pivot_snap([d,0.5,1.5])]")
                    .withBatchPlanContaining("keys: [__pivot_snap(d, 0.5, 1.5) AS d, s]")
                    .returns("""
                            0.5_a\t0.5_b\t1.5_a\t1.5_b
                            1\t8\t18\t4
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (0.5, now()::long::double) s IN ('a', 'b'))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            0.5_a\t0.5_b\tnow()::long::double_a\tnow()::long::double_b
                            1\t8\tnull\tnull
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (0.0, 1.2e-10, $1))")
                    .fails(45, "PIVOT IN values 0.0 and 1.2E-10 are too close to tell apart");

            // the same compiled query over new values: = finds the key 1.50000000005 equal to both IN values
            try (RecordCursorFactory factory = select("SELECT * FROM t PIVOT (sum(v) FOR d IN (0.5 AS a, $1 AS b) s IN ('a' AS a, 'b' AS b))")) {
                for (double value : new double[]{1.5, 2.5, 0.5, Double.NaN, 1.50000000005}) {
                    bindVariableService.setDouble(0, value);
                    final StringSink expected = new StringSink();
                    printSql(reference, expected);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                    }
                }
            }
        });
    }

    @Test
    public void testPivotFloatingKeyRejectsRuntimeConstantInValuesTooCloseToTellApart() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f (d DOUBLE, r FLOAT, v LONG)");
            execute("""
                    INSERT INTO f VALUES (1.5, 1.5, 1), (1.50000000005, 1.5, 100), (2.5, 2.5, 10_000), (NULL, NULL, 1_000_000),
                        (0.0, 0.0, 10), (1e-10, 1e-10, 1_000), (1.9e-10, 1.9e-10, 100_000)
                    """);
            final String apart = null;
            for (String key : new String[]{"d", "r"}) {
                final String pivot = "SELECT * FROM f PIVOT (sum(v) FOR " + key + " IN ($1 AS x, $2 AS y))";
                final String reference = "SELECT sum(CASE WHEN " + key + " = $1 THEN v END) x, sum(CASE WHEN " + key + " = $2 THEN v END) y FROM f";
                final int position = pivot.indexOf("$2");
                // a DOUBLE equals both 1.5 and 1.5000000001, no FLOAT does
                final String nearOneAndHalf = key.equals("d") ? "PIVOT IN values 1.5 and 1.5000000001 are too close to tell apart" : apart;
                try (RecordCursorFactory factory = select(pivot)) {
                    assertPivotSnap(factory, reference, 1.5, 2.5, apart, position);
                    assertPivotSnap(factory, reference, 0.0, 1.9e-10, "PIVOT IN values 0.0 and 1.9E-10 are too close to tell apart", position);
                    assertPivotSnap(factory, reference, 1.5, 1.5, apart, position);
                    assertPivotSnap(factory, reference, 1.5, 1.5000000001, nearOneAndHalf, position);
                    assertPivotSnap(factory, reference, Double.NaN, 1.5, apart, position);
                    assertPivotSnap(factory, reference, 1.9e-10, 0.0, "PIVOT IN values 1.9E-10 and 0.0 are too close to tell apart", position);
                    assertPivotSnap(factory, reference, 2.5, 1.5, apart, position);
                }
                final String mixed = "SELECT * FROM f PIVOT (sum(v) FOR " + key + " IN (0.0 AS x, $2 AS y))";
                final String mixedReference = "SELECT sum(CASE WHEN " + key + " = 0.0 AND true THEN v END) x, sum(CASE WHEN " + key + " = $2 THEN v END) y FROM f";
                try (RecordCursorFactory factory = select(mixed)) {
                    assertPivotSnap(factory, mixedReference, Double.NaN, 1.5, apart, mixed.indexOf("$2"));
                    assertPivotSnap(factory, mixedReference, Double.NaN, 1.9e-10, "PIVOT IN values 0.0 and 1.9E-10 are too close to tell apart", mixed.indexOf("$2"));
                    assertPivotSnap(factory, mixedReference, Double.NaN, 0.0, apart, mixed.indexOf("$2"));
                }
                final String constants = "SELECT * FROM f PIVOT (sum(v) FOR " + key + " IN (0.0 AS x, 1.9e-10 AS y))";
                assertQuery(constants).fails(constants.indexOf("1.9e-10"), "PIVOT IN values 0.0 and 1.9E-10 are too close to tell apart");
            }
        });
    }

    @Test
    public void testPivotSnapCall() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f (d DOUBLE, r FLOAT, v LONG)");
            execute("INSERT INTO f VALUES (1.5, 1.5, 1), (1.50000000005, 1.50000000005, 2), (NULL, NULL, 3), (2.5, 2.5, 4)");
            assertQuery("SELECT __pivot_snap(d, 1.5, NULL::double, 1.5000000000) d, __pivot_snap(r, 2.5::float) r FROM f")
                    .expectSize()
                    .returns("""
                            d\tr
                            1.5\t1.5
                            1.5\t1.5
                            null\tnull
                            2.5\t2.5
                            """);
            assertQuery("SELECT __pivot_snap(d) FROM f").fails(7, "__pivot_snap expects a key and IN values");
            assertQuery("SELECT __pivot_snap(v, 1.5) FROM f").fails(20, "FLOAT or DOUBLE key expected");
            assertQuery("SELECT __pivot_snap(d, 1) FROM f").fails(23, "FLOAT or DOUBLE IN value expected");
            assertQuery("SELECT __pivot_snap(d, d) FROM f").fails(23, "constant expected");
            assertQuery("SELECT __pivot_snap(d, 0.0, 1.9e-10) FROM f").fails(28, "PIVOT IN values 0.0 and 1.9E-10 are too close to tell apart");
        });
    }

    @Test
    public void testPivotFloatingKeyRejectsInValuesTooCloseToTellApart() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DOUBLE, f FLOAT, v LONG)");
            execute("INSERT INTO t VALUES (0.0, 0.0, 4), (6e-11, 6e-11, 1), (1.2e-10, 1.2e-10, 2), (2.0000001e-10, 2.0000001e-10, 8)");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (0.0, 1.2e-10))")
                    .fails(45, "PIVOT IN values 0.0 and 1.2E-10 are too close to tell apart");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (1.2e-10, 0.0))")
                    .fails(49, "PIVOT IN values 1.2E-10 and 0.0 are too close to tell apart");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (0.0, 2e-10))")
                    .fails(45, "PIVOT IN values 0.0 and 2.0E-10 are too close to tell apart");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (2e-10, 0.0))")
                    .fails(47, "PIVOT IN values 2.0E-10 and 0.0 are too close to tell apart");
            // the computed middle of the two misses the one DOUBLE that equals both, 2e-10
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (1e-10, 3e-10))")
                    .fails(47, "PIVOT IN values 1.0E-10 and 3.0E-10 are too close to tell apart");
            assertQuery("SELECT 2e-10 = 1e-10 a, 2e-10 = 3e-10 b, 1e-10 = 3e-10 c")
                    .expectSize()
                    .returns("""
                            a\tb\tc
                            true\ttrue\tfalse
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR f IN (0.0, 1.9e-10))")
                    .fails(45, "PIVOT IN values 0.0 and 1.9E-10 are too close to tell apart");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR f IN (0.0, 1.99999988792e-10))")
                    .fails(45, "PIVOT IN values 0.0 and 1.99999988792E-10 are too close to tell apart");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR f IN (0.0, 1.9999999439600002e-10))")
                    .fails(45, "PIVOT IN values 0.0 and 1.9999999439600002E-10 are too close to tell apart");
            final String apart = """
                    a\tb
                    5\t10
                    """;
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (0.0 AS a, 2.0000001e-10 AS b))")
                    .noRandomAccess()
                    .expectSize()
                    .returns(apart);
            assertQuery("SELECT sum(CASE WHEN d = 0.0 THEN v END) a, sum(CASE WHEN d = 2.0000001e-10 THEN v END) b FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .returns(apart);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR f IN (0.0 AS a, 2e-10 AS b))")
                    .noRandomAccess()
                    .expectSize()
                    .returns(apart);
            assertQuery("SELECT sum(CASE WHEN f = 0.0 THEN v END) a, sum(CASE WHEN f = 2e-10 THEN v END) b FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .returns(apart);
            execute("CREATE TABLE vals (d DOUBLE)");
            execute("INSERT INTO vals VALUES (0.0), (1.2e-10)");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (SELECT d FROM vals))")
                    .fails(40, "PIVOT IN values 0.0 and 1.2E-10 are too close to tell apart");
            execute("CREATE TABLE apart (d DOUBLE)");
            execute("INSERT INTO apart VALUES (NULL), (0.0), (NULL), (-0.0), (2.0000001e-10)");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (SELECT d FROM apart))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            NULL\t0.0\t2.0000001E-10
                            null\t5\t10
                            """);
            assertQuery("SELECT sum(CASE WHEN d = NULL THEN v END) a, sum(CASE WHEN d = 0.0 THEN v END) b, sum(CASE WHEN d = 2.0000001e-10 THEN v END) c FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb\tc
                            null\t5\t10
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (9007199254740992 AS a, 9007199254740993 AS b))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb
                            null\tnull
                            """);
        });
    }

    @Test
    public void testPivotInTextValuesOfTemporalKeyReadAsInstants() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tt (g SYMBOL, ts TIMESTAMP, ns TIMESTAMP_NS, dt DATE, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tt VALUES
                        ('g1', '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000000Z', '2024-01-01T00:00:00.000Z', 1),
                        ('g1', '2024-01-05T10:00:00.000000Z', '2024-01-05T10:00:00.000000000Z', '2024-01-05T10:00:00.000Z', 2),
                        ('g2', '2024-01-07T10:00:00.000000Z', '2024-01-07T10:00:00.000000000Z', '2024-01-07T10:00:00.000Z', 4),
                        ('g3', '2024-02-01T10:00:00.000000Z', '2024-02-01T10:00:00.000000000Z', '2024-02-01T10:00:00.000Z', 8)
                    """);
            for (String key : new String[]{"ts", "ns", "dt"}) {
                final String one = """
                        g\tc
                        g1\t1
                        """;
                assertQuery("SELECT * FROM tt PIVOT (count() c FOR " + key + " IN ('2024-01' AS a) GROUP BY g)")
                        .expectSize()
                        .returns(one.replace("\tc", "\ta_c"));
                // SYMBOL and VARCHAR text reads as STRING text does
                for (String cast : new String[]{"::SYMBOL", "::VARCHAR"}) {
                    assertQuery("SELECT * FROM tt PIVOT (count() c FOR " + key + " IN ('2024-01'" + cast + " AS a) GROUP BY g)")
                            .expectSize()
                            .returns(one.replace("\tc", "\ta_c"));
                    assertQuery("SELECT * FROM tt PIVOT (count() FOR " + key + " IN ('2024-01'" + cast + " AS a, '2024-02'" + cast + " AS b) GROUP BY g)")
                            .expectSize()
                            .returns("""
                                    g\ta\tb
                                    g1\t1\t0
                                    """);
                }
                assertQuery("SELECT g, count() c FROM tt WHERE " + key + " = '2024-01' GROUP BY g")
                        .expectSize()
                        .returns(one);
                final String two = """
                        g\ta\tb
                        g1\t1\t0
                        """;
                assertQuery("SELECT * FROM tt PIVOT (count() FOR " + key + " IN ('2024-01' AS a, '2024-02' AS b) GROUP BY g)")
                        .expectSize()
                        .returns(two);
                assertQuery("SELECT g, count(CASE WHEN " + key + " = '2024-01' THEN 1 END) a, count(CASE WHEN " + key + " = '2024-02' THEN 1 END) b FROM tt "
                        + "WHERE " + key + " = '2024-01' OR " + key + " = '2024-02' GROUP BY g")
                        .expectSize()
                        .returns(two);
                assertQuery("SELECT * FROM tt PIVOT (sum(x) FOR " + key + " IN ('2024-01-05T10:00:00', '2024-01'))")
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                2024-01-05T10:00:00\t2024-01
                                2\t1
                                """);
                bindVariableService.clear();
                bindVariableService.setStr(0, "2024-01");
                assertQuery("SELECT * FROM tt PIVOT (count() c FOR " + key + " IN ($1 AS a) GROUP BY g)")
                        .expectSize()
                        .returns(one.replace("\tc", "\ta_c"));
                assertQuery("SELECT g, count() c FROM tt WHERE " + key + " = $1 GROUP BY g")
                        .expectSize()
                        .returns(one);
                // an IN value reads as = reads it, which reports interval text as such for a TIMESTAMP
                final String intervalError = key.equals("dt") ? "Invalid date [str=2024-01-01;1d]" : "not a timestamp, use IN keyword with intervals";
                final String equality = "SELECT * FROM tt WHERE " + key + " = '2024-01-01;1d'";
                assertQuery(equality).fails(equality.indexOf('\''), intervalError);
                final String query = "SELECT * FROM tt PIVOT (sum(x) FOR " + key + " IN ('2024-01-01;1d'))";
                assertQuery(query).fails(query.indexOf('\''), intervalError);
                final String count = "SELECT * FROM tt PIVOT (count() FOR " + key + " IN ('2024-01', '2024-01-01;1d'))";
                assertQuery(count).fails(count.lastIndexOf("'2024"), intervalError);
            }
            // a DATE key reads the epoch milliseconds and zone names = reads: 1704067200000 is 2024-01-01
            assertQuery("SELECT * FROM tt PIVOT (count() c FOR dt IN ('1704067200000' AS a, '2024-01-05 10:00:00UTC' AS b) GROUP BY g)")
                    .expectSize()
                    .returns("""
                            g\ta_c\tb_c
                            g1\t1\t1
                            """);
            assertQuery("SELECT g, count(CASE WHEN dt = '1704067200000' THEN 1 END) a_c, count(CASE WHEN dt = '2024-01-05 10:00:00UTC' THEN 1 END) b_c "
                    + "FROM tt WHERE dt = '1704067200000' OR dt = '2024-01-05 10:00:00UTC' GROUP BY g")
                    .expectSize()
                    .returns("""
                            g\ta_c\tb_c
                            g1\t1\t1
                            """);
            assertQuery("SELECT * FROM tt PIVOT (count() FOR ts IN (SELECT '2024-01' FROM long_sequence(1)))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            2024-01
                            1
                            """);
            assertQuery("SELECT * FROM tt PIVOT (count() FOR ts IN ('2024-01-01T00:00:00.000000001' AS a, '2024-01-05T10:00:00.000000000' AS b))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb
                            0\t1
                            """);
            assertQuery("SELECT count(CASE WHEN ts = '2024-01-01T00:00:00.000000001' THEN 1 END) a, count(CASE WHEN ts = '2024-01-05T10:00:00.000000000' THEN 1 END) b FROM tt")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb
                            0\t1
                            """);
        });
    }

    @Test
    public void testPivotInTextValuesOfTemporalKeyReadAsEqualsReadsThem() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE n (dt DATE, ts TIMESTAMP, ns TIMESTAMP_NS, x LONG)");
            execute("""
                    INSERT INTO n VALUES ('2024-01-01', '2024-01-01', '2024-01-01', 1), (NULL, NULL, NULL, 2), (NULL, NULL, NULL, 4),
                        ('2024-01-01T00:00:00.001', '2024-01-01T00:00:00.000001', '2024-01-01T00:00:00.000000001', 8)
                    """);
            final String[] texts = {
                    "not a time", "2024-01-01;1d", "2024-01", "2024-01-01", "2024-01-01T00:00:00.001", "2024-01-01T00:00:00.0001",
                    "2024-01-01T00:00:00.000001", "2024-01-01T00:00:00.0000001", "2024-01-01T00:00:00.000000001", "", null
            };
            for (String key : new String[]{"dt", "ts", "ns"}) {
                for (String text : texts) {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, text);
                    final String cells = "sum(CASE WHEN " + key + " = $1 THEN x END) a, sum(CASE WHEN " + key + " = '2024-01-01T00:00:00' THEN x END) b";
                    assertSameOutcome("n PIVOT (sum(x) FOR " + key + " IN ($1 AS a, '2024-01-01T00:00:00' AS b))", "SELECT " + cells + " FROM n");
                    assertSameOutcome("n PIVOT (sum(x) FOR " + key + " IN ($1 AS a, '2024-01-01T00:00:00' AS b) GROUP BY x) ORDER BY x",
                            "SELECT x, " + cells + " FROM n WHERE " + key + " = $1 OR " + key + " = '2024-01-01T00:00:00' GROUP BY x ORDER BY x");
                    assertSameOutcome("n PIVOT (sum(x) FOR " + key + " IN ($1 AS a))", "SELECT sum(CASE WHEN " + key + " = $1 THEN x END) a FROM n");
                    if (text == null) {
                        continue;
                    }
                    // the parser turns CASE WHEN key = constant into a switch, which reports errors of its own
                    final String literal = "'" + text + "'";
                    final String literalCell = "sum(CASE WHEN " + key + " = " + literal + " AND true THEN x END) a";
                    final String literalCells = literalCell + ", sum(CASE WHEN " + key + " = '2024-01-01T00:00:00' AND true THEN x END) b";
                    assertSameOutcome("n PIVOT (sum(x) FOR " + key + " IN (" + literal + " AS a, '2024-01-01T00:00:00' AS b))", "SELECT " + literalCells + " FROM n");
                    assertSameOutcome("n PIVOT (sum(x) FOR " + key + " IN (" + literal + " AS a, '2024-01-01T00:00:00' AS b) GROUP BY x) ORDER BY x",
                            "SELECT x, " + literalCells + " FROM n WHERE " + key + " = " + literal + " OR " + key + " = '2024-01-01T00:00:00' GROUP BY x ORDER BY x");
                    assertSameOutcome("n PIVOT (sum(x) FOR " + key + " IN (" + literal + " AS a) GROUP BY x) ORDER BY x",
                            "SELECT x, " + literalCell + " FROM n WHERE " + key + " = " + literal + " GROUP BY x ORDER BY x");
                    // = folds over a constant key, which then is the value the text spells
                    final String constantKey = "'2024-01-01'::TIMESTAMP";
                    assertSameOutcome("n PIVOT (sum(x) FOR " + constantKey + " IN (" + literal + " AS a, '2024-01-01T00:00:00' AS b))",
                            "SELECT sum(CASE WHEN " + constantKey + " = " + literal + " AND true THEN x END) a, "
                                    + "sum(CASE WHEN " + constantKey + " = '2024-01-01T00:00:00' AND true THEN x END) b FROM n");
                    // a value an IN sub-query returns fails at the sub-query
                    final String subquery = "n PIVOT (sum(x) FOR " + key + " IN (SELECT " + literal + " FROM long_sequence(1)))";
                    Assert.assertEquals(subquery, outcome("SELECT " + literalCell + " FROM n").replace("error at " + literal, "error at SELECT"), outcome(subquery));
                }
            }
        });
    }

    @Test
    public void testPivotRuntimeConstantInValueOfLoneForColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, k VARCHAR, n STRING, v LONG)");
            execute("INSERT INTO t VALUES ('a', 'a', 'a', 1), ('b', 'b', 'b', 2), ('a', 'a', 'a', 4), ('c', 'c', 'c', 8), (NULL, NULL, NULL, 16)");
            final String expected = """
                    x\ty
                    5\t2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "a");
            for (String key : new String[]{"s", "k", "n"}) {
                assertQuery("SELECT * FROM t PIVOT (sum(v) FOR " + key + " IN ($1 AS x, 'b' AS y))")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                assertQuery("SELECT sum(CASE WHEN " + key + " = $1 THEN v END) x, sum(CASE WHEN " + key + " = 'b' THEN v END) y FROM t")
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
            try (RecordCursorFactory factory = select("SELECT * FROM t PIVOT (sum(v) FOR s IN ($1 AS x, 'b' AS y))")) {
                for (String value : new String[]{"c", "b", null, "z"}) {
                    bindVariableService.setStr(0, value);
                    final StringSink expectedSink = new StringSink();
                    printSql("SELECT sum(CASE WHEN s = $1 THEN v END) x, sum(CASE WHEN s = 'b' THEN v END) y FROM t", expectedSink);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor(expectedSink, cursor, factory.getMetadata(), true, new StringSink());
                    }
                }
            }
        });
    }

    @Test
    public void testPivotInListValueReadsNoColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DOUBLE, s SYMBOL, v LONG)");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (v))").fails(40, "Invalid column: v");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (0.5, v + 1) s IN ('a'))").fails(45, "Invalid column: v");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (rnd_double()))").fails(40, "constant expected");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR s IN ('a', (SELECT max(s) FROM t)))").fails(46, "constant expected");
        });
    }

    @Test
    public void testPivotInSubqueryValuesCompareAtTheirOwnType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, ns TIMESTAMP_NS, d DATE, sym SYMBOL, i INT, l LONG, v LONG)");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000000Z', '2024-01-01T00:00:00.000Z', '1', 1, 1, 1),
                        ('2024-01-01T00:00:00.001000Z', '2024-01-01T00:00:00.000000123Z', '2024-01-01T00:00:00.001Z', '2', 2, 2, 10),
                        ('2024-01-01T00:00:00.000001Z', '2024-01-01T00:00:00.000001000Z', '2024-01-02T00:00:00.000Z', '01', 3, 3_000_000_000, 100)
                    """);
            execute("CREATE TABLE ns_vals (x TIMESTAMP_NS)");
            execute("INSERT INTO ns_vals VALUES ('2024-01-01T00:00:00.000000000Z'), ('2024-01-01T00:00:00.000000123Z'), ('2024-01-01T00:00:00.001000000Z')");
            execute("CREATE TABLE ts_vals (x TIMESTAMP)");
            execute("INSERT INTO ts_vals VALUES ('2024-01-01T00:00:00.000000Z'), ('2024-01-01T00:00:00.000001Z')");
            execute("CREATE TABLE d_vals (x DATE)");
            execute("INSERT INTO d_vals VALUES ('2024-01-01T00:00:00.000Z'), ('2024-01-01T00:00:00.001Z')");
            execute("CREATE TABLE s_vals (x STRING)");
            execute("INSERT INTO s_vals VALUES ('1'), ('01'), ('2')");
            execute("CREATE TABLE i_vals (x INT)");
            execute("INSERT INTO i_vals VALUES (1), (3), (NULL)");
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR ts IN (SELECT x FROM ns_vals))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            2024-01-01T00:00:00.000000000Z\t2024-01-01T00:00:00.000000123Z\t2024-01-01T00:00:00.001000000Z
                            1\tnull\t10
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR ts IN (SELECT x FROM d_vals))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            2024-01-01T00:00:00.000Z\t2024-01-01T00:00:00.001Z
                            1\t10
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR ns IN (SELECT x FROM ts_vals))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000001Z
                            1\t100
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR d IN (SELECT x FROM ts_vals))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000001Z
                            1\tnull
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT x FROM s_vals))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            1\t01\t2
                            1\t100\t10
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR i IN (SELECT x FROM s_vals))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            1\t01\t2
                            1\t1\t10
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(v) FOR l IN (SELECT x FROM i_vals))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            1\t3\tNULL
                            1\tnull\tnull
                            """);
        });
    }

    @Test
    public void testPivotInputWhereBindsAsSelect() throws Exception {
        configOverrideUseWithinLatestByOptimisation();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, g GEOHASH(2c), v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE k (s SYMBOL, g GEOHASH(2c), v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE picks (sym SYMBOL)");
            final String rows = """
                    VALUES
                        ('a', #u3, 1, '2024-01-01T00:00:00Z'), ('b', #u3, 2, '2024-01-01T00:00:01Z'), ('c', #u3, 3, '2024-01-01T00:00:02Z'),
                        ('a', #u4, 4, '2024-01-01T00:00:03Z'), ('b', #u3, 5, '2024-01-02T00:00:04Z'), ('c', #u4, 6, '2024-01-02T00:00:05Z')
                    """;
            execute("INSERT INTO t " + rows);
            execute("INSERT INTO k " + rows);
            execute("INSERT INTO picks VALUES ('a'), ('c')");
            assertPivotInputAsSelect(
                    "SELECT * FROM t WHERE s IN ('a', 'b') AND s IN (SELECT sym FROM picks)",
                    "SELECT * FROM t WHERE s IN (SELECT sym FROM picks) PIVOT (sum(v) FOR s IN ('a', 'b'))",
                    "SELECT sum(CASE WHEN s = 'a' THEN v END) a, sum(CASE WHEN s = 'b' THEN v END) b FROM t WHERE s IN (SELECT sym FROM picks)"
            );
            assertPivotInputAsSelect(
                    "SELECT * FROM k WHERE s IN ('a', 'b') AND s IN (SELECT sym FROM picks) LATEST ON ts PARTITION BY s",
                    "SELECT * FROM k WHERE s IN (SELECT sym FROM picks) LATEST ON ts PARTITION BY s PIVOT (sum(v) FOR s IN ('a', 'b'))",
                    """
                            SELECT sum(CASE WHEN s = 'a' THEN v END) a, sum(CASE WHEN s = 'b' THEN v END) b
                            FROM (SELECT * FROM k WHERE s IN ('a', 'b') AND s IN (SELECT sym FROM picks) LATEST ON ts PARTITION BY s)
                            """
            );
            assertPivotInputAsSelect(
                    "SELECT * FROM t WHERE s IN ('a', 'b') AND g WITHIN (#u3) LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE g WITHIN (#u3) LATEST ON ts PARTITION BY s PIVOT (sum(v) FOR s IN ('a', 'b'))",
                    """
                            SELECT sum(CASE WHEN s = 'a' THEN v END) a, sum(CASE WHEN s = 'b' THEN v END) b
                            FROM (SELECT * FROM t WHERE s IN ('a', 'b') AND g WITHIN (#u3) LATEST ON ts PARTITION BY s)
                            """
            );
            final String within = "SELECT * FROM t WHERE g WITHIN (#u3) AND g WITHIN (#u4) LATEST ON ts PARTITION BY s";
            assertQuery(within).fails(24, "Multiple 'within' expressions not supported");
            assertQuery(within + " PIVOT (sum(v) FOR s IN ('a', 'b'))").fails(24, "Multiple 'within' expressions not supported");
        });
    }

    @Test
    public void testPivotOverLatestOn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE k (s SYMBOL, g INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO k VALUES
                        ('a', 1, 1, '2024-01-01T00:00:00Z'), ('b', 1, 2, '2024-01-01T00:00:01Z'), ('a', 2, 3, '2024-01-01T00:00:02Z'),
                        ('a', 2, 4, '2024-01-01T00:00:03Z'), ('b', 3, 5, '2024-01-01T00:00:04Z')
                    """);
            assertQuery("SELECT * FROM k LATEST ON ts PARTITION BY g PIVOT (SUM(v) FOR s IN ('a', 'b') GROUP BY g) ORDER BY g")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            g\ta\tb
                            1\tnull\t2
                            2\t4\tnull
                            3\tnull\t5
                            """);
            assertQuery("SELECT * FROM k LATEST ON ts PARTITION BY s, g PIVOT (SUM(v) FOR s IN ('a', 'b'))")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            a\tb
                            5\t7
                            """);
        });
    }

    @Test
    public void testPivotOverLatestOnOfJoinFiltersBeforeLatestOn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, g INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE q (sym SYMBOL, px DOUBLE, qts TIMESTAMP) TIMESTAMP(qts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('a', 1, 1, '2024-01-01T00:00:00Z'), ('b', 1, 2, '2024-01-01T00:00:01Z'), ('c', 2, 3, '2024-01-01T00:00:02Z'),
                        ('a', 2, 4, '2024-01-01T00:00:03Z'), ('c', 1, 5, '2024-01-01T00:00:04Z'), ('b', 2, 6, '2024-01-02T00:00:00Z')
                    """);
            execute("""
                    INSERT INTO q VALUES
                        ('a', 10.0, '2024-01-01T00:00:00Z'), ('b', 20.0, '2024-01-01T00:00:01Z'), ('c', 30.0, '2024-01-01T00:00:02Z'),
                        ('a', 40.0, '2024-01-01T00:00:03Z'), ('d', 50.0, '2024-01-01T00:00:04Z')
                    """);
            assertQuery("SELECT * FROM t JOIN q ON t.s = q.sym LATEST ON ts PARTITION BY g PIVOT (sum(px) FOR s IN ('a', 'b'))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Group By           |       |       1 |
                            |  1 | └─Group By         |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |  3 |     ├─Latest By    |       |       1 |
                            |* 4 |     │ └─Table Scan | t     |       1 |
                            |  5 |     └─Hash Build   |       |       1 |
                            |  6 |       └─Table Scan | q     |       1 |
                            ---------------------------------------------
                            
                              0 - values: [first_not_null(switch(s, 'a', sum(px), NaN)) AS a, first_not_null(switch(s, 'b', sum(px), NaN)) AS b]
                              1 - keys: [t.s]
                                  values: [sum(q.px) AS sum(px)]
                              2 - condition: t.s = q.sym
                              3 - keys: [g]
                                  timestamp: ts
                              4 - filter: t.s IN ('a', 'b')
                                  order: ts desc
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [first_not_null(case([sum(px),NaN,s,switch(s,'a',sum(px),NaN)])),first_not_null(case([sum(px),NaN,s,switch(s,'b',sum(px),NaN)]))]
                                GroupBy vectorized: false
                                  keys: [s]
                                  values: [sum(q.px)]
                                    Hash Join Light
                                      condition: q.sym=t.s
                                      symbolKeyJoin: true
                                        LatestByAllFiltered
                                          jit: true
                                            Row backward scan
                                              filter: s in [a,b]
                                            Frame backward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: q
                            """)
                    .returns("""
                            a\tb
                            null\t40.0
                            """);
            assertQuery("SELECT * FROM t JOIN q ON t.s = q.sym WHERE v > 0 LATEST ON ts PARTITION BY g PIVOT (sum(px) FOR sym IN ('a', 'b'))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Group By             |       |       1 |
                            |  1 | └─Group By           |       |       1 |
                            |* 2 |   └─Hash Join        |       |       1 |
                            |* 3 |     ├─Filter         |       |       1 |
                            |  4 |     │ └─Latest By    |       |       1 |
                            |* 5 |     │   └─Table Scan | t     |       1 |
                            |  6 |     └─Hash Build     |       |       1 |
                            |* 7 |       └─Table Scan   | q     |       1 |
                            -----------------------------------------------
                            
                              0 - values: [first_not_null(switch(sym, 'a', sum(px), NaN)) AS a, first_not_null(switch(sym, 'b', sum(px), NaN)) AS b]
                              1 - keys: [q.sym]
                                  values: [sum(q.px) AS sum(px)]
                                  groups: by build row where join keys are unique and far apart
                              2 - condition: t.s = q.sym
                              3 - filter: t.s IN ('a', 'b')
                              4 - keys: [g]
                                  timestamp: ts
                              5 - filter: t.v > 0
                                  order: ts desc
                              7 - filter: q.sym IN ('a', 'b')
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [first_not_null(case([sum(px),NaN,sym,switch(sym,'a',sum(px),NaN)])),first_not_null(case([sum(px),NaN,sym,switch(sym,'b',sum(px),NaN)]))]
                                GroupBy vectorized: false
                                  keys: [sym]
                                  values: [sum(q.px)]
                                    Hash Join Light
                                      condition: q.sym=t.s
                                      symbolKeyJoin: true
                                        LatestByAllFiltered
                                          jit: true
                                            Row backward scan
                                              filter: 0<v
                                            Frame backward scan on: t
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: sym in [a,b]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: q
                            """)
                    .returns("""
                            a\tb
                            null\t20.0
                            """);
            assertQuery("""
                    SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW
                    LATEST ON ts PARTITION BY g PIVOT (sum(px) FOR s IN ('a', 'b'))
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Group By           |       |       1 |
                            |  1 | └─Group By         |       |       1 |
                            |* 2 |   └─Window Join    |       |       1 |
                            |  3 |     ├─Latest By    |       |       1 |
                            |* 4 |     │ └─Table Scan | t     |       1 |
                            |  5 |     └─Table Scan   | q     |       1 |
                            ---------------------------------------------
                            
                              0 - values: [first_not_null(switch(s, 'a', sum(px), NaN)) AS a, first_not_null(switch(s, 'b', sum(px), NaN)) AS b]
                              1 - keys: [s]
                                  values: [sum(sum(px)) AS sum(px)]
                              2 - range: between 1s preceding and current row
                                  prevailing: include
                                  condition: s = sym
                                  values: [sum(px) AS sum(px)]
                              3 - keys: [g]
                                  timestamp: ts
                              4 - filter: s IN ('a', 'b')
                                  order: ts desc
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [first_not_null(case([sum(px),NaN,s,switch(s,'a',sum(px),NaN)])),first_not_null(case([sum(px),NaN,s,switch(s,'b',sum(px),NaN)]))]
                                GroupBy vectorized: false
                                  keys: [s]
                                  values: [sum(sum(px))]
                                    Window Fast Join
                                      vectorized: true
                                      symbol: s=sym
                                      window lo: 1000000 preceding (include prevailing)
                                      window hi: current row
                                        LatestByAllFiltered
                                          jit: true
                                            Row backward scan
                                              filter: s in [a,b]
                                            Frame backward scan on: t
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: q
                            """)
                    .returns("""
                            a\tb
                            null\t40.0
                            """);
            assertQuery("""
                    SELECT * FROM t HORIZON JOIN q ON (t.s = q.sym) LIST (0s, 1s) AS h
                    LATEST ON ts PARTITION BY g PIVOT (sum(px) FOR s IN ('a', 'b'))
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Group By           |       |       1 |
                            |  1 | └─Group By         |       |       1 |
                            |* 2 |   └─Horizon Join   |       |       1 |
                            |  3 |     ├─Latest By    |       |       1 |
                            |* 4 |     │ └─Table Scan | t     |       1 |
                            |  5 |     └─Table Scan   | q     |       1 |
                            ---------------------------------------------
                            
                              0 - values: [first_not_null(switch(s, 'a', sum(px), NaN)) AS a, first_not_null(switch(s, 'b', sum(px), NaN)) AS b]
                              1 - keys: [t.s]
                                  values: [sum(q.px) AS sum(px)]
                              2 - offsets: [0s, 1s]
                                  condition: t.s = q.sym
                              3 - keys: [g]
                                  timestamp: ts
                              4 - filter: t.s IN ('a', 'b')
                                  order: ts desc
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [first_not_null(case([sum(px),NaN,s,switch(s,'a',sum(px),NaN)])),first_not_null(case([sum(px),NaN,s,switch(s,'b',sum(px),NaN)]))]
                                Horizon Join offsets: 2
                                  keys: [s]
                                  values: [sum(q.px)]
                                    LatestByAllFiltered
                                      jit: true
                                        Row backward scan
                                          filter: s in [a,b]
                                        Frame backward scan on: t
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: q
                            """)
                    .returns("""
                            a\tb
                            null\t80.0
                            """);
            assertSqlCursors(
                    """
                            SELECT sum(CASE WHEN s = 'a' AND sym = 'a' THEN px END) a_a, sum(CASE WHEN s = 'a' AND sym = 'b' THEN px END) a_b,
                                sum(CASE WHEN s = 'b' AND sym = 'a' THEN px END) b_a, sum(CASE WHEN s = 'b' AND sym = 'b' THEN px END) b_b
                            FROM (SELECT * FROM t JOIN q ON t.s = q.sym WHERE s IN ('a', 'b') AND sym IN ('a', 'b') LATEST ON ts PARTITION BY g)
                            """,
                    "SELECT * FROM t JOIN q ON t.s = q.sym LATEST ON ts PARTITION BY g PIVOT (sum(px) FOR s IN ('a', 'b') sym IN ('a', 'b'))"
            );
            assertQuery("SELECT * FROM t RIGHT JOIN q ON t.s = q.sym LATEST ON ts PARTITION BY g PIVOT (sum(px) FOR s IN ('a', 'b'))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Group By             |       |       1 |
                            |  1 | └─Group By           |       |       1 |
                            |* 2 |   └─Hash Join        |       |       1 |
                            |* 3 |     ├─Filter         |       |       1 |
                            |  4 |     │ └─Latest By    |       |       1 |
                            |  5 |     │   └─Table Scan | t     |       1 |
                            |  6 |     └─Hash Build     |       |       1 |
                            |* 7 |       └─Table Scan   | q     |       1 |
                            -----------------------------------------------
                            
                              0 - values: [first_not_null(switch(s, 'a', sum(px), NaN)) AS a, first_not_null(switch(s, 'b', sum(px), NaN)) AS b]
                              1 - keys: [t.s]
                                  values: [sum(q.px) AS sum(px)]
                              2 - condition: t.s = q.sym
                              3 - filter: t.s IN ('a', 'b')
                              4 - keys: [g]
                                  timestamp: ts
                              5 - order: ts desc
                              7 - filter: q.sym IN ('a', 'b')
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [first_not_null(case([sum(px),NaN,s,switch(s,'a',sum(px),NaN)])),first_not_null(case([sum(px),NaN,s,switch(s,'b',sum(px),NaN)]))]
                                GroupBy vectorized: false
                                  keys: [s]
                                  values: [sum(q.px)]
                                    Hash Join Light
                                      condition: q.sym=t.s
                                      symbolKeyJoin: true
                                        Filter filter: s in [a,b]
                                            LatestByAllFiltered
                                                Row backward scan
                                                Frame backward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: q
                            """)
                    .returns("""
                            a\tb
                            null\t20.0
                            """);
            assertQuery("""
                    SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW
                    WHERE false PIVOT (sum(px) FOR s IN ('a', 'b'))
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------
                            | Id | Operation      | Workers |
                            ---------------------------------
                            |  0 | Group By       |       1 |
                            |  1 | └─Group By     |       1 |
                            |  2 |   └─Empty Scan |       1 |
                            ---------------------------------
                            
                              0 - values: [first_not_null(switch(s, 'a', sum(px), NaN)) AS a, first_not_null(switch(s, 'b', sum(px), NaN)) AS b]
                              1 - keys: [s]
                                  values: [sum(sum(px)) AS sum(px)]
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [first_not_null(case([sum(px),NaN,s,switch(s,'a',sum(px),NaN)])),first_not_null(case([sum(px),NaN,s,switch(s,'b',sum(px),NaN)]))]
                                GroupBy vectorized: false
                                  keys: [s]
                                  values: [sum(sum(px))]
                                    Empty table
                            """)
                    .returns("""
                            a\tb
                            null\tnull
                            """);
            assertExceptionNoLeakCheck("SELECT * FROM t HORIZON JOIN q ON (t.s = q.sym) LIST (0s, 1s) AS h PIVOT (sum(px) FOR sym IN ('a', 'b'))",
                    86, "PIVOT FOR key of HORIZON JOIN can only reference left-hand side columns");
            assertExceptionNoLeakCheck("SELECT * FROM t HORIZON JOIN q ON (t.s = q.sym) LIST (0s, 1s) AS h PIVOT (sum(px) FOR nosuch IN ('a', 'b'))",
                    86, "Invalid column: nosuch");
            assertExceptionNoLeakCheck("SELECT * FROM t HORIZON JOIN q ON (t.s = q.sym) LIST (0s, 1s) AS h PIVOT (sum(px) FOR concat(s, sym) IN ('aa', 'bb'))",
                    96, "PIVOT FOR key of HORIZON JOIN can only reference left-hand side columns");
            assertExceptionNoLeakCheck("SELECT * FROM t HORIZON JOIN q ON (t.s = q.sym) LIST (0s, 1s) AS h PIVOT (sum(px) FOR s IN ('a', 'b') sym IN ('a', 'b'))",
                    102, "PIVOT FOR key of HORIZON JOIN can only reference left-hand side columns");
        });
    }

    @Test
    public void testPivotToTableWithOperatorTokenColumnNames() throws Exception {
        // Operator-token pivot values now yield clean physical column names, so CREATE TABLE AS
        // SELECT succeeds (the old "in"-with-quotes name was rejected as invalid) and the columns
        // remain addressable via quoted identifiers.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, cat STRING, val INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'in', 10),
                        ('A', 'and', 20),
                        ('B', 'in', 30),
                        ('B', 'and', 40);
                    """);
            execute("""
                    CREATE TABLE pivoted AS (
                        SELECT * FROM data
                        PIVOT (SUM(val) FOR cat IN ('in', 'and') GROUP BY grp)
                    );
                    """);
            assertQuery("""
                    SELECT grp, "in", "and" FROM pivoted ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	in	and
                            A	10	20
                            B	30	40
                            """);
        });
    }

    @Test
    public void testPivotViewAcceptsAdministrativeFunctionOutsideInSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final String functionName = "admin_cursor";
            final ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories = new ObjList<>();
            TableFunctionTestUtils.register(
                    engine,
                    functionName,
                    SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT,
                    factories
            );
            try {
                // Only a PIVOT IN subquery runs while the view compiler derives a view's columns. Every other
                // subquery of a view runs when the view is read, as its reader, including the subqueries that the
                // PIVOT holds next to its IN subquery: those in its aggregate and in its FOR expression.
                final String count = "(SELECT count() FROM " + functionName + "())";
                execute("""
                        CREATE VIEW v_agg AS (
                            SELECT * FROM data
                            PIVOT (SUM(CASE WHEN val > %s THEN val ELSE 0 END) FOR cat IN (SELECT cat FROM data))
                        )""".formatted(count));
                execute("""
                        CREATE VIEW v_for AS (
                            SELECT * FROM data
                            PIVOT (SUM(val) FOR CASE WHEN val > %s THEN cat ELSE 'z' END IN (SELECT cat FROM data))
                        )""".formatted(count));
                execute("""
                        CREATE VIEW v_pivot AS (
                            SELECT * FROM data WHERE val > %s
                            PIVOT (SUM(val) FOR cat IN (SELECT cat FROM data))
                        )""".formatted(count));
                execute("CREATE VIEW v_where AS (SELECT * FROM data WHERE val > " + count + ")");
                for (String view : new String[]{"v_agg", "v_for", "v_pivot", "v_where"}) {
                    execute("COMPILE VIEW " + view);
                }
                drainViewQueue();
                assertQuery("SELECT view_name, view_status, invalidation_reason FROM views() ORDER BY view_name")
                        .noLeakCheck()
                        .returns("""
                                view_name\tview_status\tinvalidation_reason
                                v_agg\tvalid\t
                                v_for\tvalid\t
                                v_pivot\tvalid\t
                                v_where\tvalid\t
                                """);
                for (String view : new String[]{"v_agg", "v_for", "v_pivot"}) {
                    assertQuery("SELECT * FROM " + view)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    a
                                    42
                                    """);
                }
                assertQuery("SELECT * FROM v_where")
                        .noLeakCheck()
                        .returns("""
                                cat\tval
                                a\t42
                                """);
            } finally {
                TableFunctionTestUtils.unregister(engine, functionName);
            }
        });
    }

    @Test
    public void testPivotWindowFrame() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, 1_000_000), ('b', 2, 2_000_000), ('a', 3, 3_000_000), ('b', 4, 4_000_000), ('a', 5, 5_000_000)");
            assertQuery("SELECT * FROM t PIVOT (SUM(sum(v) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) FOR s IN ('a', 'b'))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb
                            15.0\t10.0
                            """);
            assertQuery("SELECT * FROM t PIVOT (SUM(sum(v) OVER (ORDER BY ts)) FOR s IN ('a', 'b'))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb
                            22.0\t13.0
                            """);
            assertQuery("""
                    SELECT * FROM t PIVOT (
                        SUM(row_number() OVER (PARTITION BY s ORDER BY ts)) r1, SUM(row_number() OVER (PARTITION BY s ORDER BY ts)) r2
                        FOR s IN ('a', 'b')
                    )""")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_r1\ta_r2\tb_r1\tb_r2
                            6\t6\t3\t3
                            """);
        });
    }

    @Test
    public void testPivotWindowJoinBooleanMeasure() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinTables();
            execute("CREATE TABLE qb (sym SYMBOL, bp BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO qb VALUES ('a', false, 1_000_000), ('a', true, 2_500_000), ('b', true, 3_500_000)");
            // The windows of v = 2 and v = 5 are empty: first and last skip them, and a cell with no rows reads false.
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN qb ON (t.s = qb.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    PIVOT (first(bp) f, last(bp) l FOR s IN ('a', 'b', 'c'))
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_f\ta_l\tb_f\tb_l\tc_f\tc_l
                            false\ttrue\ttrue\ttrue\tfalse\tfalse
                            """);
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN qb ON (t.s = qb.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    PIVOT (first(bp) f, last(bp) l FOR s IN ('a', 'b') GROUP BY v)
                    ORDER BY v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\ta_f\ta_l\tb_f\tb_l
                            1\tfalse\tfalse\tfalse\tfalse
                            2\tfalse\tfalse\tfalse\tfalse
                            3\ttrue\ttrue\tfalse\tfalse
                            4\tfalse\tfalse\ttrue\ttrue
                            5\tfalse\tfalse\tfalse\tfalse
                            """);
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN qb ON (t.s = qb.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    PIVOT (count() > 1 FOR s IN ('a', 'b', 'c'))
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb\tc
                            true\tfalse\tfalse
                            """);
        });
    }

    @Test
    public void testPivotWindowJoinErrors() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinTables();
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW PIVOT (sum(px) FOR sym IN ('a', 'b'))", 115, "WINDOW join cannot reference right table non-aggregate column: sym");
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW LATEST ON ts PARTITION BY s PIVOT (sum(px) FOR sym IN ('a', 'b'))",
                    143, "WINDOW join cannot reference right table non-aggregate column: sym");
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW WHERE false PIVOT (sum(px) FOR sym IN ('a', 'b'))",
                    127, "WINDOW join cannot reference right table non-aggregate column: sym");
            execute("CREATE TABLE u (s SYMBOL, w INT)");
            execute("INSERT INTO u VALUES ('a', 1), ('b', 2)");
            assertExceptionNoLeakCheck("SELECT * FROM t JOIN u ON t.s = u.s WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW PIVOT (sum(px) FOR sym IN ('a', 'b'))",
                    135, "WINDOW join cannot reference right table non-aggregate column: sym");
            assertExceptionNoLeakCheck("SELECT * FROM t JOIN u ON t.s = u.s WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW LATEST ON ts PARTITION BY s PIVOT (sum(px) FOR sym IN ('a', 'b'))",
                    163, "WINDOW join cannot reference right table non-aggregate column: sym");
            assertExceptionNoLeakCheck("SELECT * FROM t JOIN u ON t.s = u.s WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW PIVOT (sum(px) FOR w + px IN (1, 2))",
                    139, "WINDOW join cannot reference right table non-aggregate column: px");
            execute("CREATE TABLE us (s SYMBOL, sym SYMBOL)");
            assertExceptionNoLeakCheck("SELECT * FROM t JOIN us ON t.s = us.s WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW PIVOT (sum(px) FOR sym IN ('a', 'b'))",
                    137, "Ambiguous column [name=sym]");
            // a joined master binds before the slaves, as master binds it and as the WINDOW JOIN alone binds it, unless
            // the FOR filter must reject a slave read before the LATEST ON of the joined master
            final String inputs = "(SELECT nope1, s, ts FROM t) t JOIN u ON t.s = u.s WINDOW JOIN (SELECT nope2, sym, px, ts FROM q) q ON (t.s = q.sym) "
                    + "RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW";
            assertExceptionNoLeakCheck("SELECT t.s, sum(q.px) FROM " + inputs, 35, "Invalid column: nope1");
            assertExceptionNoLeakCheck("SELECT * FROM " + inputs + " PIVOT (sum(px) FOR s IN ('a', 'b'))", 22, "Invalid column: nope1");
            assertExceptionNoLeakCheck("SELECT * FROM " + inputs + " LATEST ON ts PARTITION BY s PIVOT (sum(px) FOR s IN ('a', 'b'))", 85, "Invalid column: nope2");
        });
    }

    @Test
    public void testPivotWindowJoinOverJoinedMaster() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinTables();
            execute("CREATE TABLE u (s SYMBOL, w INT)");
            execute("INSERT INTO u VALUES ('a', 1), ('b', 2)");
            final String pivot = """
                    SELECT * FROM t JOIN u ON t.s = u.s
                    WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW
                    PIVOT (sum(px) FOR w IN (1, 2))
                    """;
            assertSqlCursors("""
                    SELECT sum(CASE WHEN w = 1 THEN px END) "1", sum(CASE WHEN w = 2 THEN px END) "2"
                    FROM (
                        SELECT w, sum(px) px FROM t JOIN u ON t.s = u.s
                        WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW
                    )
                    """, pivot);
            assertQuery(pivot)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            1\t2
                            250.0\t45.0
                            """);
        });
    }

    @Test
    public void testPivotWindowJoinGroupByMasterRow() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinTables();
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW
                    PIVOT (sum(px) FOR s IN ('a', 'b') GROUP BY v)
                    ORDER BY v
                    """)
                    .expectSize()
                    .returns("""
                            v\ta\tb
                            1\t10.0\tnull
                            2\tnull\t20.0
                            3\t140.0\tnull
                            4\tnull\t25.0
                            5\t100.0\tnull
                            """);
        });
    }

    @Test
    public void testPivotWindowJoinLong256Measures() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinTables();
            execute("CREATE TABLE ql (sym SYMBOL, l LONG256, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ql VALUES
                        ('a', 0x8000000000000000000000000000000000000000000000000000000000000001, 1_000_000),
                        ('b', 0x018000000000000000, 2_000_000),
                        ('a', NULL, 3_000_000),
                        ('a', 0x02, 5_000_000)
                    """);
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN ql ON (t.s = ql.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    PIVOT (sum(l) tot, first(l) f, last(l) la FOR s IN ('a', 'b') GROUP BY v)
                    ORDER BY v
                    """)
                    .expectSize()
                    .returns("""
                            v\ta_tot\ta_f\ta_la\tb_tot\tb_f\tb_la
                            1\t0x8000000000000000000000000000000000000000000000000000000000000001\t0x8000000000000000000000000000000000000000000000000000000000000001\t0x8000000000000000000000000000000000000000000000000000000000000001\t\t\t
                            2\t\t\t\t0x018000000000000000\t0x018000000000000000\t0x018000000000000000
                            3\t\t\t\t\t\t
                            4\t\t\t\t\t\t
                            5\t0x02\t0x02\t0x02\t\t\t
                            """);
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN ql ON (t.s = ql.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    PIVOT (sum(l) tot, first(l) f, last(l) la FOR s IN ('a', 'b'))
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_tot\ta_f\ta_la\tb_tot\tb_f\tb_la
                            0x8000000000000000000000000000000000000000000000000000000000000003\t0x8000000000000000000000000000000000000000000000000000000000000001\t0x02\t0x018000000000000000\t0x018000000000000000\t0x018000000000000000
                            """);
        });
    }

    @Test
    public void testPivotWindowJoinMergesMasterRows() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinTables();
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW
                    PIVOT (sum(px) total, count() c, min(px) lo, max(px) hi, first(px) f, last(px) l, avg(px) av FOR s IN ('a', 'b'))
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_total\ta_c\ta_lo\ta_hi\ta_f\ta_l\ta_av\tb_total\tb_c\tb_lo\tb_hi\tb_f\tb_l\tb_av
                            250.0\t5\t10.0\t100.0\t10.0\t100.0\t50.0\t45.0\t3\t5.0\t20.0\t20.0\t5.0\t15.0
                            """);
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    WHERE v > 1
                    PIVOT (sum(px) / count(px) FOR s IN ('a', 'b') GROUP BY v % 2)
                    ORDER BY 1
                    """)
                    .expectSize()
                    .returns("""
                            v % 2\ta\tb
                            0\tnull\t12.5
                            1\t65.0\tnull
                            """);
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW PIVOT (avg(px) * 2 FOR s IN ('a', 'b'))", 103, "PIVOT over WINDOW JOIN supports avg, first and last only as direct measures");
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW PIVOT (count_distinct(sym) FOR s IN ('a', 'b'))", 103, "PIVOT over WINDOW JOIN supports only sum, count, min, max, avg, first and last aggregates");
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW PIVOT (count_distinct(px) FOR s IN ('a', 'b'))", 103, "there is no matching function `count_distinct` with the argument types: (DOUBLE)");
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW PIVOT (max(px, px) FOR s IN ('a', 'b'))", 103, "PIVOT over WINDOW JOIN supports only sum, count, min, max, avg, first and last aggregates");
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW PIVOT (last(px, px) FOR s IN ('a', 'b'))", 103, "PIVOT over WINDOW JOIN supports only sum, count, min, max, avg, first and last aggregates");
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW PIVOT (first_not_null(px) FOR s IN ('a', 'b'))", 103, "PIVOT over WINDOW JOIN supports only sum, count, min, max, avg, first and last aggregates");
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW PIVOT (count() FOR count IN (1))", 115, "Invalid column: count");
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW PIVOT (avg(px) FOR sum IN (1))", 115, "Invalid column: sum");
        });
    }

    @Test
    public void testPivotWindowJoinAggregatesTakeTheNamesOfTheirMeasures() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinTables();
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW
                    PIVOT (sum(px) total, max(px) hi, first(px) f, count() c FOR s IN ('a', 'b'))
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("values: [sum(total),max(hi),first_not_null(f),sum(count),")
                    .withBatchPlanContaining("values: [sum(total) AS total, max(hi) AS hi, first_not_null(f) AS f, sum(count) AS c,")
                    .returns("""
                            a_total\ta_hi\ta_f\ta_c\tb_total\tb_hi\tb_f\tb_c
                            250.0\t100.0\t10.0\t5\t45.0\t20.0\t20.0\t3
                            """);
        });
    }

    @Test
    public void testPivotWindowJoinFirstLastReadTheEmptinessOfTheirOwnWindow() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinTables();
            execute("CREATE TABLE u (s SYMBOL, w LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO u VALUES ('b', 7, 3_500_000)");
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    WINDOW JOIN u ON (t.s = u.s) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    PIVOT (sum(px) p, first(u.w) f, last(u.w) l FOR t.s IN ('a', 'b'))
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_p\ta_f\ta_l\tb_p\tb_f\tb_l
                            140.0\tnull\tnull\t25.0\t7\t7
                            """);
        });
    }

    @Test
    public void testPivotWindowJoinMergesNullsAndTypes() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinTables();
            execute("CREATE TABLE qn (sym SYMBOL, px DOUBLE, ip INT, lp LONG, sp SHORT, fp FLOAT, bp BOOLEAN, dp DECIMAL(10, 2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO qn VALUES
                        ('a', NULL, 1, 1, 1, 1.5, true, 1.25m, 1_000_000),
                        ('b', 7, 5, 6, 7, 3.5, true, 3.75m, 2_000_000),
                        ('a', 100, NULL, 4, 3, 2.5, false, 2.50m, 3_000_000)
                    """);
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN qn ON (t.s = qn.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    PIVOT (first(px) f, last(px) l, avg(ip) ai, avg(lp) al, avg(sp) ash, avg(fp) af FOR s IN ('a', 'b'))
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_f\ta_l\ta_ai\ta_al\ta_ash\ta_af\tb_f\tb_l\tb_ai\tb_al\tb_ash\tb_af
                            null\t100.0\t1.0\t2.5\t2.0\t2.0\t7.0\t7.0\t5.0\t6.0\t7.0\t3.5
                            """);
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN qn ON (t.s = qn.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING PIVOT (avg(bp) FOR s IN ('a', 'b'))", 124, "PIVOT over WINDOW JOIN supports avg only over DOUBLE, FLOAT, INT, LONG and SHORT values");
            assertExceptionNoLeakCheck("SELECT * FROM t WINDOW JOIN qn ON (t.s = qn.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING PIVOT (avg(dp) FOR s IN ('a', 'b'))", 124, "PIVOT over WINDOW JOIN supports avg only over DOUBLE, FLOAT, INT, LONG and SHORT values");
        });
    }

    @Test
    public void testPivotWindowJoinNarrowIntegerMeasure() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinTables();
            execute("CREATE TABLE qs (sym SYMBOL, sp SHORT, bp BYTE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO qs VALUES ('a', 0, 0, 1_000_000), ('b', 7, 7, 2_000_000), ('a', 3, 3, 3_000_000), ('b', -4, -4, 4_500_000)");
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN qs ON (t.s = qs.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    PIVOT (first(sp) f, last(bp) l FOR s IN ('a', 'b') GROUP BY v)
                    ORDER BY v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\ta_f\ta_l\tb_f\tb_l
                            1\t0\t0\tnull\tnull
                            2\tnull\tnull\t7\t7
                            3\t3\t3\tnull\tnull
                            4\tnull\tnull\tnull\tnull
                            5\tnull\tnull\tnull\tnull
                            """);
            assertQuery("""
                    SELECT * FROM t
                    WINDOW JOIN qs ON (t.s = qs.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    PIVOT (first(sp) f, last(bp) l FOR s IN ('a', 'b'))
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_f\ta_l\tb_f\tb_l
                            0\t3\t7\t7
                            """);
        });
    }

    @Test
    public void testPivotWindowOrderByExpressionErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertExceptionNoLeakCheck("SELECT * FROM t PIVOT (SUM(lag(v) OVER (ORDER BY ts + 0)) FOR s IN ('a', 'b'))", 52, "Invalid column: +");
            assertExceptionNoLeakCheck("SELECT * FROM t PIVOT (SUM(lag(v) OVER (ORDER BY abs(v))) FOR s IN ('a', 'b'))", 49, "Invalid column: abs");
            assertExceptionNoLeakCheck(
                    "SELECT * FROM t PIVOT (SUM(lag(v) OVER (PARTITION BY s ORDER BY ts)) + SUM(v) FOR s IN ('a', 'b'))",
                    23,
                    "Aggregate over window function cannot be combined with other terms. Use a sub-query."
            );
        });
    }

    @Test
    public void testPivotWindowSpecErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertExceptionNoLeakCheck("SELECT * FROM t PIVOT (SUM(sum(v) OVER zz) FOR s IN ('a', 'b'))", 39, "window 'zz' is not defined");
            assertExceptionNoLeakCheck(
                    "SELECT * FROM t PIVOT (SUM(sum(v) OVER (PARTITION BY row_number() OVER ())) FOR s IN ('a', 'b'))",
                    53,
                    "window function is not allowed in PARTITION BY clause"
            );
        });
    }

    @Test
    public void testPivotWithAliasedAggregate() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population) as total
                    FOR
                        year IN (2000, 2010, 2020)
                    GROUP BY country
                ) order by country;
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Sort             |        |       1 |
                        |  1 | └─Group By       |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | cities |       1 |
                        --------------------------------------------
                        
                          0 - keys: [country]
                          1 - keys: [country]
                              values: [first_not_null(switch(year, 2000, total, null)) AS 2000_total, first_not_null(switch(year, 2010, total, null)) AS 2010_total, first_not_null(switch(year, 2020, total, null)) AS 2020_total]
                          2 - keys: [country, year]
                              values: [sum(population) AS total]
                          3 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [country]
                            GroupBy vectorized: false
                              keys: [country]
                              values: [first_not_null(case([total,nullL,year])),first_not_null(case([total,nullL,year])),first_not_null(case([total,nullL,year]))]
                                Async JIT Group By workers: 1
                                  keys: [country,year]
                                  values: [sum(population)]
                                  filter: year in [2000,2010,2020]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("country\t2000_total\t2010_total\t2020_total\n", """
                        country\t2000_total\t2010_total\t2020_total
                        NL\t1005\t1065\t1158
                        US\t8579\t8783\t9510
                        """);
    }

    @Test
    public void testPivotWithAllNullColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sparse (grp SYMBOL, cat SYMBOL, val INT);");
            execute("""
                    INSERT INTO sparse VALUES
                        ('G1', 'A', 10),
                        ('G1', 'B', null),
                        ('G2', 'A', 20),
                        ('G2', 'B', null);
                    """);

            assertQuery("""
                    SELECT * FROM sparse
                    PIVOT (
                        SUM(val), count(val)
                        FOR cat IN ('A', 'B')
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp	A_SUM(val)	A_count(val)	B_SUM(val)	B_count(val)
                            G1	10	1	null	0
                            G2	20	1	null	0
                            """);
        });
    }

    @Test
    public void testPivotWithApproxCountDistinctEmptyCellsCaseMode() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    approx_count_distinct(population) AS acd
                    FOR
                        year IN (2020, 2030)
                        country IN ('NL', 'US')
                    GROUP BY name
                ) ORDER BY name;
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .returns("name\t2020_NL_acd\t2020_US_acd\t2030_NL_acd\t2030_US_acd\n", """
                        name	2020_NL_acd	2020_US_acd	2030_NL_acd	2030_US_acd
                        Amsterdam	1	0	0	0
                        New York City	0	1	0	0
                        Seattle	0	1	0	0
                        """);
    }

    @Test
    public void testPivotWithCTEAndKeyedAsOfJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlSensors);
            execute(dmlSensors);

            String query = """
                    WITH A AS (
                    sensors
                    PIVOT (
                        avg(int_value)
                        FOR sensor_name IN (select distinct sensor_name FROM sensors where sensor_name like 'i%' ORDER BY sensor_name)
                        GROUP BY timestamp, vehicle_id
                    ) order by timestamp,vehicle_id
                    ), B AS (
                    sensors
                    PIVOT (
                        last(str_value)
                        FOR sensor_name IN (select distinct sensor_name FROM sensors where sensor_name like 's%' ORDER BY sensor_name)
                        GROUP BY timestamp, vehicle_id
                    )
                    order by timestamp,vehicle_id
                    ) select * from A asof join B ON (vehicle_id) LIMIT 10
                    ;""";

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------------------
                            |  Id | Operation                 | Table   | Workers |
                            -------------------------------------------------------
                            |   0 | Limit                     |         |       1 |
                            |   1 | └─Projection              |         |       1 |
                            |*  2 |   └─Asof Join Sweep       |         |       1 |
                            |   3 |     ├─Sort                |         |       1 |
                            |   4 |     │ └─Stream Group By   |         |       1 |
                            |   5 |     │   └─Stream Group By |         |       1 |
                            |*  6 |     │     └─Table Scan    | sensors |       1 |
                            |   7 |     └─Sort                |         |       1 |
                            |   8 |       └─Stream Group By   |         |       1 |
                            |   9 |         └─Stream Group By |         |       1 |
                            |* 10 |           └─Table Scan    | sensors |       1 |
                            -------------------------------------------------------
                            
                               0 - limit: 10
                               1 - columns: [A.timestamp, A.vehicle_id, A.i000, A.i001, A.i002, A.i003, A.i004, A.i005, A.i006, A.i007, A.i008, A.i009, B.timestamp AS timestamp1, B.vehicle_id AS vehicle_id1, B.s000, B.s001, B.s002, B.s003, B.s004, B.s005, B.s006, B.s007, B.s008, B.s009]
                               2 - condition: A.vehicle_id = B.vehicle_id
                               3 - keys: [A.timestamp, A.vehicle_id]
                               4 - keys: [timestamp, vehicle_id]
                                   values: [first_not_null(switch(sensor_name, 'i000', avg(int_value), NaN)) AS i000, first_not_null(switch(sensor_name, 'i001', avg(int_value), NaN)) AS i001, first_not_null(switch(sensor_name, 'i002', avg(int_value), NaN)) AS i002, first_not_null(switch(sensor_name, 'i003', avg(int_value), NaN)) AS i003, first_not_null(switch(sensor_name, 'i004', avg(int_value), NaN)) AS i004, first_not_null(switch(sensor_name, 'i005', avg(int_value), NaN)) AS i005, first_not_null(switch(sensor_name, 'i006', avg(int_value), NaN)) AS i006, first_not_null(switch(sensor_name, 'i007', avg(int_value), NaN)) AS i007, first_not_null(switch(sensor_name, 'i008', avg(int_value), NaN)) AS i008, first_not_null(switch(sensor_name, 'i009', avg(int_value), NaN)) AS i009]
                               5 - keys: [timestamp, vehicle_id, sensor_name]
                                   values: [avg(int_value) AS avg(int_value)]
                               6 - filter: sensor_name IN ('i000', 'i001', 'i002', 'i003', 'i004', 'i005', 'i006', 'i007', 'i008', 'i009')
                               7 - keys: [B.timestamp, B.vehicle_id]
                               8 - keys: [timestamp, vehicle_id]
                                   values: [first_not_null(switch(sensor_name, 's000', last(str_value), null)) AS s000, first_not_null(switch(sensor_name, 's001', last(str_value), null)) AS s001, first_not_null(switch(sensor_name, 's002', last(str_value), null)) AS s002, first_not_null(switch(sensor_name, 's003', last(str_value), null)) AS s003, first_not_null(switch(sensor_name, 's004', last(str_value), null)) AS s004, first_not_null(switch(sensor_name, 's005', last(str_value), null)) AS s005, first_not_null(switch(sensor_name, 's006', last(str_value), null)) AS s006, first_not_null(switch(sensor_name, 's007', last(str_value), null)) AS s007, first_not_null(switch(sensor_name, 's008', last(str_value), null)) AS s008, first_not_null(switch(sensor_name, 's009', last(str_value), null)) AS s009]
                               9 - keys: [timestamp, vehicle_id, sensor_name]
                                   values: [last(str_value) AS last(str_value)]
                              10 - filter: sensor_name IN ('s000', 's001', 's002', 's003', 's004', 's005', 's006', 's007', 's008', 's009')
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .withPlan("""
                            Limit value: 10 skip-rows-max: 0 take-rows-max: 10
                                SelectedRecord
                                    AsOf Join Light
                                      condition: B.vehicle_id=A.vehicle_id
                                        Encode sort
                                          keys: [timestamp, vehicle_id]
                                            Stream Group By
                                              segmentKey: timestamp
                                              keys: [timestamp,vehicle_id]
                                              values: [first_not_null(case([avg(int_value),NaN,sensor_name,switch(sensor_name,'i000',avg(int_value),NaN)])),first_not_null(case([avg(int_value),NaN,sensor_name,switch(sensor_name,'i001',avg(int_value),NaN)])),first_not_null(case([avg(int_value),NaN,sensor_name,switch(sensor_name,'i002',avg(int_value),NaN)])),first_not_null(case([avg(int_value),NaN,sensor_name,switch(sensor_name,'i003',avg(int_value),NaN)])),first_not_null(case([avg(int_value),NaN,sensor_name,switch(sensor_name,'i004',avg(int_value),NaN)])),first_not_null(case([avg(int_value),NaN,sensor_name,switch(sensor_name,'i005',avg(int_value),NaN)])),first_not_null(case([avg(int_value),NaN,sensor_name,switch(sensor_name,'i006',avg(int_value),NaN)])),first_not_null(case([avg(int_value),NaN,sensor_name,switch(sensor_name,'i007',avg(int_value),NaN)])),first_not_null(case([avg(int_value),NaN,sensor_name,switch(sensor_name,'i008',avg(int_value),NaN)])),first_not_null(case([avg(int_value),NaN,sensor_name,switch(sensor_name,'i009',avg(int_value),NaN)]))]
                                                Async Stream Group By workers: 1
                                                  segmentKey: timestamp
                                                  keys: [timestamp,vehicle_id,sensor_name]
                                                  values: [avg(int_value)]
                                                  filter: sensor_name in [i000,i001,i002,i003,i004,i005,i006,i007,i008,i009]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: sensors
                                        Encode sort light
                                          keys: [timestamp, vehicle_id]
                                            GroupBy vectorized: false
                                              keys: [timestamp,vehicle_id]
                                              values: [first_not_null(case([last(str_value),null,sensor_name,switch(sensor_name,'s000',last(str_value),null)])),first_not_null(case([last(str_value),null,sensor_name,switch(sensor_name,'s001',last(str_value),null)])),first_not_null(case([last(str_value),null,sensor_name,switch(sensor_name,'s002',last(str_value),null)])),first_not_null(case([last(str_value),null,sensor_name,switch(sensor_name,'s003',last(str_value),null)])),first_not_null(case([last(str_value),null,sensor_name,switch(sensor_name,'s004',last(str_value),null)])),first_not_null(case([last(str_value),null,sensor_name,switch(sensor_name,'s005',last(str_value),null)])),first_not_null(case([last(str_value),null,sensor_name,switch(sensor_name,'s006',last(str_value),null)])),first_not_null(case([last(str_value),null,sensor_name,switch(sensor_name,'s007',last(str_value),null)])),first_not_null(case([last(str_value),null,sensor_name,switch(sensor_name,'s008',last(str_value),null)])),first_not_null(case([last(str_value),null,sensor_name,switch(sensor_name,'s009',last(str_value),null)]))]
                                                Async Group By workers: 1
                                                  keys: [timestamp,vehicle_id,sensor_name]
                                                  values: [last(str_value)]
                                                  filter: sensor_name in [s000,s001,s002,s003,s004,s005,s006,s007,s008,s009]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: sensors
                            """)
                    .returns("""
                            timestamp	vehicle_id	i000	i001	i002	i003	i004	i005	i006	i007	i008	i009	timestamp1	vehicle_id1	s000	s001	s002	s003	s004	s005	s006	s007	s008	s009
                            2025-01-01T00:00:00.000000Z	AAA000	null	856.0	366.0	25.0	-475.0	29.0	373.0	-998.0	-881.0	-6.0	2025-01-01T00:00:00.000000Z	AAA000	val_-48	val_-516	val_-972	val_-714	val_-703	val_481	val_512	val_116	val_97	val_-405
                            2025-01-01T00:00:00.000000Z	AAA001	698.0	859.0	-893.0	716.0	51.0	-57.0	-16.0	886.0	-904.0	-727.0	2025-01-01T00:00:00.000000Z	AAA001	val_-964	val_-305	val_-171	val_-104	val_-279	val_198	val_-769	val_-127	val_228	val_-723
                            2025-01-01T00:00:00.000000Z	AAA002	388.0	86.0	339.0	697.0	-508.0	57.0	518.0	3.0	504.0	-951.0	2025-01-01T00:00:00.000000Z	AAA002	val_-914	val_-752	val_-747	val_-973	val_-842	val_-300	val_928	val_-463	val_-319	val_638
                            2025-01-01T00:00:00.000000Z	AAA003	64.0	717.0	-360.0	-248.0	694.0	10.0	778.0	-602.0	-476.0	-364.0	2025-01-01T00:00:00.000000Z	AAA003	val_394	val_-835	val_263	val_-54	val_-908	val_705	val_-703	val_-393	val_-933	val_841
                            2025-01-01T00:00:00.000000Z	AAA004	3.0	-517.0	-123.0	290.0	374.0	-840.0	-155.0	-711.0	841.0	203.0	2025-01-01T00:00:00.000000Z	AAA004	val_-136	val_-781	val_380	val_763	val_138	val_524	val_624	val_-195	val_-352	val_-574
                            2025-01-01T00:00:00.000000Z	AAA005	-909.0	-943.0	422.0	747.0	-687.0	-663.0	150.0	514.0	932.0	93.0	2025-01-01T00:00:00.000000Z	AAA005	val_-682	val_-76	val_-121	val_-128	val_-59	val_930	val_681	val_-445	val_-819	val_695
                            2025-01-01T00:00:00.000000Z	AAA006	598.0	-866.0	-728.0	59.0	3.0	-311.0	-842.0	469.0	25.0	575.0	2025-01-01T00:00:00.000000Z	AAA006	val_468	val_-330	val_-740	val_-113	val_535	val_-473	val_272	val_-671	val_926	val_-184
                            2025-01-01T00:00:00.000000Z	AAA007	191.0	868.0	87.0	-820.0	-934.0	485.0	31.0	-147.0	-168.0	627.0	2025-01-01T00:00:00.000000Z	AAA007	val_242	val_-531	val_-138	val_60	val_37	val_-995	val_43	val_782	val_640	val_75
                            2025-01-01T00:00:00.000000Z	AAA008	-693.0	-721.0	-472.0	-964.0	-42.0	-64.0	483.0	-509.0	-412.0	-942.0	2025-01-01T00:00:00.000000Z	AAA008	val_-67	val_17	val_444	val_-190	val_692	val_941	val_385	val_468	val_-384	val_795
                            2025-01-01T00:00:00.000000Z	AAA009	910.0	276.0	451.0	293.0	-333.0	827.0	834.0	-242.0	-199.0	-336.0	2025-01-01T00:00:00.000000Z	AAA009	val_889	val_407	val_-806	val_895	val_460	val_-743	val_988	val_-320	val_435	val_583
                            """);
        });
    }

    @Test
    public void testPivotWithCTEInsideDynamicSubQuery() throws Exception {
        assertQuery("""
                WITH CPB AS (
                SELECT 'C1' AS CPDH, 2022 AS NF, 10 AS JG
                UNION ALL
                SELECT 'C1',2018,20
                UNION ALL
                SELECT 'C1',2017,0
                UNION ALL
                SELECT 'C2',2022,10
                UNION ALL
                SELECT 'C2',2010,30
                UNION ALL
                SELECT 'C3',2010,80
                )
                SELECT * FROM CPB PIVOT (sum(jg) FOR nf IN (SELECT NF FROM CPB ORDER BY NF) GROUP BY CPDH) ORDER BY CPDH;""")
                .expectSize()
                .withBatchPlan("""
                        -------------------------------------------------------------------
                        |  Id | Operation                       | Table         | Workers |
                        -------------------------------------------------------------------
                        |   0 | Sort                            |               |       1 |
                        |   1 | └─Group By                      |               |       1 |
                        |   2 |   └─Group By                    |               |       1 |
                        |   3 |     └─Union All                 |               |       1 |
                        |   4 |       ├─Union All               |               |       1 |
                        |   5 |       │ ├─Union All             |               |       1 |
                        |   6 |       │ │ ├─Union All           |               |       1 |
                        |   7 |       │ │ │ ├─Union All         |               |       1 |
                        |   8 |       │ │ │ │ ├─Projection      |               |       1 |
                        |   9 |       │ │ │ │ │ └─Function Scan | long_sequence |       1 |
                        |  10 |       │ │ │ │ └─Projection      |               |       1 |
                        |  11 |       │ │ │ │   └─Function Scan | long_sequence |       1 |
                        |  12 |       │ │ │ └─Projection        |               |       1 |
                        |  13 |       │ │ │   └─Function Scan   | long_sequence |       1 |
                        |  14 |       │ │ └─Projection          |               |       1 |
                        |  15 |       │ │   └─Function Scan     | long_sequence |       1 |
                        |  16 |       │ └─Projection            |               |       1 |
                        |  17 |       │   └─Function Scan       | long_sequence |       1 |
                        |  18 |       └─Projection              |               |       1 |
                        |  19 |         └─Function Scan         | long_sequence |       1 |
                        -------------------------------------------------------------------
                        
                           0 - keys: [CPDH]
                           1 - keys: [CPDH]
                               values: [first_not_null(switch(nf, 2010, sum(jg), null)) AS 2010, first_not_null(switch(nf, 2017, sum(jg), null)) AS 2017, first_not_null(switch(nf, 2018, sum(jg), null)) AS 2018, first_not_null(switch(nf, 2022, sum(jg), null)) AS 2022]
                           2 - keys: [CPDH, NF AS nf]
                               values: [sum(JG) AS sum(jg)]
                           8 - columns: ['C1' AS CPDH, 2022 AS NF, 10 AS JG]
                           9 - count: 1
                          10 - columns: ['C1' AS C1, 2018 AS 2018, 20 AS 20]
                          11 - count: 1
                          12 - columns: ['C1' AS C1, 2017 AS 2017, 0 AS 0]
                          13 - count: 1
                          14 - columns: ['C2' AS C2, 2022 AS 2022, 10 AS 10]
                          15 - count: 1
                          16 - columns: ['C2' AS C2, 2010 AS 2010, 30 AS 30]
                          17 - count: 1
                          18 - columns: ['C3' AS C3, 2010 AS 2010, 80 AS 80]
                          19 - count: 1
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [CPDH]
                            GroupBy vectorized: false
                              keys: [CPDH]
                              values: [first_not_null(case([sum(jg),nullL,nf])),first_not_null(case([sum(jg),nullL,nf])),first_not_null(case([sum(jg),nullL,nf])),first_not_null(case([sum(jg),nullL,nf]))]
                                GroupBy vectorized: false
                                  keys: [CPDH,nf]
                                  values: [sum(JG)]
                                    Filter filter: NF in [2010,2017,2018,2022]
                                        Union All
                                            Union All
                                                Union All
                                                    Union All
                                                        Union All
                                                            VirtualRecord
                                                              functions: ['C1',2022,10]
                                                                long_sequence count: 1
                                                            VirtualRecord
                                                              functions: ['C1',2018,20]
                                                                long_sequence count: 1
                                                        VirtualRecord
                                                          functions: ['C1',2017,0]
                                                            long_sequence count: 1
                                                    VirtualRecord
                                                      functions: ['C2',2022,10]
                                                        long_sequence count: 1
                                                VirtualRecord
                                                  functions: ['C2',2010,30]
                                                    long_sequence count: 1
                                            VirtualRecord
                                              functions: ['C3',2010,80]
                                                long_sequence count: 1
                        """)
                .returns("""
                        CPDH\t2010\t2017\t2018\t2022
                        C1\tnull\t0\t20\t10
                        C2\t30\tnull\tnull\t10
                        C3\t80\tnull\tnull\tnull
                        """);
    }

    @Test
    public void testPivotWithCast() throws Exception {
        assertQuery("""
                SELECT *
                FROM cities
                PIVOT (
                    SUM(population)
                    FOR
                        year IN (2000, '2010'::int, '2020'::long)
                    GROUP BY country
                ) order by country;
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Sort             |        |       1 |
                        |  1 | └─Group By       |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | cities |       1 |
                        --------------------------------------------
                        
                          0 - keys: [country]
                          1 - keys: [country]
                              values: [first_not_null(switch(year, 2000, SUM(population), null)) AS 2000, first_not_null(switch(year, 2010, SUM(population), null)) AS '2010'::int, first_not_null(switch(year, 2020, SUM(population), null)) AS '2020'::long]
                          2 - keys: [country, year]
                              values: [sum(population) AS SUM(population)]
                          3 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [country]
                            GroupBy vectorized: false
                              keys: [country]
                              values: [first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year]))]
                                Async Group By workers: 1
                                  keys: [country,year]
                                  values: [sum(population)]
                                  filter: year in [2000,2010,2020]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("country\t2000\t'2010'::int\t'2020'::long\n", """
                        country	2000	'2010'::int	'2020'::long
                        NL	1005	1065	1158
                        US	8579	8783	9510
                        """);
    }

    @Test
    public void testPivotWithCoalesceVarArgsWrappedAggregate() throws Exception {
        // Regression test: coalesce with 3+ arguments has paramCount > 2, so all
        // children go into the args list. hasGroupByFunc did not traverse args
        // for FUNCTION nodes, failing to detect sum() inside
        // coalesce(NULL, NULL, sum(x)).
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        coalesce(NULL, NULL, SUM(population))
                        FOR year IN (2000, 2010, 2020)
                        GROUP BY country
                    ) ORDER BY country
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            country\t2000\t2010\t2020
                            NL\t1005\t1065\t1158
                            US\t8579\t8783\t9510
                            """);
        });
    }

    @Test
    public void testPivotWithCoalesceWrappedAggregate() throws Exception {
        // Regression test: coalesce(0, sum(x)) has paramCount=2, so lhs=0 and
        // rhs=sum(x). hasGroupByFunc followed node.lhs after the FUNCTION case
        // but never pushed node.rhs onto the stack, missing sum() in the rhs
        // position. coalesce picks the first non-null arg (0), so all results
        // are 0.
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        coalesce(0, SUM(population))
                        FOR year IN (2000, 2010, 2020)
                        GROUP BY country
                    ) ORDER BY country
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            country\t2000\t2010\t2020
                            NL\t0\t0\t0
                            US\t0\t0\t0
                            """);
        });
    }

    @Test
    public void testPivotWithComplexInitialStatement() throws Exception {
        assertQuery("""
                (cities
                WHERE (population % 2) = 0)
                PIVOT (
                    SUM(population) as sum
                    FOR
                        year IN (2000, 2010, 2020)
                    GROUP BY country, name
                ) order by country;""")
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Sort             |        |       1 |
                        |  1 | └─Group By       |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | cities |       1 |
                        --------------------------------------------
                        
                          0 - keys: [country]
                          1 - keys: [country, name]
                              values: [first_not_null(switch(year, 2000, sum, null)) AS 2000_sum, first_not_null(switch(year, 2010, sum, null)) AS 2010_sum, first_not_null(switch(year, 2020, sum, null)) AS 2020_sum]
                          2 - keys: [country, name, year]
                              values: [sum(population)]
                          3 - filter: population % 2 = 0 AND year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [country]
                            GroupBy vectorized: false
                              keys: [country,name]
                              values: [first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year]))]
                                Async JIT Group By workers: 1
                                  keys: [country,name,year]
                                  values: [sum(population)]
                                  filter: (population%2=0 and year in [2000,2010,2020])
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("country\tname\t2000_sum\t2010_sum\t2020_sum\n", """
                        country\tname\t2000_sum\t2010_sum\t2020_sum
                        NL\tAmsterdam\tnull\tnull\t1158
                        US\tSeattle\t564\t608\t738
                        US\tNew York City\tnull\tnull\t8772
                        """);
    }

    @Test
    public void testPivotWithCount() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        COUNT(*),
                        last(population)
                        FOR year IN (2000, 2010, 2020, null, 2030)
                        GROUP BY country
                    ) ORDER BY country
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            country	2000_COUNT()	2000_last(population)	2010_COUNT()	2010_last(population)	2020_COUNT()	2020_last(population)	null_COUNT()	null_last(population)	2030_COUNT()	2030_last(population)
                            NL	1	1005	1	1065	1	1158	0	null	0	null
                            US	2	8015	2	8175	2	8772	0	null	0	null
                            """);
        });
    }

    @Test
    public void testPivotWithCountDistinctEmptyCells() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        count_distinct(population) AS cd,
                        approx_count_distinct(population) AS acd,
                        sum(population) AS total
                        FOR year IN (2020, 2030)
                        GROUP BY country
                    ) ORDER BY country
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            country	2020_cd	2020_acd	2020_total	2030_cd	2030_acd	2030_total
                            NL	1	1	1158	0	0	null
                            US	2	2	9510	0	0	null
                            """);
        });
    }

    @Test
    public void testPivotWithDoubleType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE measurements (sensor SYMBOL, metric SYMBOL, value DOUBLE);");
            execute("""
                    INSERT INTO measurements VALUES
                        ('S1', 'temp', 25.5),
                        ('S1', 'humidity', 60.2),
                        ('S2', 'temp', 28.3),
                        ('S2', 'humidity', 55.8);
                    """);

            assertQuery("""
                    SELECT * FROM measurements
                    PIVOT (
                        avg(value) / 2
                        FOR metric IN ('temp', 'humidity')
                        GROUP BY sensor
                    ) ORDER BY sensor
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sensor	temp	humidity
                            S1	12.75	30.1
                            S2	14.15	27.9
                            """);
        });
    }

    @Test
    public void testPivotWithDynamicInList() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);

            String query =
                    """
                            cities
                            PIVOT (
                                SUM(population)
                                FOR
                                    year IN (SELECT DISTINCT year FROM cities ORDER BY year)
                                GROUP BY country
                            ) order by country;
                            """;

            assertQuery(query)
                    .fails(60, "PIVOT IN subquery returned empty result set");

            execute(dmlCities);

            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation        | Table  | Workers |
                            --------------------------------------------
                            |  0 | Sort             |        |       1 |
                            |  1 | └─Group By       |        |       1 |
                            |  2 |   └─Group By     |        |       1 |
                            |* 3 |     └─Table Scan | cities |       1 |
                            --------------------------------------------
                            
                              0 - keys: [country]
                              1 - keys: [country]
                                  values: [first_not_null(switch(year, 2000, SUM(population), null)) AS 2000, first_not_null(switch(year, 2010, SUM(population), null)) AS 2010, first_not_null(switch(year, 2020, SUM(population), null)) AS 2020]
                              2 - keys: [country, year]
                                  values: [sum(population) AS SUM(population)]
                              3 - filter: year IN (2000, 2010, 2020)
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [country]
                                GroupBy vectorized: false
                                  keys: [country]
                                  values: [first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year]))]
                                    Async JIT Group By workers: 1
                                      keys: [country,year]
                                      values: [sum(population)]
                                      filter: year in [2000,2010,2020]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cities
                            """)
                    .returns("""
                            country\t2000\t2010\t2020
                            NL\t1005\t1065\t1158
                            US\t8579\t8783\t9510
                            """);
        });
    }

    @Test
    public void testPivotWithDynamicInListMultipleFor() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);

            String query =
                    """
                            cities
                            PIVOT (
                                SUM(population)
                                FOR
                                    year IN (SELECT DISTINCT year FROM cities ORDER BY year)
                                    name IN (SELECT DISTINCT name FROM cities ORDER BY name)
                            );
                            """;

            assertQuery(query)
                    .fails(60, "PIVOT IN subquery returned empty result set");

            execute(dmlCities);

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation        | Table  | Workers |
                            --------------------------------------------
                            |  0 | Group By         |        |       1 |
                            |  1 | └─Projection     |        |       1 |
                            |  2 |   └─Group By     |        |       1 |
                            |* 3 |     └─Table Scan | cities |       1 |
                            --------------------------------------------
                            
                              0 - values: [first_not_null(case(cse AND name = 'Amsterdam', SUM(population), null)) AS 2000_Amsterdam, first_not_null(case(cse AND name = 'New York City', SUM(population), null)) AS 2000_New York City, first_not_null(case(cse AND name = 'Seattle', SUM(population), null)) AS 2000_Seattle, first_not_null(case(cse1 AND name = 'Amsterdam', SUM(population), null)) AS 2010_Amsterdam, first_not_null(case(cse1 AND name = 'New York City', SUM(population), null)) AS 2010_New York City, first_not_null(case(cse1 AND name = 'Seattle', SUM(population), null)) AS 2010_Seattle, first_not_null(case(cse2 AND name = 'Amsterdam', SUM(population), null)) AS 2020_Amsterdam, first_not_null(case(cse2 AND name = 'New York City', SUM(population), null)) AS 2020_New York City, first_not_null(case(cse2 AND name = 'Seattle', SUM(population), null)) AS 2020_Seattle]
                              1 - columns: [name, SUM(population), year = 2000 AS cse, year = 2010 AS cse1, year = 2020 AS cse2]
                              2 - keys: [year, name]
                                  values: [sum(population) AS SUM(population)]
                              3 - filter: year IN (2000, 2010, 2020) AND name IN ('Amsterdam', 'New York City', 'Seattle')
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [first_not_null(case([(year=2000 and name='Amsterdam'),SUM(population),nullL])),first_not_null(case([(year=2000 and name='New York City'),SUM(population),nullL])),first_not_null(case([(year=2000 and name='Seattle'),SUM(population),nullL])),first_not_null(case([(year=2010 and name='Amsterdam'),SUM(population),nullL])),first_not_null(case([(year=2010 and name='New York City'),SUM(population),nullL])),first_not_null(case([(year=2010 and name='Seattle'),SUM(population),nullL])),first_not_null(case([(year=2020 and name='Amsterdam'),SUM(population),nullL])),first_not_null(case([(year=2020 and name='New York City'),SUM(population),nullL])),first_not_null(case([(year=2020 and name='Seattle'),SUM(population),nullL]))]
                                Async JIT Group By workers: 1
                                  keys: [year,name]
                                  values: [sum(population)]
                                  filter: (year in [2000,2010,2020] and name in [Amsterdam,New York City,Seattle])
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                            """)
                    .returns("""
                            2000_Amsterdam\t2000_New York City\t2000_Seattle\t2010_Amsterdam\t2010_New York City\t2010_Seattle\t2020_Amsterdam\t2020_New York City\t2020_Seattle
                            1005\t8015\t564\t1065\t8175\t608\t1158\t8772\t738
                            """);
        });
    }

    @Test
    public void testPivotWithDynamicInListMultipleForAndMultipleAggregates() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);

            String query =
                    """
                            cities
                            PIVOT (
                                SUM(population),
                                AVG(population)
                                FOR
                                    year IN (SELECT DISTINCT year FROM cities ORDER BY year)
                                    name IN (SELECT DISTINCT name FROM cities ORDER BY name)
                            );
                            """;

            assertQuery(query)
                    .fails(81, "PIVOT IN subquery returned empty result set");

            execute(dmlCities);

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation        | Table  | Workers |
                            --------------------------------------------
                            |  0 | Group By         |        |       1 |
                            |  1 | └─Projection     |        |       1 |
                            |  2 |   └─Group By     |        |       1 |
                            |* 3 |     └─Table Scan | cities |       1 |
                            --------------------------------------------
                            
                              0 - values: [first_not_null(case(cse, SUM(population), null)) AS 2000_Amsterdam_SUM(population), first_not_null(case(cse, AVG(population), NaN)) AS 2000_Amsterdam_AVG(population), first_not_null(case(cse1, SUM(population), null)) AS 2000_New York City_SUM(population), first_not_null(case(cse1, AVG(population), NaN)) AS 2000_New York City_AVG(population), first_not_null(case(cse2, SUM(population), null)) AS 2000_Seattle_SUM(population), first_not_null(case(cse2, AVG(population), NaN)) AS 2000_Seattle_AVG(population), first_not_null(case(cse3, SUM(population), null)) AS 2010_Amsterdam_SUM(population), first_not_null(case(cse3, AVG(population), NaN)) AS 2010_Amsterdam_AVG(population), first_not_null(case(cse4, SUM(population), null)) AS 2010_New York City_SUM(population), first_not_null(case(cse4, AVG(population), NaN)) AS 2010_New York City_AVG(population), first_not_null(case(cse5, SUM(population), null)) AS 2010_Seattle_SUM(population), first_not_null(case(cse5, AVG(population), NaN)) AS 2010_Seattle_AVG(population), first_not_null(case(cse6, SUM(population), null)) AS 2020_Amsterdam_SUM(population), first_not_null(case(cse6, AVG(population), NaN)) AS 2020_Amsterdam_AVG(population), first_not_null(case(cse7, SUM(population), null)) AS 2020_New York City_SUM(population), first_not_null(case(cse7, AVG(population), NaN)) AS 2020_New York City_AVG(population), first_not_null(case(cse8, SUM(population), null)) AS 2020_Seattle_SUM(population), first_not_null(case(cse8, AVG(population), NaN)) AS 2020_Seattle_AVG(population)]
                              1 - columns: [SUM(population), AVG(population), year = 2000 AND name = 'Amsterdam' AS cse, year = 2000 AND name = 'New York City' AS cse1, year = 2000 AND name = 'Seattle' AS cse2, year = 2010 AND name = 'Amsterdam' AS cse3, year = 2010 AND name = 'New York City' AS cse4, year = 2010 AND name = 'Seattle' AS cse5, year = 2020 AND name = 'Amsterdam' AS cse6, year = 2020 AND name = 'New York City' AS cse7, year = 2020 AND name = 'Seattle' AS cse8]
                              2 - keys: [year, name]
                                  values: [sum(population) AS SUM(population), avg(population) AS AVG(population)]
                              3 - filter: year IN (2000, 2010, 2020) AND name IN ('Amsterdam', 'New York City', 'Seattle')
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [first_not_null(case([(year=2000 and name='Amsterdam'),SUM(population),nullL])),first_not_null(case([(year=2000 and name='Amsterdam'),AVG(population),NaN])),first_not_null(case([(year=2000 and name='New York City'),SUM(population),nullL])),first_not_null(case([(year=2000 and name='New York City'),AVG(population),NaN])),first_not_null(case([(year=2000 and name='Seattle'),SUM(population),nullL])),first_not_null(case([(year=2000 and name='Seattle'),AVG(population),NaN])),first_not_null(case([(year=2010 and name='Amsterdam'),SUM(population),nullL])),first_not_null(case([(year=2010 and name='Amsterdam'),AVG(population),NaN])),first_not_null(case([(year=2010 and name='New York City'),SUM(population),nullL])),first_not_null(case([(year=2010 and name='New York City'),AVG(population),NaN])),first_not_null(case([(year=2010 and name='Seattle'),SUM(population),nullL])),first_not_null(case([(year=2010 and name='Seattle'),AVG(population),NaN])),first_not_null(case([(year=2020 and name='Amsterdam'),SUM(population),nullL])),first_not_null(case([(year=2020 and name='Amsterdam'),AVG(population),NaN])),first_not_null(case([(year=2020 and name='New York City'),SUM(population),nullL])),first_not_null(case([(year=2020 and name='New York City'),AVG(population),NaN])),first_not_null(case([(year=2020 and name='Seattle'),SUM(population),nullL])),first_not_null(case([(year=2020 and name='Seattle'),AVG(population),NaN]))]
                                Async JIT Group By workers: 1
                                  keys: [year,name]
                                  values: [sum(population),avg(population)]
                                  filter: (year in [2000,2010,2020] and name in [Amsterdam,New York City,Seattle])
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                            """)
                    .returns("""
                            2000_Amsterdam_SUM(population)	2000_Amsterdam_AVG(population)	2000_New York City_SUM(population)	2000_New York City_AVG(population)	2000_Seattle_SUM(population)	2000_Seattle_AVG(population)	2010_Amsterdam_SUM(population)	2010_Amsterdam_AVG(population)	2010_New York City_SUM(population)	2010_New York City_AVG(population)	2010_Seattle_SUM(population)	2010_Seattle_AVG(population)	2020_Amsterdam_SUM(population)	2020_Amsterdam_AVG(population)	2020_New York City_SUM(population)	2020_New York City_AVG(population)	2020_Seattle_SUM(population)	2020_Seattle_AVG(population)
                            1005	1005.0	8015	8015.0	564	564.0	1065	1065.0	8175	8175.0	608	608.0	1158	1158.0	8772	8772.0	738	738.0
                            """);
        });
    }

    @Test
    public void testPivotWithEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        SUM(population)
                        FOR year IN (2000, 2010, 2020)
                        GROUP BY country
                    )
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            country\t2000\t2010\t2020
                            """);
        });
    }

    @Test
    public void testPivotWithExpression() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        SUM(population)
                        FOR year - 2000 IN (0, 10)
                        GROUP BY country
                    ) ORDER BY country
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            country	0	10
                            NL	1005	1065
                            US	8579	8783
                            """);
        });
    }

    @Test
    public void testPivotWithForAliases() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population)
                    FOR
                        year IN (2000 as D1, 2010 D2, 2020 as D3)
                    GROUP BY country
                );
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation      | Table  | Workers |
                        ------------------------------------------
                        |  0 | Group By       |        |       1 |
                        |  1 | └─Group By     |        |       1 |
                        |* 2 |   └─Table Scan | cities |       1 |
                        ------------------------------------------
                        
                          0 - keys: [country]
                              values: [first_not_null(switch(year, 2000, SUM(population), null)) AS D1, first_not_null(switch(year, 2010, SUM(population), null)) AS D2, first_not_null(switch(year, 2020, SUM(population), null)) AS D3]
                          1 - keys: [country, year]
                              values: [sum(population) AS SUM(population)]
                          2 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        GroupBy vectorized: false
                          keys: [country]
                          values: [first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year]))]
                            Async JIT Group By workers: 1
                              keys: [country,year]
                              values: [sum(population)]
                              filter: year in [2000,2010,2020]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cities
                        """)
                .returns("country\tD1\tD2\tD3\n", """
                        country\tD1\tD2\tD3
                        NL\t1005\t1065\t1158
                        US\t8579\t8783\t9510
                        """);
    }

    @Test
    public void testPivotWithGroupByAndLimit() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population) as sum
                    FOR
                        year IN (2000, 2010, 2020)
                    GROUP BY country, name
                ) order by country, name LIMIT 1 ;""")
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation      | Table  | Workers |
                        ------------------------------------------
                        |  0 | Top K          |        |       1 |
                        |  1 | └─Group By     |        |       1 |
                        |* 2 |   └─Table Scan | cities |       1 |
                        ------------------------------------------
                        
                          0 - keys: [country, name]
                              limit: 1
                              keys: [country, name]
                          1 - keys: [country, name, year]
                              values: [sum(population)]
                          2 - filter: year IN (2000, 2010, 2020)
                        
                        Note
                          - operation 0 fuses partition merge into top-N
                        """)
                .withPlan("""
                        Encode sort light lo: 1
                          keys: [country, name]
                            GroupBy vectorized: false
                              keys: [country,name]
                              values: [first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year]))]
                                Async JIT Group By workers: 1
                                  keys: [country,name,year]
                                  values: [sum(population)]
                                  filter: year in [2000,2010,2020]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("country\tname\t2000_sum\t2010_sum\t2020_sum\n", """
                        country\tname\t2000_sum\t2010_sum\t2020_sum
                        NL\tAmsterdam\t1005\t1065\t1158
                        """);
    }

    @Test
    public void testPivotWithGroupByAndOrderBy() throws Exception {
        assertQuery("""
                SELECT *
                FROM cities
                PIVOT (
                    SUM(population) as sum
                    FOR
                        year IN (2000, 2010, 2020)
                    GROUP BY country, name
                )  ORDER BY "2000_sum";""")
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Sort             |        |       1 |
                        |  1 | └─Group By       |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | cities |       1 |
                        --------------------------------------------
                        
                          0 - keys: [2000_sum]
                          1 - keys: [country, name]
                              values: [first_not_null(switch(year, 2000, sum, null)) AS 2000_sum, first_not_null(switch(year, 2010, sum, null)) AS 2010_sum, first_not_null(switch(year, 2020, sum, null)) AS 2020_sum]
                          2 - keys: [country, name, year]
                              values: [sum(population)]
                          3 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [2000_sum]
                            GroupBy vectorized: false
                              keys: [country,name]
                              values: [first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year]))]
                                Async JIT Group By workers: 1
                                  keys: [country,name,year]
                                  values: [sum(population)]
                                  filter: year in [2000,2010,2020]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("country\tname\t2000_sum\t2010_sum\t2020_sum\n", """
                        country\tname\t2000_sum\t2010_sum\t2020_sum
                        US\tSeattle\t564\t608\t738
                        NL\tAmsterdam\t1005\t1065\t1158
                        US\tNew York City\t8015\t8175\t8772
                        """);
    }

    @Test
    public void testPivotWithGroupByAndOrderByAndLimit() throws Exception {
        assertQuery("""
                SELECT *
                FROM cities
                PIVOT (
                    SUM(population) as sum
                    FOR
                        year IN (2000, 2010, 2020)
                    GROUP BY country, name
                ) ORDER BY "2000_sum" LIMIT 1;""")
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation      | Table  | Workers |
                        ------------------------------------------
                        |  0 | Top K          |        |       1 |
                        |  1 | └─Group By     |        |       1 |
                        |* 2 |   └─Table Scan | cities |       1 |
                        ------------------------------------------
                        
                          0 - keys: [2000_sum]
                              limit: 1
                              keys: [country, name]
                          1 - keys: [country, name, year]
                              values: [sum(population)]
                          2 - filter: year IN (2000, 2010, 2020)
                        
                        Note
                          - operation 0 fuses partition merge into top-N
                        """)
                .withPlan("""
                        Long Top K lo: 1
                          keys: [2000_sum asc]
                            GroupBy vectorized: false
                              keys: [country,name]
                              values: [first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year]))]
                                Async JIT Group By workers: 1
                                  keys: [country,name,year]
                                  values: [sum(population)]
                                  filter: year in [2000,2010,2020]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("country\tname\t2000_sum\t2010_sum\t2020_sum\n", """
                        country\tname\t2000_sum\t2010_sum\t2020_sum
                        US\tSeattle\t564\t608\t738
                        """);
    }

    @Test
    public void testPivotAbsentCellReadsEveryNonNullEmptyAggregateOverNoRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE czw_prices (" + GroupByCallSweep.PRICES_COLUMNS + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO czw_prices SELECT " + GroupByCallSweep.PRICES_VALUES + ", timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(3)");
            final TreeSet<String> calls = new TreeSet<>();
            final TreeSet<String> functionNames = new TreeSet<>();
            GroupByCallSweep.collectCalls(
                    engine.getFunctionFactoryCache(),
                    "",
                    factory -> factory.isGroupBy() && factory.getEmptyGroupValue() != FunctionFactory.EmptyGroupValue.NULL,
                    calls,
                    functionNames
            );
            final TreeSet<String> comparedFunctionNames = new TreeSet<>();
            for (String call : calls) {
                final String reference = "SELECT x.v a, y.v z FROM (SELECT " + call + " v FROM czw_prices WHERE sym = 'a') x "
                        + "CROSS JOIN (SELECT " + call + " v FROM czw_prices WHERE sym = 'z') y";
                try (RecordCursorFactory ignored = select(reference)) {
                    comparedFunctionNames.add(call.substring(0, call.indexOf('(')));
                } catch (SqlException e) {
                    // the aggregate rejects these arguments, e.g. a precision out of range
                    continue;
                }
                try {
                    assertSqlCursors(reference, "SELECT * FROM czw_prices PIVOT (" + call + " FOR sym IN ('a', 'z'))");
                } catch (AssertionError e) {
                    throw new AssertionError(call, e);
                }
            }
            Assert.assertEquals(functionNames, comparedFunctionNames);
        });
    }

    @Test
    public void testPivotAbsentCellReadsNullMeasureOfEveryTypeWithoutPresenceTest() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        k SYMBOL, u UUID, ip IPv4, l256 LONG256, g GEOHASH(4c), d8 DECIMAL(2, 1), d64 DECIMAL(18, 2),
                        d128 DECIMAL(38, 2), d256 DECIMAL(76, 2), dbl DOUBLE, ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    INSERT INTO t VALUES
                        ('a', '11111111-1111-1111-1111-111111111111', '1.2.3.4', '0x01', #sp05, 1.5m, 2.25m, 3.25m, 4.25m, 1.5, 1_000_000)
                    """);
            for (String column : new String[]{"u", "ip", "l256", "g", "d8", "d64", "d128", "d256", "dbl"}) {
                final String measure = "CASE WHEN count() > 0 THEN first(" + column + ") END";
                assertSqlCursors(
                        "SELECT x.v a, y.v z FROM (SELECT " + measure + " v FROM t WHERE k = 'a') x "
                                + "CROSS JOIN (SELECT " + measure + " v FROM t WHERE k = 'z') y",
                        "SELECT * FROM t PIVOT (" + measure + " FOR k IN ('a', 'z'))"
                );
                try (RecordCursorFactory factory = select("SELECT * FROM t PIVOT (" + measure + " FOR k IN ('a', 'z'))")) {
                    Assert.assertFalse(column, planText(factory).contains("pivot_cell_present"));
                }
            }
        });
    }

    @Test
    public void testPivotAbsentCellReadsNullOnEmptyMeasuresOverNoRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE czw_prices (" + GroupByCallSweep.PRICES_COLUMNS + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO czw_prices SELECT " + GroupByCallSweep.PRICES_VALUES + ", timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(3)");
            for (String measure : new String[]{"sum(l)", "bool_or(b)", "first(s)", "sum(l) + 1"}) {
                assertSqlCursors(
                        "SELECT x.v a, y.v z FROM (SELECT " + measure + " v FROM czw_prices WHERE sym = 'a') x "
                                + "CROSS JOIN (SELECT " + measure + " v FROM czw_prices WHERE sym = 'z') y",
                        "SELECT * FROM czw_prices PIVOT (" + measure + " FOR sym IN ('a', 'z'))"
                );
            }
        });
    }

    @Test
    public void testPivotAbsentCellReadsExpressionMeasureOverNoRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE czw_prices (" + GroupByCallSweep.PRICES_COLUMNS + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO czw_prices SELECT " + GroupByCallSweep.PRICES_VALUES + ", timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(3)");
            execute("CREATE TABLE czw_empty AS (SELECT * FROM czw_prices WHERE false) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] measures = {
                    "count(l)", "isOrdered(l)", "count(l) + 1", "coalesce(sum(l), 0)", "sum(l) + 1", "count(l) + sum(l)",
                    "CASE WHEN count() > 1 THEN NULL ELSE count() END", "count(l) = 0", "isOrdered(l) AND count(l) > 0",
                    "NOT isOrdered(l)", "haversine_dist_deg(d, d, tsx) + count(l)", "count_distinct(s) * 2", "first(s) || count(l)",
                    "coalesce(first(v), 'none')", "count(l)::int + 1", "approx_count_distinct(l) / 2.0", "-min(f)", "min(i) + 1",
                    "upper(first(s))", "first(d64) + 1"
            };
            for (String table : new String[]{"czw_prices", "czw_empty"}) {
                for (String measure : measures) {
                    try {
                        assertSqlCursors(
                                "SELECT x.v a, y.v z FROM (SELECT " + measure + " v FROM " + table + " WHERE sym = 'a') x "
                                        + "CROSS JOIN (SELECT " + measure + " v FROM " + table + " WHERE sym = 'z') y",
                                "SELECT * FROM " + table + " PIVOT (" + measure + " FOR sym IN ('a', 'z'))"
                        );
                    } catch (AssertionError e) {
                        throw new AssertionError(table + ": " + measure, e);
                    }
                }
            }
            assertQuery("SELECT * FROM czw_prices PIVOT (CASE WHEN count() > 1 THEN NULL END FOR sym IN ('a', 'z'))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tz
                            \t
                            """);
        });
    }

    @Test
    public void testPivotAbsentCellReadsExpressionMeasureOverNoRowsPerGroup() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, g INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('a', 0, 5, 1_000_000), ('a', 0, null, 2_000_000),
                        ('b', 1, 2, 3_000_000), ('a', 1, 3, 4_000_000), ('a', 1, 4, 5_000_000)
                    """);
            final String expected = """
                    g\ta_c1\ta_c2\ta_c3\ta_c4\ta_c5\tb_c1\tb_c2\tb_c3\tb_c4\tb_c5
                    0\t2\t5\tnull\tfalse\t1\t1\t0\t0\ttrue\t0
                    1\t3\t7\tnull\tfalse\t3\t2\t2\t1\tfalse\t2
                    """;
            final String measures = """
                    count(x) + 1 c1, coalesce(sum(x), 0) c2, CASE WHEN count() > 1 THEN NULL ELSE count() END c3,
                    count(x) = 0 c4, count(x) + g c5""";
            assertQuery("SELECT * FROM t PIVOT (" + measures + " FOR k IN ('a', 'b') GROUP BY g) ORDER BY g")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |  2 |   └─Group By         |       |       1 |
                            |  3 |     └─Projection     |       |       1 |
                            |  4 |       └─Group By     |       |       1 |
                            |* 5 |         └─Table Scan | t     |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [g]
                              1 - columns: [g, case(pivot_cell_present, a_c1, 1) AS a_c1, case(pivot_cell_present, a_c2, 0) AS a_c2, case(pivot_cell_present, a_c3, 0) AS a_c3, case(pivot_cell_present, a_c4, true) AS a_c4, case(pivot_cell_present, a_c5, 0 + g) AS a_c5, case(pivot_cell_present1, b_c1, 1) AS b_c1, case(pivot_cell_present1, b_c2, 0) AS b_c2, case(pivot_cell_present1, b_c3, 0) AS b_c3, case(pivot_cell_present1, b_c4, true) AS b_c4, case(pivot_cell_present1, b_c5, 0 + g) AS b_c5]
                              2 - keys: [g]
                                  values: [first_not_null(switch(k, 'a', c1, null)) AS a_c1, first_not_null(switch(k, 'a', c2, null)) AS a_c2, first_not_null(switch(k, 'a', c3, null)) AS a_c3, bool_or(switch(k, 'a', c4, false)) AS a_c4, first_not_null(switch(k, 'a', c5, null)) AS a_c5, first_not_null(switch(k, 'b', c1, null)) AS b_c1, first_not_null(switch(k, 'b', c2, null)) AS b_c2, first_not_null(switch(k, 'b', c3, null)) AS b_c3, bool_or(switch(k, 'b', c4, false)) AS b_c4, first_not_null(switch(k, 'b', c5, null)) AS b_c5, bool_or(k = 'a') AS pivot_cell_present, bool_or(k = 'b') AS pivot_cell_present1]
                              3 - columns: [g, k, count + 1 AS c1, coalesce(sum, 0) AS c2, case(count1 > 1, null, count1) AS c3, count = 0 AS c4, count + g AS c5]
                              4 - keys: [g, k]
                                  values: [count(x), sum(x), count() AS count1]
                              5 - filter: k IN ('a', 'b')
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [g]
                                VirtualRecord
                                  functions: [g,case([pivot_cell_present,a_c1,1L]),case([pivot_cell_present,a_c2,0L]),case([pivot_cell_present,a_c3,0L]),case([pivot_cell_present,a_c4,true]),case([pivot_cell_present,a_c5,0L+g]),case([pivot_cell_present1,b_c1,1L]),case([pivot_cell_present1,b_c2,0L]),case([pivot_cell_present1,b_c3,0L]),case([pivot_cell_present1,b_c4,true]),case([pivot_cell_present1,b_c5,0L+g])]
                                    GroupBy vectorized: false
                                      keys: [g]
                                      values: [first_not_null(case([c1,nullL,k,switch(k,'a',c1,nullL)])),first_not_null(case([c2,nullL,k,switch(k,'a',c2,nullL)])),first_not_null(case([c3,nullL,k,switch(k,'a',c3,nullL)])),bool_or(case([c4,false,k,switch(k,'a',c4,false)])),first_not_null(case([c5,nullL,k,switch(k,'a',c5,nullL)])),first_not_null(case([c1,nullL,k,switch(k,'b',c1,nullL)])),first_not_null(case([c2,nullL,k,switch(k,'b',c2,nullL)])),first_not_null(case([c3,nullL,k,switch(k,'b',c3,nullL)])),bool_or(case([c4,false,k,switch(k,'b',c4,false)])),first_not_null(case([c5,nullL,k,switch(k,'b',c5,nullL)])),bool_or(k='a'),bool_or(k='b')]
                                        VirtualRecord
                                          functions: [g,k,count+1,coalesce(sum,0),case([1<count1,nullL,count1]),count=0,count+g]
                                            Async JIT Group By workers: 1
                                              keys: [g,k]
                                              values: [count(x),sum(x),count(*)]
                                              filter: k in [a,b]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t
                            """)
                    .returns(expected);
            assertQuery("WITH p AS (SELECT * FROM t PIVOT (" + measures + " FOR k IN (SELECT DISTINCT k FROM t ORDER BY k) GROUP BY g)) SELECT * FROM p ORDER BY g")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            execute("CREATE VIEW pv AS (SELECT * FROM t PIVOT (" + measures + " FOR k IN ('a', 'b') GROUP BY g))");
            assertQuery("SELECT * FROM pv ORDER BY g")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT * FROM t PIVOT (count(x) FOR k IN ('a', 'b') GROUP BY g) ORDER BY g")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            g\ta\tb
                            0\t1\t0
                            1\t2\t1
                            """);
            assertQuery("SELECT * FROM t PIVOT (count(x) + 1 FOR k IN ('a', 'b') g IN (0, 1))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_0\ta_1\tb_0\tb_1
                            2\t3\t1\t2
                            """);
            assertQuery("SELECT * FROM t PIVOT (sum(x) + 1 FOR k IN ('a', 'b') GROUP BY g) ORDER BY g")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Sort               |       |       1 |
                            |  1 | └─Group By         |       |       1 |
                            |  2 |   └─Projection     |       |       1 |
                            |  3 |     └─Group By     |       |       1 |
                            |* 4 |       └─Table Scan | t     |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [g]
                              1 - keys: [g]
                                  values: [first_not_null(switch(k, 'a', sum(x) + 1, null)) AS a, first_not_null(switch(k, 'b', sum(x) + 1, null)) AS b]
                              2 - columns: [g, k, sum + 1 AS sum(x) + 1]
                              3 - keys: [g, k]
                                  values: [sum(x)]
                              4 - filter: k IN ('a', 'b')
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [g]
                                GroupBy vectorized: false
                                  keys: [g]
                                  values: [first_not_null(case([sum(x) + 1,nullL,k,switch(k,'a',sum(x) + 1,nullL)])),first_not_null(case([sum(x) + 1,nullL,k,switch(k,'b',sum(x) + 1,nullL)]))]
                                    VirtualRecord
                                      functions: [g,k,sum+1]
                                        Async JIT Group By workers: 1
                                          keys: [g,k]
                                          values: [sum(x)]
                                          filter: k in [a,b]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                            """)
                    .returns("""
                            g\ta\tb
                            0\t6\tnull
                            1\t8\t3
                            """);
        });
    }

    @Test
    public void testPivotAbsentCellReadsForKeyOfExpressionMeasure() throws Exception {
        assertQuery("cities PIVOT (count(population) + year FOR year IN (2000, 2030) GROUP BY country) ORDER BY country")
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .returns("""
                        country\t2000\t2030
                        """, """
                        country\t2000\t2030
                        NL\t2001\t2030
                        US\t2002\t2030
                        """);
        assertQuery("cities PIVOT (count(population) || country FOR country IN ('NL', 'XX') GROUP BY year) ORDER BY year")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        year\tNL\tXX
                        2000\t1NL\t0XX
                        2010\t1NL\t0XX
                        2020\t1NL\t0XX
                        """);
        assertQuery("cities PIVOT (CASE WHEN year = 2000 THEN count(population) END FOR year IN (2000, 2030) GROUP BY country) ORDER BY country")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        country\t2000\t2030
                        NL\t1\tnull
                        US\t2\tnull
                        """);
        assertQuery("cities PIVOT (count(population) + 1 FOR name IN ('Seattle', 'St. Louis') GROUP BY country) ORDER BY country")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        country\tSeattle\tSt. Louis
                        US\t4\t1
                        """);
    }

    @Test
    public void testPivotWithHaversineAntipodalStep() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, g INT, lat DOUBLE, lon DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 0, 12.0, 0.0, 1_000_000), ('a', 0, -12.0, 180.0, 2_000_000)");
            assertQuery("SELECT * FROM t PIVOT (haversine_dist_deg(lat, lon, ts) FOR k IN ('a', 'b') GROUP BY g)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            g\ta\tb
                            0\t20015.36325617409\t0.0
                            """);
        });
    }

    @Test
    public void testPivotWithIsOrderedAndHaversineEmptyCells() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, g INT, v LONG, ip IPV4, lat DOUBLE, lon DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('a', 0, 5, '1.1.1.5', 10.0, 20.0, 1_000_000), ('a', 0, 3, '1.1.1.3', 11.0, 21.0, 2_000_000),
                        ('b', 0, 1, '1.1.1.1', 10.0, 20.0, 3_000_000),
                        ('b', 1, 2, '1.1.1.2', 10.0, 20.0, 4_000_000), ('b', 1, 4, '1.1.1.4', 11.0, 21.0, 5_000_000)
                    """);
            assertQuery("SELECT isOrdered(v) o, isOrdered(ip) i, haversine_dist_deg(lat, lon, ts) h FROM t WHERE k = 'a' AND g = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            o\ti\th
                            true\ttrue\t0.0
                            """);
            assertQuery("""
                    SELECT * FROM t PIVOT (
                        isOrdered(v) o, isOrdered(ip) i, haversine_dist_deg(lat, lon, ts) h
                        FOR k IN ('a', 'b')
                        GROUP BY g
                    ) ORDER BY g
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            g\ta_o\ta_i\ta_h\tb_o\tb_i\tb_h
                            0\tfalse\tfalse\t155.94336875296912\ttrue\ttrue\t0.0
                            1\ttrue\ttrue\t0.0\ttrue\ttrue\t155.94336875296912
                            """);
            assertQuery("SELECT * FROM t PIVOT (isOrdered(v) FOR k IN ('a', 'b') g IN (0, 1))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_0\ta_1\tb_0\tb_1
                            false\ttrue\ttrue\ttrue
                            """);
            assertQuery("SELECT * FROM t PIVOT (haversine_dist_deg(lat, lon, ts) FOR k IN ('a', 'b') g IN (0, 1))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a_0\ta_1\tb_0\tb_1
                            155.94336875296912\t0.0\t0.0\t155.94336875296912
                            """);
        });
    }

    @Test
    public void testPivotWithJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);
            execute("CREATE TABLE country_info (code VARCHAR, continent VARCHAR);");
            execute("""
                    INSERT INTO country_info VALUES
                        ('NL', 'Europe'),
                        ('US', 'America');
                    """);

            assertQuery("""
                    SELECT continent, "2000", "2010", "2020" FROM (
                        SELECT ci.continent, c.year, c.population
                        FROM cities c
                        JOIN country_info ci ON c.country = ci.code
                    )
                    PIVOT (
                        SUM(population)
                        FOR year IN (2000, 2010, 2020)
                        GROUP BY continent
                    ) ORDER BY continent
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            continent\t2000\t2010\t2020
                            America\t8579\t8783\t9510
                            Europe\t1005\t1065\t1158
                            """);
        });
    }

    @Test
    public void testPivotWithLatestOnGroupBy() throws Exception {
        assertQuery("""
                (select side, symbol, last(price) as price from trades group by side, symbol)
                  pivot (
                    last(price)
                    FOR "symbol" IN ('ETH-USDT', 'BTC-USDT', 'DOGE-USDT')
                    GROUP BY side
                  ) ORDER BY side;""")
                .ddl(ddlTrades)
                .mutateWith(dmlTrades)
                .expectSize()
                .withBatchPlan("""
                        ----------------------------------------------
                        | Id | Operation          | Table  | Workers |
                        ----------------------------------------------
                        |  0 | Sort               |        |       1 |
                        |  1 | └─Group By         |        |       1 |
                        |  2 |   └─Group By       |        |       1 |
                        |  3 |     └─Group By     |        |       1 |
                        |* 4 |       └─Table Scan | trades |       1 |
                        ----------------------------------------------
                        
                          0 - keys: [side]
                          1 - keys: [side]
                              values: [first_not_null(switch(symbol, 'ETH-USDT', last(price), NaN)) AS ETH-USDT, first_not_null(switch(symbol, 'BTC-USDT', last(price), NaN)) AS BTC-USDT, first_not_null(switch(symbol, 'DOGE-USDT', last(price), NaN)) AS DOGE-USDT]
                          2 - keys: [side, symbol]
                              values: [last(price) AS last(price)]
                          3 - keys: [side, symbol]
                              values: [last(price) AS price]
                          4 - filter: symbol IN ('ETH-USDT', 'BTC-USDT', 'DOGE-USDT')
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [side]
                            GroupBy vectorized: false
                              keys: [side]
                              values: [first_not_null(case([last(price),NaN,symbol,switch(symbol,'ETH-USDT',last(price),NaN)])),first_not_null(case([last(price),NaN,symbol,switch(symbol,'BTC-USDT',last(price),NaN)])),first_not_null(case([last(price),NaN,symbol,switch(symbol,'DOGE-USDT',last(price),NaN)]))]
                                GroupBy vectorized: false
                                  keys: [side,symbol]
                                  values: [last(price)]
                                    Async JIT Group By workers: 1
                                      keys: [side,symbol]
                                      values: [last(price)]
                                      filter: symbol in [ETH-USDT,BTC-USDT,DOGE-USDT]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                        """)
                .returns("side\tETH-USDT\tBTC-USDT\tDOGE-USDT\n", """
                        side\tETH-USDT\tBTC-USDT\tDOGE-USDT
                        buy\t3678.01\t101497.6\t0.36047
                        sell\t3678.0\t101497.0\t0.36041
                        """);
    }

    @Test
    public void testPivotWithMinMax() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        MIN(population) AS min, MAX(population) AS max
                        FOR year IN (2000, 2010, 2020)
                        GROUP BY country
                    ) ORDER BY country
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            country\t2000_min\t2000_max\t2010_min\t2010_max\t2020_min\t2020_max
                            NL\t1005\t1005\t1065\t1065\t1158\t1158
                            US\t564\t8015\t608\t8175\t738\t8772
                            """);
        });
    }

    @Test
    public void testPivotWithMultipleAggregates() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population),
                    AVG(population)
                    FOR
                        year IN (2000, 2010, 2020)
                    GROUP BY country
                ) order by country;
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Sort             |        |       1 |
                        |  1 | └─Group By       |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | cities |       1 |
                        --------------------------------------------
                        
                          0 - keys: [country]
                          1 - keys: [country]
                              values: [first_not_null(switch(year, 2000, SUM(population), null)) AS 2000_SUM(population), first_not_null(switch(year, 2000, AVG(population), NaN)) AS 2000_AVG(population), first_not_null(switch(year, 2010, SUM(population), null)) AS 2010_SUM(population), first_not_null(switch(year, 2010, AVG(population), NaN)) AS 2010_AVG(population), first_not_null(switch(year, 2020, SUM(population), null)) AS 2020_SUM(population), first_not_null(switch(year, 2020, AVG(population), NaN)) AS 2020_AVG(population)]
                          2 - keys: [country, year]
                              values: [sum(population) AS SUM(population), avg(population) AS AVG(population)]
                          3 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [country]
                            GroupBy vectorized: false
                              keys: [country]
                              values: [first_not_null(case([SUM(population),nullL,year])),first_not_null(case([AVG(population),NaN,year])),first_not_null(case([SUM(population),nullL,year])),first_not_null(case([AVG(population),NaN,year])),first_not_null(case([SUM(population),nullL,year])),first_not_null(case([AVG(population),NaN,year]))]
                                Async JIT Group By workers: 1
                                  keys: [country,year]
                                  values: [sum(population),avg(population)]
                                  filter: year in [2000,2010,2020]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("country\t2000_SUM(population)\t2000_AVG(population)\t2010_SUM(population)\t2010_AVG(population)\t2020_SUM(population)\t2020_AVG(population)\n", """
                        country	2000_SUM(population)	2000_AVG(population)	2010_SUM(population)	2010_AVG(population)	2020_SUM(population)	2020_AVG(population)
                        NL	1005	1005.0	1065	1065.0	1158	1158.0
                        US	8579	4289.5	8783	4391.5	9510	4755.0
                        """);
    }

    @Test
    public void testPivotWithMultipleAliasedAggregatesExplicitGroupBy() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population) as total,
                    COUNT(population) as count,
                    COUNT(distinct population) as count_dis
                    FOR
                        year IN (2000, 2010)
                        country IN ('NL', 'US')
                    GROUP BY name
                ) order by name;
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        ----------------------------------------------
                        | Id | Operation          | Table  | Workers |
                        ----------------------------------------------
                        |  0 | Sort               |        |       1 |
                        |  1 | └─Group By         |        |       1 |
                        |  2 |   └─Projection     |        |       1 |
                        |  3 |     └─Group By     |        |       1 |
                        |* 4 |       └─Table Scan | cities |       1 |
                        ----------------------------------------------
                        
                          0 - keys: [name]
                          1 - keys: [name]
                              values: [first_not_null(case(cse, total, null)) AS 2000_NL_total, sum(case(cse, count, 0)) AS 2000_NL_count, sum(case(cse, count_dis, 0)) AS 2000_NL_count_dis, first_not_null(case(cse1, total, null)) AS 2000_US_total, sum(case(cse1, count, 0)) AS 2000_US_count, sum(case(cse1, count_dis, 0)) AS 2000_US_count_dis, first_not_null(case(cse2, total, null)) AS 2010_NL_total, sum(case(cse2, count, 0)) AS 2010_NL_count, sum(case(cse2, count_dis, 0)) AS 2010_NL_count_dis, first_not_null(case(cse3, total, null)) AS 2010_US_total, sum(case(cse3, count, 0)) AS 2010_US_count, sum(case(cse3, count_dis, 0)) AS 2010_US_count_dis]
                          2 - columns: [name, total, count, count_dis, year = 2000 AND country = 'NL' AS cse, year = 2000 AND country = 'US' AS cse1, year = 2010 AND country = 'NL' AS cse2, year = 2010 AND country = 'US' AS cse3]
                          3 - keys: [name, year, country]
                              values: [sum(population) AS total, count(population), count_distinct(population) AS count_dis]
                          4 - filter: year IN (2000, 2010) AND country IN ('NL', 'US')
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [name]
                            GroupBy vectorized: false
                              keys: [name]
                              values: [first_not_null(case([(year=2000 and country='NL'),total,nullL])),sum(case([(year=2000 and country='NL'),count,0L])),sum(case([(year=2000 and country='NL'),count_dis,0L])),first_not_null(case([(year=2000 and country='US'),total,nullL])),sum(case([(year=2000 and country='US'),count,0L])),sum(case([(year=2000 and country='US'),count_dis,0L])),first_not_null(case([(year=2010 and country='NL'),total,nullL])),sum(case([(year=2010 and country='NL'),count,0L])),sum(case([(year=2010 and country='NL'),count_dis,0L])),first_not_null(case([(year=2010 and country='US'),total,nullL])),sum(case([(year=2010 and country='US'),count,0L])),sum(case([(year=2010 and country='US'),count_dis,0L]))]
                                Async JIT Group By workers: 1
                                  keys: [name,year,country]
                                  values: [sum(population),count(population),count_distinct(population)]
                                  filter: (year in [2000,2010] and country in [NL,US])
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("name\t2000_NL_total\t2000_NL_count\t2000_NL_count_dis\t2000_US_total\t2000_US_count\t2000_US_count_dis\t2010_NL_total\t2010_NL_count\t2010_NL_count_dis\t2010_US_total\t2010_US_count\t2010_US_count_dis\n", """
                        name	2000_NL_total	2000_NL_count	2000_NL_count_dis	2000_US_total	2000_US_count	2000_US_count_dis	2010_NL_total	2010_NL_count	2010_NL_count_dis	2010_US_total	2010_US_count	2010_US_count_dis
                        Amsterdam	1005	1	1	null	0	0	1065	1	1	null	0	0
                        New York City	null	0	0	8015	1	1	null	0	0	8175	1	1
                        Seattle	null	0	0	564	1	1	null	0	0	608	1	1
                        """);
    }

    @Test
    public void testPivotWithMultipleAliasedAggregatesExplicitGroupByWithForAliases() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population) as total,
                    COUNT(population) as count
                    FOR
                        year IN (2000 AS '2K00', 2010 AS '2K10')
                        country IN ('NL' AS Netherlands, 'US' AS 'United States')
                    GROUP BY name
                ) order by name;
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        ----------------------------------------------
                        | Id | Operation          | Table  | Workers |
                        ----------------------------------------------
                        |  0 | Sort               |        |       1 |
                        |  1 | └─Group By         |        |       1 |
                        |  2 |   └─Projection     |        |       1 |
                        |  3 |     └─Group By     |        |       1 |
                        |* 4 |       └─Table Scan | cities |       1 |
                        ----------------------------------------------
                        
                          0 - keys: [name]
                          1 - keys: [name]
                              values: [first_not_null(case(cse, total, null)) AS 2K00_Netherlands_total, sum(case(cse, count, 0)) AS 2K00_Netherlands_count, first_not_null(case(cse1, total, null)) AS 2K00_United States_total, sum(case(cse1, count, 0)) AS 2K00_United States_count, first_not_null(case(cse2, total, null)) AS 2K10_Netherlands_total, sum(case(cse2, count, 0)) AS 2K10_Netherlands_count, first_not_null(case(cse3, total, null)) AS 2K10_United States_total, sum(case(cse3, count, 0)) AS 2K10_United States_count]
                          2 - columns: [name, total, count, year = 2000 AND country = 'NL' AS cse, year = 2000 AND country = 'US' AS cse1, year = 2010 AND country = 'NL' AS cse2, year = 2010 AND country = 'US' AS cse3]
                          3 - keys: [name, year, country]
                              values: [sum(population) AS total, count(population)]
                          4 - filter: year IN (2000, 2010) AND country IN ('NL', 'US')
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [name]
                            GroupBy vectorized: false
                              keys: [name]
                              values: [first_not_null(case([(year=2000 and country='NL'),total,nullL])),sum(case([(year=2000 and country='NL'),count,0L])),first_not_null(case([(year=2000 and country='US'),total,nullL])),sum(case([(year=2000 and country='US'),count,0L])),first_not_null(case([(year=2010 and country='NL'),total,nullL])),sum(case([(year=2010 and country='NL'),count,0L])),first_not_null(case([(year=2010 and country='US'),total,nullL])),sum(case([(year=2010 and country='US'),count,0L]))]
                                Async JIT Group By workers: 1
                                  keys: [name,year,country]
                                  values: [sum(population),count(population)]
                                  filter: (year in [2000,2010] and country in [NL,US])
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("name\t2K00_Netherlands_total\t2K00_Netherlands_count\t2K00_United States_total\t2K00_United States_count\t2K10_Netherlands_total\t2K10_Netherlands_count\t2K10_United States_total\t2K10_United States_count\n", """
                        name	2K00_Netherlands_total	2K00_Netherlands_count	2K00_United States_total	2K00_United States_count	2K10_Netherlands_total	2K10_Netherlands_count	2K10_United States_total	2K10_United States_count
                        Amsterdam	1005	1	null	0	1065	1	null	0
                        New York City	null	0	8015	1	null	0	8175	1
                        Seattle	null	0	564	1	null	0	608	1
                        """);
    }

    @Test
    public void testPivotWithMultipleAliasedAggregatesImplicitGroupBy() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population) as total,
                    COUNT(population) as count
                    FOR
                        year IN (2000, 2010)
                        country IN ('NL', 'US')
                );
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .noRandomAccess()
                .expectSize()
                .withBatchPlan("""
                        ----------------------------------------------
                        | Id | Operation          | Table  | Workers |
                        ----------------------------------------------
                        |  0 | Projection         |        |       1 |
                        |  1 | └─Group By         |        |       1 |
                        |  2 |   └─Projection     |        |       1 |
                        |  3 |     └─Group By     |        |       1 |
                        |* 4 |       └─Table Scan | cities |       1 |
                        ----------------------------------------------
                        
                          0 - columns: [2000_NL_total, case(pivot_cell_present, 2000_NL_count, 0) AS 2000_NL_count, 2000_US_total, case(pivot_cell_present1, 2000_US_count, 0) AS 2000_US_count, 2010_NL_total, case(pivot_cell_present2, 2010_NL_count, 0) AS 2010_NL_count, 2010_US_total, case(pivot_cell_present3, 2010_US_count, 0) AS 2010_US_count]
                          1 - values: [first_not_null(case(cse, total, null)) AS 2000_NL_total, first_not_null(case(cse, count, null)) AS 2000_NL_count, first_not_null(case(cse1, total, null)) AS 2000_US_total, first_not_null(case(cse1, count, null)) AS 2000_US_count, first_not_null(case(cse2, total, null)) AS 2010_NL_total, first_not_null(case(cse2, count, null)) AS 2010_NL_count, first_not_null(case(cse3, total, null)) AS 2010_US_total, first_not_null(case(cse3, count, null)) AS 2010_US_count, bool_or(cse) AS pivot_cell_present, bool_or(cse1) AS pivot_cell_present1, bool_or(cse2) AS pivot_cell_present2, bool_or(cse3) AS pivot_cell_present3]
                          2 - columns: [total, count, year = 2000 AND country = 'NL' AS cse, year = 2000 AND country = 'US' AS cse1, year = 2010 AND country = 'NL' AS cse2, year = 2010 AND country = 'US' AS cse3]
                          3 - keys: [year, country]
                              values: [sum(population) AS total, count(population)]
                          4 - filter: year IN (2000, 2010) AND country IN ('NL', 'US')
                        """)
                .withPlan("""
                        VirtualRecord
                          functions: [2000_NL_total,case([pivot_cell_present,2000_NL_count,0L]),2000_US_total,case([pivot_cell_present1,2000_US_count,0L]),2010_NL_total,case([pivot_cell_present2,2010_NL_count,0L]),2010_US_total,case([pivot_cell_present3,2010_US_count,0L])]
                            GroupBy vectorized: false
                              values: [first_not_null(case([(year=2000 and country='NL'),total,nullL])),first_not_null(case([(year=2000 and country='NL'),count,nullL])),first_not_null(case([(year=2000 and country='US'),total,nullL])),first_not_null(case([(year=2000 and country='US'),count,nullL])),first_not_null(case([(year=2010 and country='NL'),total,nullL])),first_not_null(case([(year=2010 and country='NL'),count,nullL])),first_not_null(case([(year=2010 and country='US'),total,nullL])),first_not_null(case([(year=2010 and country='US'),count,nullL])),bool_or((year=2000 and country='NL')),bool_or((year=2000 and country='US')),bool_or((year=2010 and country='NL')),bool_or((year=2010 and country='US'))]
                                Async JIT Group By workers: 1
                                  keys: [year,country]
                                  values: [sum(population),count(population)]
                                  filter: (year in [2000,2010] and country in [NL,US])
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("""
                        2000_NL_total\t2000_NL_count\t2000_US_total\t2000_US_count\t2010_NL_total\t2010_NL_count\t2010_US_total\t2010_US_count
                        null\t0\tnull\t0\tnull\t0\tnull\t0
                        """, """
                        2000_NL_total\t2000_NL_count\t2000_US_total\t2000_US_count\t2010_NL_total\t2010_NL_count\t2010_US_total\t2010_US_count
                        1005\t1\t8579\t2\t1065\t1\t8783\t2
                        """);
    }

    @Test
    public void testPivotWithMultipleFor() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population)
                    FOR
                        year IN (2000)
                        country IN ('NL')
                    GROUP BY country
                ) order by country;
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Sort             |        |       1 |
                        |  1 | └─Group By       |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | cities |       1 |
                        --------------------------------------------
                        
                          0 - keys: [country]
                          1 - keys: [country]
                              values: [first_not_null(case(year = 2000 AND country = 'NL', SUM(population), null)) AS 2000_NL]
                          2 - keys: [country, year]
                              values: [sum(population) AS SUM(population)]
                          3 - filter: year IN (2000) AND country IN ('NL')
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [country]
                            GroupBy vectorized: false
                              keys: [country]
                              values: [first_not_null(case([(year=2000 and country_2='NL'),SUM(population),nullL]))]
                                SelectedRecord
                                    Async JIT Group By workers: 1
                                      keys: [country,year]
                                      values: [sum(population)]
                                      filter: (year in [2000] and country in [NL])
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cities
                        """)
                .returns("country\t2000_NL\n", """
                        country	2000_NL
                        NL	1005
                        """);
    }

    @Test
    public void testPivotWithMultipleForAndAggregatesOrderedAndLimited() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population),
                    AVG(population)
                    FOR
                        year IN (2000)
                        country IN ('NL')
                    GROUP BY country
                ) ORDER BY country DESC LIMIT 1;
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Top K            |        |       1 |
                        |  1 | └─Projection     |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | cities |       1 |
                        --------------------------------------------
                        
                          0 - keys: [country desc]
                              limit: 1
                              keys: [country]
                          1 - columns: [country, SUM(population), AVG(population), year = 2000 AND country = 'NL' AS cse]
                          2 - keys: [country, year]
                              values: [sum(population) AS SUM(population), avg(population) AS AVG(population)]
                          3 - filter: year IN (2000) AND country IN ('NL')
                        
                        Note
                          - operation 0 fuses partition merge into top-N
                        """)
                .withPlan("""
                        Encode sort light lo: 1
                          keys: [country desc]
                            GroupBy vectorized: false
                              keys: [country]
                              values: [first_not_null(case([(year=2000 and country_2='NL'),SUM(population),nullL])),first_not_null(case([(year=2000 and country_2='NL'),AVG(population),NaN]))]
                                SelectedRecord
                                    Async JIT Group By workers: 1
                                      keys: [country,year]
                                      values: [sum(population),avg(population)]
                                      filter: (year in [2000] and country in [NL])
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cities
                        """)
                .returns("country\t2000_NL_SUM(population)\t2000_NL_AVG(population)\n", """
                        country	2000_NL_SUM(population)	2000_NL_AVG(population)
                        NL	1005	1005.0
                        """);
    }

    @Test
    public void testPivotWithMultipleForExprs() throws Exception {
        assertQuery("""
                cities PIVOT (
                    SUM(population)
                    FOR
                        year IN (2000, 2010, 2020)
                        country in ('NL', 'US')
                    GROUP BY name
                );
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Group By         |        |       1 |
                        |  1 | └─Projection     |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | cities |       1 |
                        --------------------------------------------
                        
                          0 - keys: [name]
                              values: [first_not_null(case(cse AND country = 'NL', SUM(population), null)) AS 2000_NL, first_not_null(case(cse AND country = 'US', SUM(population), null)) AS 2000_US, first_not_null(case(cse1 AND country = 'NL', SUM(population), null)) AS 2010_NL, first_not_null(case(cse1 AND country = 'US', SUM(population), null)) AS 2010_US, first_not_null(case(cse2 AND country = 'NL', SUM(population), null)) AS 2020_NL, first_not_null(case(cse2 AND country = 'US', SUM(population), null)) AS 2020_US]
                          1 - columns: [name, country, SUM(population), year = 2000 AS cse, year = 2010 AS cse1, year = 2020 AS cse2]
                          2 - keys: [name, year, country]
                              values: [sum(population) AS SUM(population)]
                          3 - filter: year IN (2000, 2010, 2020) AND country IN ('NL', 'US')
                        """)
                .withPlan("""
                        GroupBy vectorized: false
                          keys: [name]
                          values: [first_not_null(case([(year=2000 and country='NL'),SUM(population),nullL])),first_not_null(case([(year=2000 and country='US'),SUM(population),nullL])),first_not_null(case([(year=2010 and country='NL'),SUM(population),nullL])),first_not_null(case([(year=2010 and country='US'),SUM(population),nullL])),first_not_null(case([(year=2020 and country='NL'),SUM(population),nullL])),first_not_null(case([(year=2020 and country='US'),SUM(population),nullL]))]
                            Async JIT Group By workers: 1
                              keys: [name,year,country]
                              values: [sum(population)]
                              filter: (year in [2000,2010,2020] and country in [NL,US])
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cities
                        """)
                .returns("name\t2000_NL\t2000_US\t2010_NL\t2010_US\t2020_NL\t2020_US\n", """
                        name\t2000_NL\t2000_US\t2010_NL\t2010_US\t2020_NL\t2020_US
                        Amsterdam\t1005\tnull\t1065\tnull\t1158\tnull
                        Seattle\tnull\t564\tnull\t608\tnull\t738
                        New York City\tnull\t8015\tnull\t8175\tnull\t8772
                        """);
    }

    @Test
    public void testPivotWithMultipleForExprsAndMultipleAggregates() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population),
                    COUNT(population)
                    FOR
                        year IN (2000, 2010, 2020)
                        name IN ( 'Amsterdam', 'Seattle', 'New York City')
                        country in ('NL', 'US')
                );
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .noRandomAccess()
                .expectSize()
                .withBatchPlan("""
                        ----------------------------------------------
                        | Id | Operation          | Table  | Workers |
                        ----------------------------------------------
                        |  0 | Projection         |        |       1 |
                        |  1 | └─Group By         |        |       1 |
                        |  2 |   └─Projection     |        |       1 |
                        |  3 |     └─Group By     |        |       1 |
                        |* 4 |       └─Table Scan | cities |       1 |
                        ----------------------------------------------
                        
                          0 - columns: [2000_Amsterdam_NL_SUM(population), case(pivot_cell_present, 2000_Amsterdam_NL_COUNT(population), 0) AS 2000_Amsterdam_NL_COUNT(population), 2000_Amsterdam_US_SUM(population), case(pivot_cell_present1, 2000_Amsterdam_US_COUNT(population), 0) AS 2000_Amsterdam_US_COUNT(population), 2000_Seattle_NL_SUM(population), case(pivot_cell_present2, 2000_Seattle_NL_COUNT(population), 0) AS 2000_Seattle_NL_COUNT(population), 2000_Seattle_US_SUM(population), case(pivot_cell_present3, 2000_Seattle_US_COUNT(population), 0) AS 2000_Seattle_US_COUNT(population), 2000_New York City_NL_SUM(population), case(pivot_cell_present4, 2000_New York City_NL_COUNT(population), 0) AS 2000_New York City_NL_COUNT(population), 2000_New York City_US_SUM(population), case(pivot_cell_present5, 2000_New York City_US_COUNT(population), 0) AS 2000_New York City_US_COUNT(population), 2010_Amsterdam_NL_SUM(population), case(pivot_cell_present6, 2010_Amsterdam_NL_COUNT(population), 0) AS 2010_Amsterdam_NL_COUNT(population), 2010_Amsterdam_US_SUM(population), case(pivot_cell_present7, 2010_Amsterdam_US_COUNT(population), 0) AS 2010_Amsterdam_US_COUNT(population), 2010_Seattle_NL_SUM(population), case(pivot_cell_present8, 2010_Seattle_NL_COUNT(population), 0) AS 2010_Seattle_NL_COUNT(population), 2010_Seattle_US_SUM(population), case(pivot_cell_present9, 2010_Seattle_US_COUNT(population), 0) AS 2010_Seattle_US_COUNT(population), 2010_New York City_NL_SUM(population), case(pivot_cell_present10, 2010_New York City_NL_COUNT(population), 0) AS 2010_New York City_NL_COUNT(population), 2010_New York City_US_SUM(population), case(pivot_cell_present11, 2010_New York City_US_COUNT(population), 0) AS 2010_New York City_US_COUNT(population), 2020_Amsterdam_NL_SUM(population), case(pivot_cell_present12, 2020_Amsterdam_NL_COUNT(population), 0) AS 2020_Amsterdam_NL_COUNT(population), 2020_Amsterdam_US_SUM(population), case(pivot_cell_present13, 2020_Amsterdam_US_COUNT(population), 0) AS 2020_Amsterdam_US_COUNT(population), 2020_Seattle_NL_SUM(population), case(pivot_cell_present14, 2020_Seattle_NL_COUNT(population), 0) AS 2020_Seattle_NL_COUNT(population), 2020_Seattle_US_SUM(population), case(pivot_cell_present15, 2020_Seattle_US_COUNT(population), 0) AS 2020_Seattle_US_COUNT(population), 2020_New York City_NL_SUM(population), case(pivot_cell_present16, 2020_New York City_NL_COUNT(population), 0) AS 2020_New York City_NL_COUNT(population), 2020_New York City_US_SUM(population), case(pivot_cell_present17, 2020_New York City_US_COUNT(population), 0) AS 2020_New York City_US_COUNT(population)]
                          1 - values: [first_not_null(case(cse, SUM(population), null)) AS 2000_Amsterdam_NL_SUM(population), first_not_null(case(cse, COUNT(population), null)) AS 2000_Amsterdam_NL_COUNT(population), first_not_null(case(cse1, SUM(population), null)) AS 2000_Amsterdam_US_SUM(population), first_not_null(case(cse1, COUNT(population), null)) AS 2000_Amsterdam_US_COUNT(population), first_not_null(case(cse2, SUM(population), null)) AS 2000_Seattle_NL_SUM(population), first_not_null(case(cse2, COUNT(population), null)) AS 2000_Seattle_NL_COUNT(population), first_not_null(case(cse3, SUM(population), null)) AS 2000_Seattle_US_SUM(population), first_not_null(case(cse3, COUNT(population), null)) AS 2000_Seattle_US_COUNT(population), first_not_null(case(cse4, SUM(population), null)) AS 2000_New York City_NL_SUM(population), first_not_null(case(cse4, COUNT(population), null)) AS 2000_New York City_NL_COUNT(population), first_not_null(case(cse5, SUM(population), null)) AS 2000_New York City_US_SUM(population), first_not_null(case(cse5, COUNT(population), null)) AS 2000_New York City_US_COUNT(population), first_not_null(case(cse6, SUM(population), null)) AS 2010_Amsterdam_NL_SUM(population), first_not_null(case(cse6, COUNT(population), null)) AS 2010_Amsterdam_NL_COUNT(population), first_not_null(case(cse7, SUM(population), null)) AS 2010_Amsterdam_US_SUM(population), first_not_null(case(cse7, COUNT(population), null)) AS 2010_Amsterdam_US_COUNT(population), first_not_null(case(cse8, SUM(population), null)) AS 2010_Seattle_NL_SUM(population), first_not_null(case(cse8, COUNT(population), null)) AS 2010_Seattle_NL_COUNT(population), first_not_null(case(cse9, SUM(population), null)) AS 2010_Seattle_US_SUM(population), first_not_null(case(cse9, COUNT(population), null)) AS 2010_Seattle_US_COUNT(population), first_not_null(case(cse10, SUM(population), null)) AS 2010_New York City_NL_SUM(population), first_not_null(case(cse10, COUNT(population), null)) AS 2010_New York City_NL_COUNT(population), first_not_null(case(cse11, SUM(population), null)) AS 2010_New York City_US_SUM(population), first_not_null(case(cse11, COUNT(population), null)) AS 2010_New York City_US_COUNT(population), first_not_null(case(cse12, SUM(population), null)) AS 2020_Amsterdam_NL_SUM(population), first_not_null(case(cse12, COUNT(population), null)) AS 2020_Amsterdam_NL_COUNT(population), first_not_null(case(cse13, SUM(population), null)) AS 2020_Amsterdam_US_SUM(population), first_not_null(case(cse13, COUNT(population), null)) AS 2020_Amsterdam_US_COUNT(population), first_not_null(case(cse14, SUM(population), null)) AS 2020_Seattle_NL_SUM(population), first_not_null(case(cse14, COUNT(population), null)) AS 2020_Seattle_NL_COUNT(population), first_not_null(case(cse15, SUM(population), null)) AS 2020_Seattle_US_SUM(population), first_not_null(case(cse15, COUNT(population), null)) AS 2020_Seattle_US_COUNT(population), first_not_null(case(cse16, SUM(population), null)) AS 2020_New York City_NL_SUM(population), first_not_null(case(cse16, COUNT(population), null)) AS 2020_New York City_NL_COUNT(population), first_not_null(case(cse17, SUM(population), null)) AS 2020_New York City_US_SUM(population), first_not_null(case(cse17, COUNT(population), null)) AS 2020_New York City_US_COUNT(population), bool_or(cse) AS pivot_cell_present, bool_or(cse1) AS pivot_cell_present1, bool_or(cse2) AS pivot_cell_present2, bool_or(cse3) AS pivot_cell_present3, bool_or(cse4) AS pivot_cell_present4, bool_or(cse5) AS pivot_cell_present5, bool_or(cse6) AS pivot_cell_present6, bool_or(cse7) AS pivot_cell_present7, bool_or(cse8) AS pivot_cell_present8, bool_or(cse9) AS pivot_cell_present9, bool_or(cse10) AS pivot_cell_present10, bool_or(cse11) AS pivot_cell_present11, bool_or(cse12) AS pivot_cell_present12, bool_or(cse13) AS pivot_cell_present13, bool_or(cse14) AS pivot_cell_present14, bool_or(cse15) AS pivot_cell_present15, bool_or(cse16) AS pivot_cell_present16, bool_or(cse17) AS pivot_cell_present17]
                          2 - columns: [SUM(population), COUNT(population), year = 2000 AND name = 'Amsterdam' AND country = 'NL' AS cse, year = 2000 AND name = 'Amsterdam' AND country = 'US' AS cse1, year = 2000 AND name = 'Seattle' AND country = 'NL' AS cse2, year = 2000 AND name = 'Seattle' AND country = 'US' AS cse3, year = 2000 AND name = 'New York City' AND country = 'NL' AS cse4, year = 2000 AND name = 'New York City' AND country = 'US' AS cse5, year = 2010 AND name = 'Amsterdam' AND country = 'NL' AS cse6, year = 2010 AND name = 'Amsterdam' AND country = 'US' AS cse7, year = 2010 AND name = 'Seattle' AND country = 'NL' AS cse8, year = 2010 AND name = 'Seattle' AND country = 'US' AS cse9, year = 2010 AND name = 'New York City' AND country = 'NL' AS cse10, year = 2010 AND name = 'New York City' AND country = 'US' AS cse11, year = 2020 AND name = 'Amsterdam' AND country = 'NL' AS cse12, year = 2020 AND name = 'Amsterdam' AND country = 'US' AS cse13, year = 2020 AND name = 'Seattle' AND country = 'NL' AS cse14, year = 2020 AND name = 'Seattle' AND country = 'US' AS cse15, year = 2020 AND name = 'New York City' AND country = 'NL' AS cse16, year = 2020 AND name = 'New York City' AND country = 'US' AS cse17]
                          3 - keys: [year, name, country]
                              values: [sum(population) AS SUM(population), count(population) AS COUNT(population)]
                          4 - filter: year IN (2000, 2010, 2020) AND name IN ('Amsterdam', 'Seattle', 'New York City') AND country IN ('NL', 'US')
                        """)
                .withPlan("""
                        VirtualRecord
                          functions: [2000_Amsterdam_NL_SUM(population),case([pivot_cell_present,2000_Amsterdam_NL_COUNT(population),0L]),2000_Amsterdam_US_SUM(population),case([pivot_cell_present1,2000_Amsterdam_US_COUNT(population),0L]),2000_Seattle_NL_SUM(population),case([pivot_cell_present2,2000_Seattle_NL_COUNT(population),0L]),2000_Seattle_US_SUM(population),case([pivot_cell_present3,2000_Seattle_US_COUNT(population),0L]),2000_New York City_NL_SUM(population),case([pivot_cell_present4,2000_New York City_NL_COUNT(population),0L]),2000_New York City_US_SUM(population),case([pivot_cell_present5,2000_New York City_US_COUNT(population),0L]),2010_Amsterdam_NL_SUM(population),case([pivot_cell_present6,2010_Amsterdam_NL_COUNT(population),0L]),2010_Amsterdam_US_SUM(population),case([pivot_cell_present7,2010_Amsterdam_US_COUNT(population),0L]),2010_Seattle_NL_SUM(population),case([pivot_cell_present8,2010_Seattle_NL_COUNT(population),0L]),2010_Seattle_US_SUM(population),case([pivot_cell_present9,2010_Seattle_US_COUNT(population),0L]),2010_New York City_NL_SUM(population),case([pivot_cell_present10,2010_New York City_NL_COUNT(population),0L]),2010_New York City_US_SUM(population),case([pivot_cell_present11,2010_New York City_US_COUNT(population),0L]),2020_Amsterdam_NL_SUM(population),case([pivot_cell_present12,2020_Amsterdam_NL_COUNT(population),0L]),2020_Amsterdam_US_SUM(population),case([pivot_cell_present13,2020_Amsterdam_US_COUNT(population),0L]),2020_Seattle_NL_SUM(population),case([pivot_cell_present14,2020_Seattle_NL_COUNT(population),0L]),2020_Seattle_US_SUM(population),case([pivot_cell_present15,2020_Seattle_US_COUNT(population),0L]),2020_New York City_NL_SUM(population),case([pivot_cell_present16,2020_New York City_NL_COUNT(population),0L]),2020_New York City_US_SUM(population),case([pivot_cell_present17,2020_New York City_US_COUNT(population),0L])]
                            GroupBy vectorized: false
                              values: [first_not_null(case([(year=2000 and name='Amsterdam' and country='NL'),SUM(population),nullL])),first_not_null(case([(year=2000 and name='Amsterdam' and country='NL'),COUNT(population),nullL])),first_not_null(case([(year=2000 and name='Amsterdam' and country='US'),SUM(population),nullL])),first_not_null(case([(year=2000 and name='Amsterdam' and country='US'),COUNT(population),nullL])),first_not_null(case([(year=2000 and name='Seattle' and country='NL'),SUM(population),nullL])),first_not_null(case([(year=2000 and name='Seattle' and country='NL'),COUNT(population),nullL])),first_not_null(case([(year=2000 and name='Seattle' and country='US'),SUM(population),nullL])),first_not_null(case([(year=2000 and name='Seattle' and country='US'),COUNT(population),nullL])),first_not_null(case([(year=2000 and name='New York City' and country='NL'),SUM(population),nullL])),first_not_null(case([(year=2000 and name='New York City' and country='NL'),COUNT(population),nullL])),first_not_null(case([(year=2000 and name='New York City' and country='US'),SUM(population),nullL])),first_not_null(case([(year=2000 and name='New York City' and country='US'),COUNT(population),nullL])),first_not_null(case([(year=2010 and name='Amsterdam' and country='NL'),SUM(population),nullL])),first_not_null(case([(year=2010 and name='Amsterdam' and country='NL'),COUNT(population),nullL])),first_not_null(case([(year=2010 and name='Amsterdam' and country='US'),SUM(population),nullL])),first_not_null(case([(year=2010 and name='Amsterdam' and country='US'),COUNT(population),nullL])),first_not_null(case([(year=2010 and name='Seattle' and country='NL'),SUM(population),nullL])),first_not_null(case([(year=2010 and name='Seattle' and country='NL'),COUNT(population),nullL])),first_not_null(case([(year=2010 and name='Seattle' and country='US'),SUM(population),nullL])),first_not_null(case([(year=2010 and name='Seattle' and country='US'),COUNT(population),nullL])),first_not_null(case([(year=2010 and name='New York City' and country='NL'),SUM(population),nullL])),first_not_null(case([(year=2010 and name='New York City' and country='NL'),COUNT(population),nullL])),first_not_null(case([(year=2010 and name='New York City' and country='US'),SUM(population),nullL])),first_not_null(case([(year=2010 and name='New York City' and country='US'),COUNT(population),nullL])),first_not_null(case([(year=2020 and name='Amsterdam' and country='NL'),SUM(population),nullL])),first_not_null(case([(year=2020 and name='Amsterdam' and country='NL'),COUNT(population),nullL])),first_not_null(case([(year=2020 and name='Amsterdam' and country='US'),SUM(population),nullL])),first_not_null(case([(year=2020 and name='Amsterdam' and country='US'),COUNT(population),nullL])),first_not_null(case([(year=2020 and name='Seattle' and country='NL'),SUM(population),nullL])),first_not_null(case([(year=2020 and name='Seattle' and country='NL'),COUNT(population),nullL])),first_not_null(case([(year=2020 and name='Seattle' and country='US'),SUM(population),nullL])),first_not_null(case([(year=2020 and name='Seattle' and country='US'),COUNT(population),nullL])),first_not_null(case([(year=2020 and name='New York City' and country='NL'),SUM(population),nullL])),first_not_null(case([(year=2020 and name='New York City' and country='NL'),COUNT(population),nullL])),first_not_null(case([(year=2020 and name='New York City' and country='US'),SUM(population),nullL])),first_not_null(case([(year=2020 and name='New York City' and country='US'),COUNT(population),nullL])),bool_or((year=2000 and name='Amsterdam' and country='NL')),bool_or((year=2000 and name='Amsterdam' and country='US')),bool_or((year=2000 and name='Seattle' and country='NL')),bool_or((year=2000 and name='Seattle' and country='US')),bool_or((year=2000 and name='New York City' and country='NL')),bool_or((year=2000 and name='New York City' and country='US')),bool_or((year=2010 and name='Amsterdam' and country='NL')),bool_or((year=2010 and name='Amsterdam' and country='US')),bool_or((year=2010 and name='Seattle' and country='NL')),bool_or((year=2010 and name='Seattle' and country='US')),bool_or((year=2010 and name='New York City' and country='NL')),bool_or((year=2010 and name='New York City' and country='US')),bool_or((year=2020 and name='Amsterdam' and country='NL')),bool_or((year=2020 and name='Amsterdam' and country='US')),bool_or((year=2020 and name='Seattle' and country='NL')),bool_or((year=2020 and name='Seattle' and country='US')),bool_or((year=2020 and name='New York City' and country='NL')),bool_or((year=2020 and name='New York City' and country='US'))]
                                Async JIT Group By workers: 1
                                  keys: [year,name,country]
                                  values: [sum(population),count(population)]
                                  filter: (year in [2000,2010,2020] and name in [Amsterdam,Seattle,New York City] and country in [NL,US])
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("""
                        2000_Amsterdam_NL_SUM(population)	2000_Amsterdam_NL_COUNT(population)	2000_Amsterdam_US_SUM(population)	2000_Amsterdam_US_COUNT(population)	2000_Seattle_NL_SUM(population)	2000_Seattle_NL_COUNT(population)	2000_Seattle_US_SUM(population)	2000_Seattle_US_COUNT(population)	2000_New York City_NL_SUM(population)	2000_New York City_NL_COUNT(population)	2000_New York City_US_SUM(population)	2000_New York City_US_COUNT(population)	2010_Amsterdam_NL_SUM(population)	2010_Amsterdam_NL_COUNT(population)	2010_Amsterdam_US_SUM(population)	2010_Amsterdam_US_COUNT(population)	2010_Seattle_NL_SUM(population)	2010_Seattle_NL_COUNT(population)	2010_Seattle_US_SUM(population)	2010_Seattle_US_COUNT(population)	2010_New York City_NL_SUM(population)	2010_New York City_NL_COUNT(population)	2010_New York City_US_SUM(population)	2010_New York City_US_COUNT(population)	2020_Amsterdam_NL_SUM(population)	2020_Amsterdam_NL_COUNT(population)	2020_Amsterdam_US_SUM(population)	2020_Amsterdam_US_COUNT(population)	2020_Seattle_NL_SUM(population)	2020_Seattle_NL_COUNT(population)	2020_Seattle_US_SUM(population)	2020_Seattle_US_COUNT(population)	2020_New York City_NL_SUM(population)	2020_New York City_NL_COUNT(population)	2020_New York City_US_SUM(population)	2020_New York City_US_COUNT(population)
                        null	0	null	0	null	0	null	0	null	0	null	0	null	0	null	0	null	0	null	0	null	0	null	0	null	0	null	0	null	0	null	0	null	0	null	0
                        """, """
                        2000_Amsterdam_NL_SUM(population)	2000_Amsterdam_NL_COUNT(population)	2000_Amsterdam_US_SUM(population)	2000_Amsterdam_US_COUNT(population)	2000_Seattle_NL_SUM(population)	2000_Seattle_NL_COUNT(population)	2000_Seattle_US_SUM(population)	2000_Seattle_US_COUNT(population)	2000_New York City_NL_SUM(population)	2000_New York City_NL_COUNT(population)	2000_New York City_US_SUM(population)	2000_New York City_US_COUNT(population)	2010_Amsterdam_NL_SUM(population)	2010_Amsterdam_NL_COUNT(population)	2010_Amsterdam_US_SUM(population)	2010_Amsterdam_US_COUNT(population)	2010_Seattle_NL_SUM(population)	2010_Seattle_NL_COUNT(population)	2010_Seattle_US_SUM(population)	2010_Seattle_US_COUNT(population)	2010_New York City_NL_SUM(population)	2010_New York City_NL_COUNT(population)	2010_New York City_US_SUM(population)	2010_New York City_US_COUNT(population)	2020_Amsterdam_NL_SUM(population)	2020_Amsterdam_NL_COUNT(population)	2020_Amsterdam_US_SUM(population)	2020_Amsterdam_US_COUNT(population)	2020_Seattle_NL_SUM(population)	2020_Seattle_NL_COUNT(population)	2020_Seattle_US_SUM(population)	2020_Seattle_US_COUNT(population)	2020_New York City_NL_SUM(population)	2020_New York City_NL_COUNT(population)	2020_New York City_US_SUM(population)	2020_New York City_US_COUNT(population)
                        1005	1	null	0	null	0	564	1	null	0	8015	1	1065	1	null	0	null	0	608	1	null	0	8175	1	1158	1	null	0	null	0	738	1	null	0	8772	1
                        """);
    }

    @Test
    public void testPivotWithMultipleGroupBy() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population)
                    FOR
                        year IN (2000, 2010, 2020)
                        GROUP BY country, name
                ) order by country, name;
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Sort             |        |       1 |
                        |  1 | └─Group By       |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | cities |       1 |
                        --------------------------------------------
                        
                          0 - keys: [country, name]
                          1 - keys: [country, name]
                              values: [first_not_null(switch(year, 2000, SUM(population), null)) AS 2000, first_not_null(switch(year, 2010, SUM(population), null)) AS 2010, first_not_null(switch(year, 2020, SUM(population), null)) AS 2020]
                          2 - keys: [country, name, year]
                              values: [sum(population) AS SUM(population)]
                          3 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [country, name]
                            GroupBy vectorized: false
                              keys: [country,name]
                              values: [first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year]))]
                                Async JIT Group By workers: 1
                                  keys: [country,name,year]
                                  values: [sum(population)]
                                  filter: year in [2000,2010,2020]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("country\tname\t2000\t2010\t2020\n", """
                        country	name	2000	2010	2020
                        NL	Amsterdam	1005	1065	1158
                        US	New York City	8015	8175	8772
                        US	Seattle	564	608	738
                        """);
    }

    @Test
    public void testPivotWithNoMatchingForValues() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            // DUCKDB result:
            // ┌─────────┬────────┬────────┐
            // │ country │  1990  │  1995  │
            // │ varchar │ int128 │ int128 │
            // ├─────────┼────────┼────────┤
            // │ NL      │   NULL │   NULL │
            // │ US      │   NULL │   NULL │
            // └─────────┴────────┴────────┘
            //
            // We return empty rows because PivotBinder.bindPivot() pushes IN filter
            // conditions down to the inner query, so no rows match when FOR values don't
            // exist in the data (e.g., year IN (1990, 1995) filters out all rows).
            // This behavior is kept for performance reasons.
            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        SUM(population)
                        FOR year IN (1990, 1995)
                        GROUP BY country
                    ) ORDER BY country
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            country\t1990\t1995
                            """);
        });
    }

    @Test
    public void testPivotWithNonDistinctQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlTrades);
            execute(dmlTrades);

            String query = """
                    SELECT * FROM (
                         SELECT timestamp, symbol, side, AVG(price) price, AVG(amount) amount FROM trades SAMPLE BY 100T
                    )
                    PIVOT (
                        sum(price)
                        FOR symbol IN (select symbol from trades ORDER BY symbol LIMIT 10)
                            side IN ('buy', 'sell')
                        GROUP BY timestamp
                    ) ORDER BY timestamp
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation           | Table  | Workers |
                            -----------------------------------------------
                            |  0 | Stream Group By     |        |       1 |
                            |  1 | └─Stream Group By   |        |       1 |
                            |  2 |   └─Stream Group By |        |       1 |
                            |* 3 |     └─Table Scan    | trades |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [timestamp]
                                  values: [first_not_null(case(symbol = 'ADA-USD' AND side = 'buy', sum(price), NaN)) AS ADA-USD_buy, first_not_null(case(symbol = 'ADA-USD' AND side = 'sell', sum(price), NaN)) AS ADA-USD_sell, first_not_null(case(symbol = 'ADA-USDT' AND side = 'buy', sum(price), NaN)) AS ADA-USDT_buy, first_not_null(case(symbol = 'ADA-USDT' AND side = 'sell', sum(price), NaN)) AS ADA-USDT_sell, first_not_null(case(symbol = 'BTC-USD' AND side = 'buy', sum(price), NaN)) AS BTC-USD_buy, first_not_null(case(symbol = 'BTC-USD' AND side = 'sell', sum(price), NaN)) AS BTC-USD_sell]
                              1 - keys: [timestamp, symbol, side]
                                  values: [sum(price) AS sum(price)]
                              2 - keys: [timestamp_floor_utc('100T', timestamp, null, '00:00', null) AS timestamp, symbol, side]
                                  values: [avg(price) AS price]
                              3 - filter: symbol IN ('ADA-USD', 'ADA-USDT', 'BTC-USD') AND side IN ('buy', 'sell')
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .withPlan("""
                            Stream Group By
                              keys: [timestamp]
                              values: [first_not_null(case([(symbol='ADA-USD' and side='buy'),sum(price),NaN])),first_not_null(case([(symbol='ADA-USD' and side='sell'),sum(price),NaN])),first_not_null(case([(symbol='ADA-USDT' and side='buy'),sum(price),NaN])),first_not_null(case([(symbol='ADA-USDT' and side='sell'),sum(price),NaN])),first_not_null(case([(symbol='BTC-USD' and side='buy'),sum(price),NaN])),first_not_null(case([(symbol='BTC-USD' and side='sell'),sum(price),NaN]))]
                                Stream Group By
                                  segmentKey: timestamp
                                  keys: [timestamp,symbol,side]
                                  values: [sum(price)]
                                    Async JIT Stream Group By workers: 1
                                      segmentKey: timestamp_floor_utc('100T',timestamp)
                                      keys: [timestamp,symbol,side]
                                      keyFunctions: [timestamp_floor_utc('100T',timestamp)]
                                      values: [avg(price)]
                                      filter: (symbol in [ADA-USD,ADA-USDT,BTC-USD] and side in [buy,sell])
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                            """)
                    .returns("""
                            timestamp	ADA-USD_buy	ADA-USD_sell	ADA-USDT_buy	ADA-USDT_sell	BTC-USD_buy	BTC-USD_sell
                            2024-12-19T08:10:00.000000Z	null	0.9716	null	0.9716	null	null
                            2024-12-19T08:10:00.100000Z	null	null	null	null	101502.2	101502.1
                            2024-12-19T08:10:00.200000Z	null	null	null	null	101502.2	null
                            2024-12-19T08:10:00.400000Z	null	null	null	null	101502.2	null
                            2024-12-19T08:10:00.500000Z	null	0.9716	null	0.9716	null	null
                            2024-12-19T08:10:00.600000Z	null	null	null	null	101502.2	null
                            2024-12-19T08:10:00.700000Z	null	null	null	null	101500.66666666667	101500.57777777778
                            2024-12-19T08:10:00.900000Z	null	null	null	null	101497.6	101497.25
                            """);
        });
    }

    // Tests for various data types in PIVOT IN subqueries

    @Test
    public void testPivotWithNullValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (category SYMBOL, type SYMBOL, value INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', 'X', 10),
                        ('A', 'Y', null),
                        ('B', 'X', null),
                        ('B', 'Y', 30),
                        ('C', 'X', 50),
                        ('C', 'Y', 60),
                        ('D', 'y', 70),
                        ('D', null, 80),
                        ('E', 'null', 90);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(value + 1) + 10
                        FOR type IN (select distinct type from data order by type)
                        GROUP BY category
                    ) ORDER BY category
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category	NULL	X	Y	null_2	y_2
                            A	null	21	null	null	null
                            B	null	null	41	null	null
                            C	null	61	71	null	null
                            D	91	null	null	null	81
                            E	null	null	null	101	null
                            """);
        });
    }

    @Test
    public void testPivotWithOrderBy() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population)
                    FOR
                        year IN (2000, 2010, 2020)
                    GROUP BY country
                )   ORDER BY "2000";
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Sort             |        |       1 |
                        |  1 | └─Group By       |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | cities |       1 |
                        --------------------------------------------
                        
                          0 - keys: [2000]
                          1 - keys: [country]
                              values: [first_not_null(switch(year, 2000, SUM(population), null)) AS 2000, first_not_null(switch(year, 2010, SUM(population), null)) AS 2010, first_not_null(switch(year, 2020, SUM(population), null)) AS 2020]
                          2 - keys: [country, year]
                              values: [sum(population) AS SUM(population)]
                          3 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [2000]
                            GroupBy vectorized: false
                              keys: [country]
                              values: [first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year]))]
                                Async JIT Group By workers: 1
                                  keys: [country,year]
                                  values: [sum(population)]
                                  filter: year in [2000,2010,2020]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("country\t2000\t2010\t2020\n", """
                        country\t2000\t2010\t2020
                        NL\t1005\t1065\t1158
                        US\t8579\t8783\t9510
                        """);
    }

    @Test
    public void testPivotWithOrderByNotPresentInForOrGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlMonthlySales);
            execute(dmlMonthlySales);

            assertQuery("""
                    monthly_sales\s
                    PIVOT (
                      SUM(amount)\s
                      FOR MONTH IN ('JAN', 'FEB', 'MAR')\s
                    )ORDER BY EMPID;""")
                    .fails(86, "Invalid column: EMPID");

            assertQuery("""
                    monthly_sales\s
                    PIVOT (
                      SUM(amount)\s
                      FOR MONTH IN ('JAN', 'FEB', 'MAR')\s
                      GROUP BY EMPID
                    ) ORDER BY EMPID;""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            EMPID	JAN	FEB	MAR
                            1	10400	8000	11000
                            2	39500	90700	12000
                            """);
        });
    }

    @Test
    public void testPivotWithSampleBy() throws Exception {
        assertQuery("""
                (
                  SELECT timestamp, symbol, side, last(price)
                  FROM trades
                  SAMPLE BY 1d
                ) PIVOT (
                  sum(last) as price
                  FOR side in ('buy', 'sell')
                  GROUP BY symbol
                ) order by symbol;
                """)
                .ddl(ddlTrades)
                .mutateWith(dmlTrades)
                .expectSize()
                .withBatchPlan("""
                        -------------------------------------------------
                        | Id | Operation             | Table  | Workers |
                        -------------------------------------------------
                        |  0 | Sort                  |        |       1 |
                        |  1 | └─Group By            |        |       1 |
                        |  2 |   └─Group By          |        |       1 |
                        |  3 |     └─Stream Group By |        |       1 |
                        |* 4 |       └─Table Scan    | trades |       1 |
                        -------------------------------------------------
                        
                          0 - keys: [symbol]
                          1 - keys: [symbol]
                              values: [first_not_null(switch(side, 'buy', price, NaN)) AS buy_price, first_not_null(switch(side, 'sell', price, NaN)) AS sell_price]
                          2 - keys: [symbol, side]
                              values: [sum(last) AS price]
                          3 - keys: [timestamp_floor_utc('1d', timestamp, null, '00:00', null) AS timestamp, symbol, side]
                              values: [last(price)]
                          4 - filter: side IN ('buy', 'sell')
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [symbol]
                            GroupBy vectorized: false
                              keys: [symbol]
                              values: [first_not_null(case([price,NaN,side,switch(side,'buy',price,NaN)])),first_not_null(case([price,NaN,side,switch(side,'sell',price,NaN)]))]
                                GroupBy vectorized: false
                                  keys: [symbol,side]
                                  values: [sum(last)]
                                    Async JIT Stream Group By workers: 1
                                      segmentKey: timestamp_floor_utc('1d',timestamp)
                                      keys: [timestamp,symbol,side]
                                      keyFunctions: [timestamp_floor_utc('1d',timestamp)]
                                      values: [last(price)]
                                      filter: side in [buy,sell]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                        """)
                .returns("symbol\tbuy_price\tsell_price\n", """
                        symbol	buy_price	sell_price
                        ADA-USD	null	0.9716
                        ADA-USDT	null	0.9716
                        BTC-USD	101497.6	101497.0
                        BTC-USDT	101497.6	101497.0
                        DOGE-USD	0.36047	0.36041
                        DOGE-USDT	0.36047	0.36041
                        ETH-USD	3678.01	3678.0
                        ETH-USDC	null	3675.72
                        ETH-USDT	3678.01	3678.0
                        SOL-USD	null	210.41
                        SOL-USDT	null	210.41
                        USDT-USDC	0.9994	null
                        """);
    }

    @Test
    public void testPivotWithStringType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE logs (category SYMBOL, status SYMBOL, message STRING);");
            execute("""
                    INSERT INTO logs VALUES
                        ('error', 'critical', 'msg1'),
                        ('error', 'warning', 'msg2'),
                        ('info', 'critical', 'msg3'),
                        ('info', 'warning', 'msg4');
                    """);

            assertQuery("""
                    SELECT * FROM logs
                    PIVOT (
                        last(message)
                        FOR status IN ('critical', 'warning')
                        GROUP BY category
                    ) ORDER BY category
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\tcritical\twarning
                            error\tmsg1\tmsg2
                            info\tmsg3\tmsg4
                            """);
        });
    }

    @Test
    public void testPivotWithSubqueryDuplicateValues() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);
            execute("CREATE TABLE years (y INT);");
            execute("INSERT INTO years VALUES (2000), (2000), (2010);");

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        SUM(population)
                        FOR year IN (SELECT y FROM years)
                        GROUP BY country
                    ) ORDER BY country
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            country\t2000\t2010
                            NL\t1005\t1065
                            US\t8579\t8783
                            """);
        });
    }

    @Test
    public void testPivotWithTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE events (ts TIMESTAMP, category SYMBOL, value INT) timestamp(ts);");
            execute("""
                    INSERT INTO events VALUES
                        ('2024-01-01', 'A', 10),
                        ('2024-01-01', 'B', 20),
                        ('2024-01-02', 'A', 30),
                        ('2024-01-02', 'B', 40);
                    """);

            assertQuery("""
                    SELECT * FROM events
                    PIVOT (
                        SUM(value)
                        FOR category IN ('A', 'B')
                        GROUP BY ts
                    ) ORDER BY ts
                    """)
                    .noRandomAccess()
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tA\tB
                            2024-01-01T00:00:00.000000Z\t10\t20
                            2024-01-02T00:00:00.000000Z\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotWithTimestampGrouping() throws Exception {
        assertQuery("""
                cities
                PIVOT (
                    SUM(population)
                    FOR
                        year IN (2000, 2010, 2020)
                );
                """)
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .noRandomAccess()
                .expectSize()
                .withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation      | Table  | Workers |
                        ------------------------------------------
                        |  0 | Group By       |        |       1 |
                        |  1 | └─Group By     |        |       1 |
                        |* 2 |   └─Table Scan | cities |       1 |
                        ------------------------------------------
                        
                          0 - values: [first_not_null(switch(year, 2000, SUM(population), null)) AS 2000, first_not_null(switch(year, 2010, SUM(population), null)) AS 2010, first_not_null(switch(year, 2020, SUM(population), null)) AS 2020]
                          1 - keys: [year]
                              values: [sum(population) AS SUM(population)]
                          2 - filter: year IN (2000, 2010, 2020)
                        """)
                .withPlan("""
                        GroupBy vectorized: false
                          values: [first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year])),first_not_null(case([SUM(population),nullL,year]))]
                            Async JIT Group By workers: 1
                              keys: [year]
                              values: [sum(population)]
                              filter: year in [2000,2010,2020]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cities
                        """)
                .returns("""
                        2000\t2010\t2020
                        null\tnull\tnull
                        """, """
                        2000\t2010\t2020
                        9584\t9848\t10668
                        """);
    }

    @Test
    public void testPivotWithTradesData() throws Exception {
        assertQuery("""
                (select * from trades where symbol in 'ETH-USDT')
                  pivot (
                    sum(price)
                    FOR "symbol" IN ('ETH-USDT')
                        side in ('buy', 'sell')
                    GROUP BY timestamp
                  ) order by timestamp;""")
                .noRandomAccess()
                .ddl(ddlTrades)
                .timestamp("timestamp")
                .mutateWith(dmlTrades)
                .withBatchPlan("""
                        ---------------------------------------------
                        | Id | Operation         | Table  | Workers |
                        ---------------------------------------------
                        |  0 | Stream Group By   |        |       1 |
                        |  1 | └─Stream Group By |        |       1 |
                        |* 2 |   └─Table Scan    | trades |       1 |
                        ---------------------------------------------
                        
                          0 - keys: [timestamp]
                              values: [first_not_null(case(symbol = 'ETH-USDT' AND side = 'buy', sum(price), NaN)) AS ETH-USDT_buy, first_not_null(case(symbol = 'ETH-USDT' AND side = 'sell', sum(price), NaN)) AS ETH-USDT_sell]
                          1 - keys: [timestamp, symbol, side]
                              values: [sum(price) AS sum(price)]
                          2 - filter: symbol IN ('ETH-USDT') AND symbol IN ('ETH-USDT') AND side IN ('buy', 'sell')
                        
                        Note
                          - output ordered by timestamp
                        """)
                .withPlan("""
                        Stream Group By
                          keys: [timestamp]
                          values: [first_not_null(case([(symbol='ETH-USDT' and side='buy'),sum(price),NaN])),first_not_null(case([(symbol='ETH-USDT' and side='sell'),sum(price),NaN]))]
                            Async JIT Stream Group By workers: 1
                              segmentKey: timestamp
                              keys: [timestamp,symbol,side]
                              values: [sum(price)]
                              filter: (symbol in [ETH-USDT] and symbol in [ETH-USDT] and side in [buy,sell])
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: trades
                        """)
                .returns("timestamp\tETH-USDT_buy\tETH-USDT_sell\n", """
                        timestamp\tETH-USDT_buy\tETH-USDT_sell
                        2024-12-19T08:10:00.700999Z\tnull\t3678.25
                        2024-12-19T08:10:00.736000Z\tnull\t3678.25
                        2024-12-19T08:10:00.759000Z\tnull\t3678.0
                        2024-12-19T08:10:00.772999Z\tnull\t3678.0
                        2024-12-19T08:10:00.887000Z\t3678.01\tnull
                        2024-12-19T08:10:00.950000Z\tnull\t3678.0
                        """);
    }

    @Test
    public void testPivotWithTradesDataAndLimit() throws Exception {
        assertQuery("""
                trades
                  PIVOT (
                    sum(price)
                    FOR "symbol" IN ('ETH-USDT')
                        side in ('buy', 'sell')
                    GROUP BY timestamp
                  ) order by timestamp LIMIT 3;""")
                .noRandomAccess()
                .ddl(ddlTrades)
                .timestamp("timestamp")
                .mutateWith(dmlTrades)
                .withBatchPlan("""
                        -----------------------------------------------
                        | Id | Operation           | Table  | Workers |
                        -----------------------------------------------
                        |  0 | Limit               |        |       1 |
                        |  1 | └─Stream Group By   |        |       1 |
                        |  2 |   └─Stream Group By |        |       1 |
                        |* 3 |     └─Table Scan    | trades |       1 |
                        -----------------------------------------------
                        
                          0 - limit: 3
                          1 - keys: [timestamp]
                              values: [first_not_null(case(symbol = 'ETH-USDT' AND side = 'buy', sum(price), NaN)) AS ETH-USDT_buy, first_not_null(case(symbol = 'ETH-USDT' AND side = 'sell', sum(price), NaN)) AS ETH-USDT_sell]
                          2 - keys: [timestamp, symbol, side]
                              values: [sum(price) AS sum(price)]
                          3 - filter: symbol IN ('ETH-USDT') AND side IN ('buy', 'sell')
                        
                        Note
                          - output ordered by timestamp
                        """)
                .withPlan("""
                        Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                            Stream Group By
                              keys: [timestamp]
                              values: [first_not_null(case([(symbol='ETH-USDT' and side='buy'),sum(price),NaN])),first_not_null(case([(symbol='ETH-USDT' and side='sell'),sum(price),NaN]))]
                                Async JIT Stream Group By workers: 1
                                  segmentKey: timestamp
                                  keys: [timestamp,symbol,side]
                                  values: [sum(price)]
                                  filter: (symbol in [ETH-USDT] and side in [buy,sell])
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                        """)
                .returns("timestamp\tETH-USDT_buy\tETH-USDT_sell\n", """
                        timestamp\tETH-USDT_buy\tETH-USDT_sell
                        2024-12-19T08:10:00.700999Z\tnull\t3678.25
                        2024-12-19T08:10:00.736000Z\tnull\t3678.25
                        2024-12-19T08:10:00.759000Z\tnull\t3678.0
                        """);
    }

    @Test
    public void testPivotWithTradesDataAndOrderByAsc() throws Exception {
        assertQuery("""
                trades
                  PIVOT (
                    sum(price)
                    FOR "symbol" IN ('ETH-USDT')
                        side in ('buy', 'sell')
                    GROUP BY timestamp
                  ) ORDER BY timestamp ASC;""")
                .noRandomAccess()
                .ddl(ddlTrades)
                .timestampAsc("timestamp")
                .mutateWith(dmlTrades)
                .withBatchPlan("""
                        ---------------------------------------------
                        | Id | Operation         | Table  | Workers |
                        ---------------------------------------------
                        |  0 | Stream Group By   |        |       1 |
                        |  1 | └─Stream Group By |        |       1 |
                        |* 2 |   └─Table Scan    | trades |       1 |
                        ---------------------------------------------
                        
                          0 - keys: [timestamp]
                              values: [first_not_null(case(symbol = 'ETH-USDT' AND side = 'buy', sum(price), NaN)) AS ETH-USDT_buy, first_not_null(case(symbol = 'ETH-USDT' AND side = 'sell', sum(price), NaN)) AS ETH-USDT_sell]
                          1 - keys: [timestamp, symbol, side]
                              values: [sum(price) AS sum(price)]
                          2 - filter: symbol IN ('ETH-USDT') AND side IN ('buy', 'sell')
                        
                        Note
                          - output ordered by timestamp
                        """)
                .withPlan("""
                        Stream Group By
                          keys: [timestamp]
                          values: [first_not_null(case([(symbol='ETH-USDT' and side='buy'),sum(price),NaN])),first_not_null(case([(symbol='ETH-USDT' and side='sell'),sum(price),NaN]))]
                            Async JIT Stream Group By workers: 1
                              segmentKey: timestamp
                              keys: [timestamp,symbol,side]
                              values: [sum(price)]
                              filter: (symbol in [ETH-USDT] and side in [buy,sell])
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: trades
                        """)
                .returns("timestamp\tETH-USDT_buy\tETH-USDT_sell\n", """
                        timestamp\tETH-USDT_buy\tETH-USDT_sell
                        2024-12-19T08:10:00.700999Z\tnull\t3678.25
                        2024-12-19T08:10:00.736000Z\tnull\t3678.25
                        2024-12-19T08:10:00.759000Z\tnull\t3678.0
                        2024-12-19T08:10:00.772999Z\tnull\t3678.0
                        2024-12-19T08:10:00.887000Z\t3678.01\tnull
                        2024-12-19T08:10:00.950000Z\tnull\t3678.0
                        """);
    }

    @Test
    public void testPivotWithTradesDataAndOrderByDesc() throws Exception {
        assertQuery("""
                trades
                  PIVOT (
                    sum(price)
                    FOR "symbol" IN ('ETH-USDT')
                        side in ('buy', 'sell')
                    GROUP BY timestamp
                  ) ORDER BY timestamp DESC;""")
                .ddl(ddlTrades)
                .timestampDesc("timestamp")
                .mutateWith(dmlTrades)
                .withBatchPlan("""
                        -----------------------------------------------
                        | Id | Operation           | Table  | Workers |
                        -----------------------------------------------
                        |  0 | Sort                |        |       1 |
                        |  1 | └─Stream Group By   |        |       1 |
                        |  2 |   └─Stream Group By |        |       1 |
                        |* 3 |     └─Table Scan    | trades |       1 |
                        -----------------------------------------------
                        
                          0 - keys: [timestamp desc]
                          1 - keys: [timestamp]
                              values: [first_not_null(case(symbol = 'ETH-USDT' AND side = 'buy', sum(price), NaN)) AS ETH-USDT_buy, first_not_null(case(symbol = 'ETH-USDT' AND side = 'sell', sum(price), NaN)) AS ETH-USDT_sell]
                          2 - keys: [timestamp, symbol, side]
                              values: [sum(price) AS sum(price)]
                          3 - filter: symbol IN ('ETH-USDT') AND side IN ('buy', 'sell')
                        
                        Note
                          - output ordered by timestamp desc
                        """)
                .withPlan("""
                        Encode sort
                          keys: [timestamp desc]
                            Stream Group By
                              keys: [timestamp]
                              values: [first_not_null(case([(symbol='ETH-USDT' and side='buy'),sum(price),NaN])),first_not_null(case([(symbol='ETH-USDT' and side='sell'),sum(price),NaN]))]
                                Async JIT Stream Group By workers: 1
                                  segmentKey: timestamp
                                  keys: [timestamp,symbol,side]
                                  values: [sum(price)]
                                  filter: (symbol in [ETH-USDT] and side in [buy,sell])
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                        """)
                .returns("timestamp\tETH-USDT_buy\tETH-USDT_sell\n", """
                        timestamp\tETH-USDT_buy\tETH-USDT_sell
                        2024-12-19T08:10:00.950000Z\tnull\t3678.0
                        2024-12-19T08:10:00.887000Z\t3678.01\tnull
                        2024-12-19T08:10:00.772999Z\tnull\t3678.0
                        2024-12-19T08:10:00.759000Z\tnull\t3678.0
                        2024-12-19T08:10:00.736000Z\tnull\t3678.25
                        2024-12-19T08:10:00.700999Z\tnull\t3678.25
                        """);
    }

    @Test
    public void
    testPivotWithTradesDataAndOrderByPositional() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlTrades);
            execute(dmlTrades);
            drainWalQueue();

            String pivotQuery =
                    """
                              trades PIVOT (
                                sum(price)
                                FOR "symbol" IN ('ETH-USDT')
                                    side in ('buy', 'sell')
                                GROUP BY timestamp
                              )ORDER BY timestamp ASC;
                            """;

            assertQuery(pivotQuery)
                    .noRandomAccess()
                    .timestampAsc("timestamp")
                    .returns("""
                            timestamp\tETH-USDT_buy\tETH-USDT_sell
                            2024-12-19T08:10:00.700999Z\tnull\t3678.25
                            2024-12-19T08:10:00.736000Z\tnull\t3678.25
                            2024-12-19T08:10:00.759000Z\tnull\t3678.0
                            2024-12-19T08:10:00.772999Z\tnull\t3678.0
                            2024-12-19T08:10:00.887000Z\t3678.01\tnull
                            2024-12-19T08:10:00.950000Z\tnull\t3678.0
                            """);

            assertQuery(pivotQuery.replace("GROUP BY timestamp", "GROUP BY 1"))
                    .fails(110, "cannot use positional group by inside `PIVOT`");
        });
    }

    @Test
    public void testPivotWithTradesDataAndSubquery() throws Exception {
        assertQuery("""
                SELECT * FROM (
                SELECT * FROM (
                     SELECT timestamp, symbol,  side, AVG(price) price, AVG(amount) amount FROM trades WHERE symbol IN 'BTC-USD'
                )
                PIVOT (
                    sum(price)
                    FOR symbol IN ('BTC-USD')
                        side IN ('buy', 'sell')
                    GROUP BY timestamp
                )
                );""")
                .ddl(ddlTrades)
                .mutateWith(dmlTrades)
                .noRandomAccess()
                .withBatchPlan("""
                        -----------------------------------------------
                        | Id | Operation           | Table  | Workers |
                        -----------------------------------------------
                        |  0 | Stream Group By     |        |       1 |
                        |  1 | └─Stream Group By   |        |       1 |
                        |  2 |   └─Stream Group By |        |       1 |
                        |* 3 |     └─Table Scan    | trades |       1 |
                        -----------------------------------------------
                        
                          0 - keys: [timestamp]
                              values: [first_not_null(case(symbol = 'BTC-USD' AND side = 'buy', sum(price), NaN)) AS BTC-USD_buy, first_not_null(case(symbol = 'BTC-USD' AND side = 'sell', sum(price), NaN)) AS BTC-USD_sell]
                          1 - keys: [timestamp, symbol, side]
                              values: [sum(price) AS sum(price)]
                          2 - keys: [timestamp, symbol, side]
                              values: [avg(price) AS price]
                          3 - filter: symbol IN ('BTC-USD') AND symbol IN ('BTC-USD') AND side IN ('buy', 'sell')
                        """)
                .withPlan("""
                        Stream Group By
                          keys: [timestamp]
                          values: [first_not_null(case([(symbol='BTC-USD' and side='buy'),sum(price),NaN])),first_not_null(case([(symbol='BTC-USD' and side='sell'),sum(price),NaN]))]
                            Stream Group By
                              segmentKey: timestamp
                              keys: [timestamp,symbol,side]
                              values: [sum(price)]
                                Async JIT Stream Group By workers: 1
                                  segmentKey: timestamp
                                  keys: [timestamp,symbol,side]
                                  values: [avg(price)]
                                  filter: (symbol in [BTC-USD] and symbol in [BTC-USD] and side in [buy,sell])
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                        """)
                .returns("timestamp\tBTC-USD_buy\tBTC-USD_sell\n", """
                        timestamp\tBTC-USD_buy\tBTC-USD_sell
                        2024-12-19T08:10:00.136000Z\t101502.2\tnull
                        2024-12-19T08:10:00.138000Z\tnull\t101502.1
                        2024-12-19T08:10:00.244000Z\t101502.2\tnull
                        2024-12-19T08:10:00.424000Z\t101502.2\tnull
                        2024-12-19T08:10:00.600000Z\t101502.2\tnull
                        2024-12-19T08:10:00.665999Z\t101502.2\tnull
                        2024-12-19T08:10:00.693000Z\t101502.2\tnull
                        2024-12-19T08:10:00.716999Z\t101502.2\tnull
                        2024-12-19T08:10:00.724000Z\t101502.2\tnull
                        2024-12-19T08:10:00.732999Z\tnull\t101501.06
                        2024-12-19T08:10:00.733999Z\tnull\t101500.0
                        2024-12-19T08:10:00.734999Z\tnull\t101499.95
                        2024-12-19T08:10:00.744000Z\t101497.6\tnull
                        2024-12-19T08:10:00.926000Z\t101497.6\tnull
                        2024-12-19T08:10:00.932000Z\tnull\t101497.25
                        """);
    }

    @Test
    public void testPivotWithTradesDataAndWithClause() throws Exception {
        assertQuery("""
                WITH p AS\s
                (WITH t AS
                (
                
                    SELECT timestamp, symbol,  side, AVG(price) price, AVG(amount) amount FROM trades WHERE symbol IN 'BTC-USD'
                    SAMPLE BY 1m
                )
                SELECT * FROM t
                PIVOT (
                    sum(price)
                    FOR symbol IN ('BTC-USD')   \s
                    side IN ('buy', 'sell')  \s
                    GROUP BY timestamp
                ) ) SELECT * from p where `BTC-USD_buy` > 25780 or `BTC-USD_sell` > 25780;""")
                .ddl(ddlTrades)
                .mutateWith(dmlTrades)
                .noRandomAccess()
                .withBatchPlan("""
                        -------------------------------------------------
                        | Id | Operation             | Table  | Workers |
                        -------------------------------------------------
                        |* 0 | Filter                |        |       1 |
                        |  1 | └─Stream Group By     |        |       1 |
                        |  2 |   └─Stream Group By   |        |       1 |
                        |  3 |     └─Stream Group By |        |       1 |
                        |* 4 |       └─Table Scan    | trades |       1 |
                        -------------------------------------------------
                        
                          0 - filter: BTC-USD_buy > 25780 OR BTC-USD_sell > 25780
                          1 - keys: [timestamp]
                              values: [first_not_null(case(symbol = 'BTC-USD' AND side = 'buy', sum(price), NaN)) AS BTC-USD_buy, first_not_null(case(symbol = 'BTC-USD' AND side = 'sell', sum(price), NaN)) AS BTC-USD_sell]
                          2 - keys: [timestamp, symbol, side]
                              values: [sum(price) AS sum(price)]
                          3 - keys: [timestamp_floor_utc('1m', timestamp, null, '00:00', null) AS timestamp, symbol, side]
                              values: [avg(price) AS price]
                          4 - filter: symbol IN ('BTC-USD') AND symbol IN ('BTC-USD') AND side IN ('buy', 'sell')
                        """)
                .withPlan("""
                        Filter filter: (25780<BTC-USD_buy or 25780<BTC-USD_sell)
                            Stream Group By
                              keys: [timestamp]
                              values: [first_not_null(case([(symbol='BTC-USD' and side='buy'),sum(price),NaN])),first_not_null(case([(symbol='BTC-USD' and side='sell'),sum(price),NaN]))]
                                Stream Group By
                                  segmentKey: timestamp
                                  keys: [timestamp,symbol,side]
                                  values: [sum(price)]
                                    Async JIT Stream Group By workers: 1
                                      segmentKey: timestamp_floor_utc('1m',timestamp)
                                      keys: [timestamp,symbol,side]
                                      keyFunctions: [timestamp_floor_utc('1m',timestamp)]
                                      values: [avg(price)]
                                      filter: (symbol in [BTC-USD] and symbol in [BTC-USD] and side in [buy,sell])
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                        """)
                .returns("timestamp\tBTC-USD_buy\tBTC-USD_sell\n", """
                        timestamp\tBTC-USD_buy\tBTC-USD_sell
                        2024-12-19T08:10:00.000000Z\t101501.27999999998\t101500.15000000002
                        """);
    }

    @Test
    public void testPivotWithTradesDataAndWithClause2() throws Exception {
        assertQuery("""
                WITH t AS
                        (
                
                                SELECT timestamp, symbol,  side, AVG(price) price, AVG(amount) amount\s
                FROM trades WHERE symbol IN 'BTC-USD'
                SAMPLE BY 1m
                ), P AS (
                        SELECT * FROM t
                        PIVOT (
                        sum(price)
                FOR symbol IN ('BTC-USD')
                side IN ('buy', 'sell')
                GROUP BY timestamp
                ) )
                SELECT * FROM P;""")
                .ddl(ddlTrades)
                .mutateWith(dmlTrades)
                .noRandomAccess()
                .withBatchPlan("""
                        -----------------------------------------------
                        | Id | Operation           | Table  | Workers |
                        -----------------------------------------------
                        |  0 | Stream Group By     |        |       1 |
                        |  1 | └─Stream Group By   |        |       1 |
                        |  2 |   └─Stream Group By |        |       1 |
                        |* 3 |     └─Table Scan    | trades |       1 |
                        -----------------------------------------------
                        
                          0 - keys: [timestamp]
                              values: [first_not_null(case(symbol = 'BTC-USD' AND side = 'buy', sum(price), NaN)) AS BTC-USD_buy, first_not_null(case(symbol = 'BTC-USD' AND side = 'sell', sum(price), NaN)) AS BTC-USD_sell]
                          1 - keys: [timestamp, symbol, side]
                              values: [sum(price) AS sum(price)]
                          2 - keys: [timestamp_floor_utc('1m', timestamp, null, '00:00', null) AS timestamp, symbol, side]
                              values: [avg(price) AS price]
                          3 - filter: symbol IN ('BTC-USD') AND symbol IN ('BTC-USD') AND side IN ('buy', 'sell')
                        """)
                .withPlan("""
                        Stream Group By
                          keys: [timestamp]
                          values: [first_not_null(case([(symbol='BTC-USD' and side='buy'),sum(price),NaN])),first_not_null(case([(symbol='BTC-USD' and side='sell'),sum(price),NaN]))]
                            Stream Group By
                              segmentKey: timestamp
                              keys: [timestamp,symbol,side]
                              values: [sum(price)]
                                Async JIT Stream Group By workers: 1
                                  segmentKey: timestamp_floor_utc('1m',timestamp)
                                  keys: [timestamp,symbol,side]
                                  keyFunctions: [timestamp_floor_utc('1m',timestamp)]
                                  values: [avg(price)]
                                  filter: (symbol in [BTC-USD] and symbol in [BTC-USD] and side in [buy,sell])
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                        """)
                .returns("timestamp\tBTC-USD_buy\tBTC-USD_sell\n", """
                        timestamp\tBTC-USD_buy\tBTC-USD_sell
                        2024-12-19T08:10:00.000000Z\t101501.27999999998\t101500.15000000002
                        """);
    }

    @Test
    public void testPivotWithTradesOHLC() throws Exception {
        assertQuery("""
                trades PIVOT (
                first_not_null(price) as open,
                max(price) as high,
                min(price) as low,
                last_not_null(price) as close
                FOR symbol IN ('ETH-USD', 'BTC-USD')
                GROUP BY side
                );""")
                .ddl(ddlTrades)
                .mutateWith(dmlTrades)
                .expectSize()
                .withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation      | Table  | Workers |
                        ------------------------------------------
                        |  0 | Group By       |        |       1 |
                        |  1 | └─Group By     |        |       1 |
                        |* 2 |   └─Table Scan | trades |       1 |
                        ------------------------------------------
                        
                          0 - keys: [side]
                              values: [first_not_null(switch(symbol, 'ETH-USD', open, NaN)) AS ETH-USD_open, first_not_null(switch(symbol, 'ETH-USD', high, NaN)) AS ETH-USD_high, first_not_null(switch(symbol, 'ETH-USD', low, NaN)) AS ETH-USD_low, first_not_null(switch(symbol, 'ETH-USD', close, NaN)) AS ETH-USD_close, first_not_null(switch(symbol, 'BTC-USD', open, NaN)) AS BTC-USD_open, first_not_null(switch(symbol, 'BTC-USD', high, NaN)) AS BTC-USD_high, first_not_null(switch(symbol, 'BTC-USD', low, NaN)) AS BTC-USD_low, first_not_null(switch(symbol, 'BTC-USD', close, NaN)) AS BTC-USD_close]
                          1 - keys: [side, symbol]
                              values: [first_not_null(price) AS open, max(price) AS high, min(price) AS low, last_not_null(price) AS close]
                          2 - filter: symbol IN ('ETH-USD', 'BTC-USD')
                        """)
                .withPlan("""
                        GroupBy vectorized: false
                          keys: [side]
                          values: [first_not_null(case([open,NaN,symbol,switch(symbol,'ETH-USD',open,NaN)])),first_not_null(case([high,NaN,symbol,switch(symbol,'ETH-USD',high,NaN)])),first_not_null(case([low,NaN,symbol,switch(symbol,'ETH-USD',low,NaN)])),first_not_null(case([close,NaN,symbol,switch(symbol,'ETH-USD',close,NaN)])),first_not_null(case([open,NaN,symbol,switch(symbol,'BTC-USD',open,NaN)])),first_not_null(case([high,NaN,symbol,switch(symbol,'BTC-USD',high,NaN)])),first_not_null(case([low,NaN,symbol,switch(symbol,'BTC-USD',low,NaN)])),first_not_null(case([close,NaN,symbol,switch(symbol,'BTC-USD',close,NaN)]))]
                            Async JIT Group By workers: 1
                              keys: [side,symbol]
                              values: [first_not_null(price),max(price),min(price),last_not_null(price)]
                              filter: symbol in [ETH-USD,BTC-USD]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: trades
                        """)
                .returns("side\tETH-USD_open\tETH-USD_high\tETH-USD_low\tETH-USD_close\tBTC-USD_open\tBTC-USD_high\tBTC-USD_low\tBTC-USD_close\n", """
                        side\tETH-USD_open\tETH-USD_high\tETH-USD_low\tETH-USD_close\tBTC-USD_open\tBTC-USD_high\tBTC-USD_low\tBTC-USD_close
                        buy\t3678.01\t3678.01\t3678.01\t3678.01\t101502.2\t101502.2\t101497.6\t101497.6
                        sell\t3678.25\t3678.25\t3678.0\t3678.0\t101502.1\t101502.1\t101497.0\t101497.0
                        """);
    }

    @Test
    public void testPivotWithUnion() throws Exception {
        assertMemoryLeak(() -> {
            execute(ddlSensors);
            execute(dmlSensors);

            String query = """
                    (
                        sensors
                        PIVOT (
                            avg(int_value)
                            FOR sensor_name IN (select distinct sensor_name FROM sensors where sensor_name like 'i%' ORDER BY sensor_name LIMIT 1)
                            GROUP BY timestamp, vehicle_id
                        )
                        ORDER BY timestamp, vehicle_id
                        LIMIT 10
                    )
                    UNION
                    (
                        sensors
                        PIVOT (
                            avg(int_value)
                            FOR sensor_name IN (select distinct sensor_name FROM sensors where sensor_name like 'i%' ORDER BY sensor_name LIMIT 1)
                            GROUP BY timestamp, vehicle_id
                        )
                        ORDER BY timestamp, vehicle_id
                        LIMIT -10
                    );""";

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------------------
                            |  Id | Operation                   | Table   | Workers |
                            ---------------------------------------------------------
                            |   0 | Group By                    |         |       1 |
                            |   1 | └─Union All                 |         |       1 |
                            |   2 |   ├─Projection              |         |       1 |
                            |   3 |   │ └─Top K                 |         |       1 |
                            |   4 |   │   └─Shared Result #1    |         |       1 |
                            |   5 |   │     └─Stream Group By   |         |       1 |
                            |   6 |   │       └─Stream Group By |         |       1 |
                            |*  7 |   │         └─Table Scan    | sensors |       1 |
                            |   8 |   └─Projection              |         |       1 |
                            |   9 |     └─Top K                 |         |       1 |
                            |  10 |       └─Shared Read #1      |         |       1 |
                            ---------------------------------------------------------
                            
                               0 - keys: [timestamp, vehicle_id, i000]
                                   values: []
                               2 - columns: [timestamp, vehicle_id::SYMBOL, i000]
                               3 - keys: [timestamp, vehicle_id]
                                   limit: 10
                               4 - rows: stored for 2 readers
                               5 - keys: [timestamp, vehicle_id]
                                   values: [first_not_null(switch(sensor_name, 'i000', avg(int_value), NaN)) AS i000]
                               6 - keys: [timestamp, vehicle_id, sensor_name]
                                   values: [avg(int_value) AS avg(int_value)]
                               7 - filter: sensor_name IN ('i000')
                               8 - columns: [timestamp, vehicle_id::SYMBOL, i000]
                               9 - keys: [timestamp, vehicle_id]
                                   limit: -10
                            """)
                    .withPlan("""
                            UnionSymbolCast
                              functions: [timestamp,vehicle_id::symbol,i000]
                                Union
                                    Encode sort lo: 10 partiallySorted: true
                                      keys: [timestamp, vehicle_id]
                                        Stream Group By
                                          segmentKey: timestamp
                                          keys: [timestamp,vehicle_id]
                                          values: [first_not_null(case([avg(int_value),NaN,sensor_name,switch(sensor_name,'i000',avg(int_value),NaN)]))]
                                            Async JIT Stream Group By workers: 1
                                              segmentKey: timestamp
                                              keys: [timestamp,vehicle_id,sensor_name]
                                              values: [avg(int_value)]
                                              filter: sensor_name in [i000]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: sensors
                                    Encode sort lo: -10
                                      keys: [timestamp, vehicle_id]
                                        Stream Group By
                                          segmentKey: timestamp
                                          keys: [timestamp,vehicle_id]
                                          values: [first_not_null(case([avg(int_value),NaN,sensor_name,switch(sensor_name,'i000',avg(int_value),NaN)]))]
                                            Async JIT Stream Group By workers: 1
                                              segmentKey: timestamp
                                              keys: [timestamp,vehicle_id,sensor_name]
                                              values: [avg(int_value)]
                                              filter: sensor_name in [i000]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: sensors
                            """)
                    .returns("""
                            timestamp	vehicle_id	i000
                            2025-01-01T00:00:00.000000Z	AAA001	698.0
                            2025-01-01T00:00:00.000000Z	AAA002	388.0
                            2025-01-01T00:00:00.000000Z	AAA003	64.0
                            2025-01-01T00:00:00.000000Z	AAA004	3.0
                            2025-01-01T00:00:00.000000Z	AAA005	-909.0
                            2025-01-01T00:00:00.000000Z	AAA006	598.0
                            2025-01-01T00:00:00.000000Z	AAA007	191.0
                            2025-01-01T00:00:00.000000Z	AAA008	-693.0
                            2025-01-01T00:00:00.000000Z	AAA009	910.0
                            2025-01-01T00:00:00.000000Z	AAA010	-270.0
                            2025-01-01T00:00:00.009000Z	AAA091	675.0
                            2025-01-01T00:00:00.009000Z	AAA092	-742.0
                            2025-01-01T00:00:00.009000Z	AAA093	-473.0
                            2025-01-01T00:00:00.009000Z	AAA094	625.0
                            2025-01-01T00:00:00.009000Z	AAA095	-949.0
                            2025-01-01T00:00:00.009000Z	AAA096	733.0
                            2025-01-01T00:00:00.009000Z	AAA097	662.0
                            2025-01-01T00:00:00.009000Z	AAA098	-240.0
                            2025-01-01T00:00:00.009000Z	AAA099	160.0
                            2025-01-01T00:00:00.010000Z	AAA000	-636.0
                            """);
        });
    }

    @Test
    public void testPivotWithUuidType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (grp SYMBOL, u UUID, val INT);");
            execute("""
                    INSERT INTO data VALUES
                        ('A', '11111111-1111-1111-1111-111111111111', 10),
                        ('A', '22222222-2222-2222-2222-222222222222', 20),
                        ('A', '33333333-3333-3333-3333-333333333333', 25),
                        ('B', '11111111-1111-1111-1111-111111111111', 30),
                        ('B', NULL, 35),
                        ('B', '22222222-2222-2222-2222-222222222222', 40);
                    """);

            assertQuery("""
                    SELECT * FROM data
                    PIVOT (
                        SUM(val)
                        FOR u IN ('11111111-1111-1111-1111-111111111111' AS one, '22222222-2222-2222-2222-222222222222' AS two)
                        GROUP BY grp
                    ) ORDER BY grp
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            grp\tone\ttwo
                            A\t10\t20
                            B\t30\t40
                            """);
        });
    }

    @Test
    public void testPivotWithWhere() throws Exception {
        assertQuery("""
                cities
                WHERE (population % 2) = 0
                PIVOT (
                    SUM(population) as sum
                    FOR
                        year IN (2000, 2010, 2020)
                    GROUP BY country, name
                ) order by country;""")
                .ddl(ddlCities)
                .mutateWith(dmlCities)
                .expectSize()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Sort             |        |       1 |
                        |  1 | └─Group By       |        |       1 |
                        |  2 |   └─Group By     |        |       1 |
                        |* 3 |     └─Table Scan | cities |       1 |
                        --------------------------------------------
                        
                          0 - keys: [country]
                          1 - keys: [country, name]
                              values: [first_not_null(switch(year, 2000, sum, null)) AS 2000_sum, first_not_null(switch(year, 2010, sum, null)) AS 2010_sum, first_not_null(switch(year, 2020, sum, null)) AS 2020_sum]
                          2 - keys: [country, name, year]
                              values: [sum(population)]
                          3 - filter: year IN (2000, 2010, 2020) AND population % 2 = 0
                        """)
                .withPlan("""
                        Encode sort light
                          keys: [country]
                            GroupBy vectorized: false
                              keys: [country,name]
                              values: [first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year])),first_not_null(case([sum,nullL,year]))]
                                Async JIT Group By workers: 1
                                  keys: [country,name,year]
                                  values: [sum(population)]
                                  filter: (year in [2000,2010,2020] and population%2=0)
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cities
                        """)
                .returns("country\tname\t2000_sum\t2010_sum\t2020_sum\n", """
                        country\tname\t2000_sum\t2010_sum\t2020_sum
                        NL\tAmsterdam\tnull\tnull\t1158
                        US\tSeattle\t564\t608\t738
                        US\tNew York City\tnull\tnull\t8772
                        """);
    }

    @Test
    public void testPivotWithWrappedAggregate() throws Exception {
        // Regression test: hasGroupByFunc() did not traverse rhs
        // and args of non-aggregate FUNCTION nodes. abs(sum(x)) is a valid
        // aggregate expression for PIVOT, but abs has paramCount=1 and its
        // argument is stored in rhs, which the FUNCTION case did not traverse.
        // PIVOT rejected it with "expected aggregate function".
        assertMemoryLeak(() -> {
            execute(ddlCities);
            execute(dmlCities);

            assertQuery("""
                    SELECT * FROM cities
                    PIVOT (
                        abs(SUM(population))
                        FOR year IN (2000, 2010, 2020)
                        GROUP BY country
                    ) ORDER BY country
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            country\t2000\t2010\t2020
                            NL\t1005\t1065\t1158
                            US\t8579\t8783\t9510
                            """);
        });
    }

    @Test
    public void testSampleByOverPivotFailsAtPivot() throws Exception {
        // A pivot publishes no designated timestamp, so the error names the base query the SAMPLE BY reads.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String message = "base query does not provide designated TIMESTAMP column";
            String sql = "SELECT ts, k, sum(a) sa FROM t PIVOT (sum(v) FOR s IN ('a', 'b') GROUP BY k, ts) SAMPLE BY 1d";
            assertQuery(sql).fails(sql.indexOf("PIVOT"), message);
            sql = "SELECT count() c FROM t PIVOT (sum(v) FOR s IN ('a', 'b') GROUP BY ts) SAMPLE BY 1d";
            assertQuery(sql).fails(sql.indexOf("PIVOT"), message);
            sql = "SELECT count() c FROM (SELECT * FROM t WHERE v > 0) PIVOT (sum(v) FOR s IN ('a', 'b') GROUP BY ts) SAMPLE BY 1d FILL(0)";
            assertQuery(sql).fails(sql.indexOf("PIVOT"), message);
        });
    }

    // the compiles closed every factory they created from the given index on once, whether a plan took it over or not
    private static void assertClosedOnce(ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories, int from) {
        Assert.assertTrue(factories.size() > from);
        for (int i = from, n = factories.size(); i < n; i++) {
            Assert.assertEquals(1, factories.getQuick(i).getCloseCount());
        }
    }

    private static void assertNothingBusy() {
        Assert.assertEquals(0, engine.getSqlCompilerPool().getBusyCount());
        Assert.assertEquals(0, engine.getBusyReaderCount());
        Assert.assertEquals(0, engine.getBusyWriterCount());
    }

    // the PIVOT reads its input as the SELECT of the same source does: the SELECT's plan is a subtree of the PIVOT's
    private static void assertPivotInputAsSelect(String select, String pivot, String reference) throws Exception {
        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
            // BATCH formats EXPLAIN plans as a numbered ASCII table whose node IDs shift inside PIVOT; compare the normalized operator and scan/filter detail sequence.
            final String selectOps = normalizeBatchPlanOps(explainPlanText(select));
            final String pivotOps = normalizeBatchPlanOps(explainPlanText(pivot));
            Assert.assertFalse("expected non-empty BATCH plan ops for: " + select, selectOps.isEmpty());
            TestUtils.assertContains(pivotOps, selectOps);
            assertSqlCursors(reference, pivot);
            return;
        }
        final String[] selectLines = selectPlanText(select).split("\n");
        final String[] pivotLines = selectPlanText(pivot).split("\n");
        int start = 0;
        while (start < pivotLines.length && !pivotLines[start].trim().equals(selectLines[0].trim())) {
            start++;
        }
        final StringBuilder expected = new StringBuilder();
        final StringBuilder actual = new StringBuilder();
        for (int i = 0; i < selectLines.length; i++) {
            expected.append(selectLines[i].substring(selectLines[0].indexOf(selectLines[0].trim()))).append('\n');
            if (start + i < pivotLines.length) {
                final String line = pivotLines[start + i];
                final int indent = pivotLines[start].indexOf(pivotLines[start].trim());
                actual.append(line.length() > indent ? line.substring(indent) : line).append('\n');
            }
        }
        Assert.assertEquals(pivot, expected.toString(), actual.toString());
        assertSqlCursors(reference, pivot);
    }

    private static String normalizeBatchPlanOps(String plan) {
        final String[] lines = plan.split("\n");
        final ObjList<String> ops = new ObjList<>();
        final ObjList<StringBuilder> details = new ObjList<>();
        int currentId = -1;
        for (String line : lines) {
            if (line.startsWith("|") && !line.contains("| Id |")) {
                final String[] cols = line.split("\\|");
                if (cols.length >= 4) {
                    final String op = cols[2].replaceAll("^[\\s│├└─]+", "").trim();
                    final String table = cols[3].trim();
                    ops.add(op + "|" + table);
                    details.add(new StringBuilder());
                }
            } else if (line.startsWith("  ") && line.contains(" - ")) {
                final int dash = line.indexOf(" - ");
                final String idText = line.substring(0, dash).trim();
                try {
                    currentId = Integer.parseInt(idText);
                } catch (NumberFormatException ignored) {
                    currentId = -1;
                    continue;
                }
                if (currentId >= 0 && currentId < details.size()) {
                    appendNormalizedBatchDetail(details.getQuick(currentId), line.substring(dash + 3).trim());
                }
            } else if (currentId >= 0 && currentId < details.size() && line.startsWith("      ")) {
                appendNormalizedBatchDetail(details.getQuick(currentId), line.trim());
            } else if (line.isEmpty() || line.startsWith("Note")) {
                currentId = -1;
            }
        }
        final StringBuilder out = new StringBuilder();
        for (int i = 0, n = ops.size(); i < n; i++) {
            out.append(ops.getQuick(i)).append(details.getQuick(i)).append('\n');
        }
        return out.toString();
    }

    private static void appendNormalizedBatchDetail(StringBuilder target, String detail) {
        if (detail.startsWith("filter:") || detail.startsWith("intervals:") || detail.startsWith("keys:")
                || detail.startsWith("order:") || detail.startsWith("timestamp:") || detail.startsWith("covering index:")
                || detail.startsWith("dictionary filter:")) {
            // Normalize subquery numbers so shifted subquery IDs inside PIVOT still compare equal.
            target.append('|').append(detail.replaceAll("subquery #\\d+", "subquery #N"));
        }
    }

    /**
     * Runs {@code factory} over the IN values {@code x} and {@code y}, bound to $1 and $2: it fails with {@code error}
     * at {@code position} when one is given, and otherwise returns what {@code reference} returns.
     */
    private static void assertPivotSnap(RecordCursorFactory factory, String reference, double x, double y, @Nullable String error, int position)
            throws SqlException {
        bindVariableService.setDouble(0, x);
        bindVariableService.setDouble(1, y);
        if (error == null) {
            final StringSink expected = new StringSink();
            printSql(reference, expected);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            }
            return;
        }
        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
            Assert.fail("expected: " + error);
        } catch (SqlException e) {
            Assert.assertEquals(position, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), error);
        }
    }

    private static void assertSameOutcome(String pivot, String reference) throws SqlException {
        Assert.assertEquals(pivot, outcome(reference), outcome(pivot));
    }

    private static String inListPivot(String key, int valueCount, boolean isFloating) {
        final StringBuilder sql = new StringBuilder("SELECT * FROM t PIVOT (sum(v) FOR ").append(key).append(" IN (");
        for (int i = 0; i < valueCount; i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append(i).append(isFloating ? ".5" : "").append(" AS c").append(i);
        }
        return sql.append("))").toString();
    }

    /**
     * The rows the query returns, without its header, or its error and the token the error points at.
     */
    private static String outcome(String sql) throws SqlException {
        final StringSink rows = new StringSink();
        try {
            printSql(sql, rows);
            return rows.toString().substring(rows.toString().indexOf('\n') + 1);
        } catch (SqlException | ImplicitCastException | CairoException e) {
            final FlyweightMessageContainer error = (FlyweightMessageContainer) e;
            final int position = error.getPosition();
            int end = position + 1;
            if (sql.charAt(position) == '\'') {
                end = sql.indexOf('\'', end) + 1;
            } else {
                while (end < sql.length() && " ,)".indexOf(sql.charAt(end)) < 0) {
                    end++;
                }
            }
            return "error at " + sql.substring(position, end) + ": " + error.getFlyweightMessage();
        }
    }

    private static int boundFunctionCount(SqlCompilerImpl compiler, String sql) throws SqlException {
        try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            return compiler.getBoundFunctionCount();
        }
    }

    private static void assertViewCompileFlagsClear() {
        Assert.assertFalse(sqlExecutionContext.isViewCompile());
        Assert.assertFalse(sqlExecutionContext.isViewMetadataSubquery());
    }

    private static void assertViewSql(String viewName, String expectedSql) {
        Assert.assertEquals(expectedSql, engine.getViewGraph().getViewDefinition(engine.verifyTableName(viewName)).getViewSql());
    }

    private static void createPivotRaceTables() throws SqlException {
        execute("CREATE TABLE data (grp SYMBOL, cat SYMBOL, val INT)");
        execute("CREATE TABLE cats (c SYMBOL)");
        execute("INSERT INTO cats VALUES ('X'), ('Y')");
        execute("""
                INSERT INTO data VALUES
                    ('A', 'X', 10),
                    ('A', 'Y', 20),
                    ('B', 'X', 30),
                    ('B', 'Y', 40)
                """);
    }

    private static String explainPlanText(String sql) throws SqlException {
        final StringSink planSink = new StringSink();
        printSql("EXPLAIN " + sql, planSink);
        return planSink.toString();
    }

    private static String selectPlanText(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            return planText(factory);
        }
    }

    /**
     * Compiles the statement of {@code query}, which reaches the PIVOT IN sub-query of
     * {@link #PIVOT_RACE_SQL}, while a schema change races that sub-query's plan and every compiler
     * the engine hands out last compiled {@code borrowedCompilerSql}. The sub-query's plan runs
     * while the statement binds, so the compiler must re-parse and bind the same statement again,
     * never the one it compiled last, and return {@code expected} from the changed table.
     */
    private void assertCompileRetriesPivotOutOfDate(
            @Nullable String setupSql,
            String borrowedCompilerSql,
            QueryAssertion query,
            String expected
    ) throws Exception {
        assertMemoryLeak(() -> {
            createPivotRaceTables();
            if (setupSql != null) {
                execute(setupSql);
                drainWalAndViewQueues();
            }
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                raceBorrowedCompilerSql.set(borrowedCompilerSql);
                raceSchemaChangesLeft.set(1);
                query.withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns(expected);
                Assert.assertEquals(0, raceSchemaChangesLeft.get());
                Assert.assertEquals(1, engine.getSqlCompilerPool().getBusyCount());
            }
            assertNothingBusy();
        });
    }

    /**
     * Executes {@code sql}, which defines view {@code pv} as {@link #PIVOT_RACE_SQL}, through
     * {@link CairoEngine#execute(CharSequence, SqlExecutionContext)} while a schema change races
     * the PIVOT IN sub-query's plan and every compiler the engine hands out last compiled a
     * CREATE TABLE. The statement's retry must absorb the race, and {@code pv} must pivot the real
     * data.
     */
    private void assertExecuteRetriesPivotOutOfDate(@Nullable String setupSql, String sql) throws Exception {
        assertMemoryLeak(() -> {
            createPivotRaceTables();
            if (setupSql != null) {
                execute(setupSql);
                drainWalAndViewQueues();
            }
            raceBorrowedCompilerSql.set(SQL_HIJACK_DDL);
            raceSchemaChangesLeft.set(1);
            engine.execute(sql, sqlExecutionContext);
            Assert.assertEquals(0, raceSchemaChangesLeft.get());
            drainWalAndViewQueues();
            assertQuery("SELECT * FROM pv ORDER BY grp")
                    .noLeakCheck()
                    .expectSize()
                    .returns(PIVOT_RACE_RESULT);
            assertNothingBusy();
        });
    }

    private void assertViewPivotAccepts(String inQuery) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('data', 42), ('other', 7)");
            // A table function or SHOW statement that needs no Enterprise security context, such as a catalogue read,
            // runs in a view's PIVOT IN subquery, directly or in a nested sub-query: every view compile accepts it.
            final String query = "SELECT * FROM data PIVOT (SUM(val) FOR cat IN (" + inQuery + "))";
            execute("CREATE VIEW pv AS (" + query + ")");
            execute("ALTER VIEW pv AS (" + query + ")");
            execute("CREATE OR REPLACE VIEW pv AS (" + query + ")");
            execute("COMPILE VIEW pv");
            drainViewQueue();
            try (SqlExecutionContext startupContext = engine.createViewCompilerContext(1)) {
                ViewCompilerJob.compileAllViews(engine, startupContext, new ObjList<>());
            }
            assertViewStatus("valid", "");
            assertQuery("SELECT * FROM pv")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            data
                            42
                            """);
        });
    }

    // CREATE VIEW, ALTER VIEW and CREATE OR REPLACE VIEW reject the administrative function in the query's PIVOT IN
    // subquery before it runs, and restore the view compile flags; the query still runs ad hoc, as its caller. runCount
    // counts the constructions of the function or, for a table function in a sub-query nested in the IN subquery,
    // which binding constructs before the subquery's plan shows whether the sub-query runs, its cursor opens.
    private void assertViewPivotRejects(
            String functionName,
            String query,
            IntSupplier runCount,
            String expectedAdHoc
    ) throws Exception {
        final String message = "administrative function cannot be used in view PIVOT IN subquery: " + functionName;
        final String create = "CREATE VIEW pv AS (" + query + ")";
        assertQuery(create).noLeakCheck().fails(create.indexOf(functionName), message);
        Assert.assertNull(engine.getTableTokenIfExists("pv"));

        execute("CREATE VIEW pv AS (SELECT 1 x FROM long_sequence(1))");
        for (String sql : new String[]{"ALTER VIEW pv AS " + query, "CREATE OR REPLACE VIEW pv AS " + query}) {
            assertQuery(sql).noLeakCheck().fails(sql.indexOf(functionName), message);
        }
        Assert.assertEquals(0, runCount.getAsInt());
        assertViewSql("pv", "SELECT 1 x FROM long_sequence(1)");
        assertViewCompileFlagsClear();
        execute("ALTER VIEW pv AS (SELECT 2 x FROM long_sequence(1))");
        assertViewCompileFlagsClear();

        assertQuery(query)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expectedAdHoc);
        Assert.assertTrue(runCount.getAsInt() > 0);
        assertNothingBusy();
    }

    private void assertViewPivotRejectsAdministrativeScalar(String inQuery) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final AtomicInteger constructionCount = new AtomicInteger();
            registerAdminScalar(new AtomicInteger(SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT), constructionCount);
            try {
                // The view compile flags the IN subquery while binding admits these scalars and code generation constructs
                // them, also in a PIVOT nested in the IN subquery.
                assertViewPivotRejects(
                        "admin_scalar",
                        """
                                SELECT * FROM data
                                PIVOT (SUM(val) FOR cat IN (%s))
                                """.formatted(inQuery),
                        constructionCount::get,
                        """
                                a
                                42
                                """
                );
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_scalar");
            }
        });
    }

    /**
     * Registers the administrative function {@code functionName()}, whose constant value {@code constant} makes, and
     * runs {@link #assertViewPivotRejectsOnlyKeptCall} with the column y, which {@code expression} computes from it
     * and the column x of long_sequence(1) and which is 'a' for that row: in the accepted query the nested sub-query
     * prunes y, in the rejected one the PIVOT IN subquery compares cat with it.
     */
    private void assertViewPivotRejectsOnlyKeptAdministrativeConstant(
            String functionName,
            Supplier<Function> constant,
            String expression
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            registerAdminConstant(functionName, constant);
            try {
                assertViewPivotRejectsOnlyKeptCall(
                        functionName,
                        """
                                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                    SELECT cat FROM data WHERE val > (SELECT max(x) FROM (SELECT x, %s y FROM long_sequence(1)))
                                ))""".formatted(expression),
                        """
                                SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                                    SELECT cat FROM data WHERE cat = (SELECT y FROM (SELECT x, %s y FROM long_sequence(1)))
                                ))""".formatted(expression),
                        functionName,
                        null
                );
            } finally {
                TableFunctionTestUtils.unregister(engine, functionName);
            }
        });
    }

    /**
     * CREATE VIEW rejects the query, whose PIVOT IN subquery keeps the call admin_scalar() in a nested sub-query, at
     * the call, for admin_scalar(), whose constant value binding folds, and for admin_varchar(), a call binding keeps,
     * written where the query writes admin_scalar(); the query runs ad hoc, as its caller, and returns the pivot of data
     * ('a', 42).
     */
    private void assertViewPivotRejectsKeptAdministrativeScalar(String query) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            registerAdminScalar(new AtomicInteger(SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT), new AtomicInteger());
            registerAdminVarchar();
            try {
                for (String function : new String[]{"admin_scalar", "admin_varchar"}) {
                    final String functionQuery = query.replace("admin_scalar", function);
                    final String create = "CREATE VIEW pv AS (" + functionQuery + ")";
                    assertQuery(create)
                            .noLeakCheck()
                            .fails(create.indexOf(function), "administrative function cannot be used in view PIVOT IN subquery: " + function);
                    Assert.assertNull(engine.getTableTokenIfExists("pv"));
                    assertQuery(functionQuery)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    a
                                    42
                                    """);
                }
                assertViewCompileFlagsClear();
                assertNothingBusy();
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_scalar");
                TableFunctionTestUtils.unregister(engine, "admin_varchar");
            }
        });
    }

    /**
     * Runs {@link #assertViewPivotRejectsOnlyKeptCall} for admin_scalar(), whose constant value binding folds, and for
     * admin_varchar(), a call binding keeps, each written where the queries and the definition of the view
     * {@code setupView}, if any, write admin_scalar(). A null positionToken stands for the function's name.
     */
    private void assertViewPivotRejectsOnlyKeptAdministrativeScalar(
            @Nullable String setupView,
            @Nullable String setupViewSql,
            String acceptedQuery,
            String rejectedQuery,
            @Nullable String positionToken
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            registerAdminScalar(new AtomicInteger(SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT), new AtomicInteger());
            registerAdminVarchar();
            try {
                for (String function : new String[]{"admin_scalar", "admin_varchar"}) {
                    if (setupView != null) {
                        execute("CREATE VIEW " + setupView + " AS (" + setupViewSql.replace("admin_scalar", function) + ")");
                    }
                    assertViewPivotRejectsOnlyKeptCall(
                            function,
                            acceptedQuery.replace("admin_scalar", function),
                            rejectedQuery.replace("admin_scalar", function),
                            positionToken != null ? positionToken : function,
                            null
                    );
                    if (setupView != null) {
                        execute("DROP VIEW " + setupView);
                    }
                }
            } finally {
                TableFunctionTestUtils.unregister(engine, "admin_scalar");
                TableFunctionTestUtils.unregister(engine, "admin_varchar");
            }
        });
    }

    /**
     * The PIVOT IN subquery of each query keeps a sub-query nested in it, whose plan in acceptedQuery prunes the part
     * that calls the administrative function and in rejectedQuery reads it. Master decides per call: code generation
     * constructs only the scalars the generated plan keeps, while the PIVOT IN subquery is flagged, and
     * SqlOptimiser.checkDeferredViewMetadataRequirements() rejects only the table functions and SHOW statements it
     * took into that plan (cd8749a10a). So every view compile accepts acceptedQuery, and CREATE VIEW rejects
     * rejectedQuery at the last occurrence of positionToken. Both queries run ad hoc, as their caller, and return
     * the pivot of data ('a', 42). afterViewCompiles, if any, runs before the ad hoc run.
     */
    private void assertViewPivotRejectsOnlyKeptCall(
            String functionName,
            String acceptedQuery,
            String rejectedQuery,
            String positionToken,
            @Nullable Runnable afterViewCompiles
    ) throws Exception {
        final String expected = """
                a
                42
                """;
        execute("CREATE VIEW pv AS (" + acceptedQuery + ")");
        execute("COMPILE VIEW pv");
        drainViewQueue();
        try (SqlExecutionContext startupContext = engine.createViewCompilerContext(1)) {
            ViewCompilerJob.compileAllViews(engine, startupContext, new ObjList<>());
        }
        assertViewStatus("valid", "");
        assertQuery("SELECT * FROM pv")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);
        execute("DROP VIEW pv");

        final String create = "CREATE VIEW pv AS (" + rejectedQuery + ")";
        assertQuery(create)
                .noLeakCheck()
                .fails(create.lastIndexOf(positionToken), "administrative function cannot be used in view PIVOT IN subquery: " + functionName);
        Assert.assertNull(engine.getTableTokenIfExists("pv"));
        assertViewCompileFlagsClear();
        if (afterViewCompiles != null) {
            afterViewCompiles.run();
        }

        assertQuery(acceptedQuery)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);
        assertQuery(rejectedQuery)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);
        assertViewCompileFlagsClear();
        assertNothingBusy();
    }

    private void assertViewStatus(String status, String invalidationReason) throws Exception {
        assertQuery("SELECT view_status, invalidation_reason FROM views() WHERE view_name = 'pv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tinvalidation_reason\n" + status + '\t' + invalidationReason + '\n');
    }

    private static void createWindowJoinTables() throws SqlException {
        execute("CREATE TABLE t (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                    ('a', 1, 1_000_000), ('b', 2, 2_000_000), ('a', 3, 3_000_000), ('b', 4, 4_000_000), ('a', 5, 5_000_000)
                """);
        execute("CREATE TABLE q (sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO q VALUES
                    ('a', 10, 1_000_000), ('b', 20, 2_000_000), ('a', 30, 2_500_000), ('a', 100, 3_000_000), ('b', 5, 4_000_000)
                """);
    }

    private static int cursorCount(ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories) {
        int cursorCount = 0;
        for (int i = 0, n = factories.size(); i < n; i++) {
            cursorCount += factories.getQuick(i).getCursorCount();
        }
        return cursorCount;
    }

    // functionName() returns the constant the supplier makes and needs the Enterprise security context of its caller
    private static void registerAdminConstant(String functionName, Supplier<Function> constant) throws SqlException {
        final int resultType;
        final Function sample = constant.get();
        try {
            resultType = sample.getType();
        } finally {
            Misc.free(sample);
        }
        final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
        descriptors.add(new FunctionFactoryDescriptor(new FunctionFactory() {
            @Override
            public Constness getConstness() {
                return Constness.CONSTANT;
            }

            @Override
            public int getExecutionRequirements() {
                return SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT;
            }

            @Override
            public int getResultType(IntList argTypes) {
                return resultType;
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
                return constant.get();
            }
        }));
        final var functionFactories = engine.getFunctionFactoryCache().getFactories();
        Assert.assertNull(functionFactories.get(functionName));
        functionFactories.put(functionName, descriptors);
    }

    // admin_scalar() returns 'a' and declares the given requirements, as an Enterprise administrative function such as
    // backup_instance_name() declares REQUIRES_ENTERPRISE_SECURITY_CONTEXT; it counts its constructions
    private static void registerAdminScalar(AtomicInteger requirements, AtomicInteger constructionCount) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
        descriptors.add(new FunctionFactoryDescriptor(new FunctionFactory() {
            @Override
            public Constness getConstness() {
                return Constness.CONSTANT;
            }

            @Override
            public int getExecutionRequirements() {
                return requirements.get();
            }

            @Override
            public int getResultType(IntList argTypes) {
                return ColumnType.VARCHAR;
            }

            @Override
            public String getSignature() {
                return "admin_scalar()";
            }

            @Override
            public Function newInstance(
                    int position,
                    ObjList<Function> args,
                    IntList argPositions,
                    CairoConfiguration configuration,
                    SqlExecutionContext executionContext
            ) {
                constructionCount.incrementAndGet();
                return new VarcharConstant("a");
            }
        }));
        final var functionFactories = engine.getFunctionFactoryCache().getFactories();
        Assert.assertNull(functionFactories.get("admin_scalar"));
        functionFactories.put("admin_scalar", descriptors);
    }

    // admin_varchar() returns 'a' and needs the Enterprise security context of its caller. Unlike admin_scalar(), its
    // function is not constant, as an Enterprise administrative function such as backup_instance_name() is not, so
    // binding keeps the call rather than folding it.
    private static void registerAdminVarchar() throws SqlException {
        final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
        descriptors.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
            @Override
            public Constness getConstness() {
                return Constness.ROW;
            }

            @Override
            public int getExecutionRequirements() {
                return SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT;
            }

            @Override
            public int getResultType(IntList argTypes) {
                return ColumnType.VARCHAR;
            }

            @Override
            public String getSignature() {
                return "admin_varchar()";
            }

            @Override
            public Function newInstance(
                    int position,
                    ObjList<Function> args,
                    IntList argPositions,
                    CairoConfiguration configuration,
                    SqlExecutionContext executionContext
            ) {
                return new VarcharFunction() {
                    private final Utf8String value = new Utf8String("a");

                    @Override
                    public Utf8Sequence getVarcharA(Record rec) {
                        return value;
                    }

                    @Override
                    public Utf8Sequence getVarcharB(Record rec) {
                        return value;
                    }
                };
            }
        }));
        final var functionFactories = engine.getFunctionFactoryCache().getFactories();
        Assert.assertNull(functionFactories.get("admin_varchar"));
        functionFactories.put("admin_varchar", descriptors);
    }
}

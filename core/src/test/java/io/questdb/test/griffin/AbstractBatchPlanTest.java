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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;

import java.util.Arrays;

/**
 * Base test utilities for inspecting and verifying logical/physical plans and execution parity on the batch query
 * engine.
 */
abstract class AbstractBatchPlanTest extends AbstractCairoTest {
    static void assertSameBatchRows(String sqlA, String sqlB) throws SqlException {
        TestUtils.assertEquals(sqlB, batchRows(sqlA), batchRows(sqlB));
    }

    static void assertSameBatchRowsUnordered(String sqlA, String sqlB) throws SqlException {
        TestUtils.assertEquals(sqlB, sorted(batchRows(sqlA)), sorted(batchRows(sqlB)));
    }

    static String batchRows(String sql) throws SqlException {
        return rows(QueryEngine.BATCH, sql);
    }

    /**
     * Creates fact, of every type, and the tables dim and tag, which it joins on k and on g. Keys repeat on both sides,
     * some are NULL and some have no match. The DOUBLE and FLOAT values are multiples of 0.25, so that their sums are
     * exact in any order.
     */
    static void createFactTables() throws SqlException {
        execute("""
                CREATE TABLE fact AS (
                    SELECT
                        x::INT id,
                        CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 7)::INT END k,
                        (x % 3)::INT g,
                        (x % 5 - 2)::BYTE b,
                        (x * 3 % 17 - 5)::SHORT s,
                        CASE WHEN x % 4 = 0 THEN NULL ELSE (x * 7 % 23 - 6)::INT END i,
                        CASE WHEN x % 6 = 0 THEN NULL ELSE x * 13 % 101 END l,
                        CASE WHEN x % 5 = 0 THEN NULL ELSE (x * 11 % 19) * 0.25 END::FLOAT f,
                        CASE WHEN x % 9 = 0 THEN NULL ELSE (x * 5 % 29 - 14) * 0.25 END d,
                        CASE WHEN x % 8 = 0 THEN NULL ELSE ((x * 17 % 31) * 0.25)::DECIMAL(10, 2) END dc,
                        CASE WHEN x % 10 = 0 THEN NULL ELSE ('v' || x % 13)::VARCHAR END v,
                        CASE WHEN x % 10 = 0 THEN NULL ELSE 's' || x % 6 END::SYMBOL sym,
                        CASE WHEN x % 10 = 0 THEN NULL ELSE ('t' || x % 4)::STRING END str,
                        (65 + x % 3)::CHAR ch,
                        CASE WHEN x % 10 = 0 THEN NULL ELSE ('00000000-0000-0000-0000-00000000000' || x % 9)::UUID END u,
                        CASE WHEN x % 10 = 0 THEN NULL ELSE ('10.0.0.' || x % 9)::IPV4 END ip,
                        x % 2 = 0 flag,
                        CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 4 * 1000)::DATE END dt,
                        CASE WHEN x % 10 = 0 THEN NULL ELSE ('u' || x % 4)::GEOHASH(2c) END geo,
                        CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 4)::LONG256 END l256,
                        (x * 600_000_000)::TIMESTAMP ts
                    FROM long_sequence(300)
                ) TIMESTAMP(ts) PARTITION BY DAY""");
        execute("CREATE TABLE dim (k INT, name VARCHAR, w INT)");
        execute("INSERT INTO dim VALUES (0, 'a', 10), (1, 'a', 20), (1, 'b', 30), (1, 'b', 30), (2, 'b', NULL), (3, NULL, 4), (NULL, 'c', 5), (8, 'c', 7), (9, 'd', 1)");
        execute("CREATE TABLE tag (g INT, t SYMBOL, p LONG)");
        execute("INSERT INTO tag VALUES (0, 'p', 1), (1, 'q', 2), (1, 'q', 3), (1, NULL, 4), (7, 'r', 5)");
    }

    static String explain(QueryEngine engine, String sql) throws SqlException {
        return rows(engine, "EXPLAIN " + sql);
    }

    static String rows(QueryEngine engine, String sql) throws SqlException {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engine);
        try {
            final StringSink rows = new StringSink();
            printSql(sql, rows);
            return rows.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    /**
     * The shape of the batch engine's plan of the query: its tables, a join as the pair of the input that probes and the
     * one that builds, and the GROUP BYs, the windows and the reads of a shared plan around their input. The other
     * operators and the sub-queries of expressions leave no trace; the branches of a set operation follow each other.
     */
    static String shape(String sql) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            return shape(compiler.getPlanForTesting());
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    /**
     * The header and the rows, in the order of their text.
     */
    static String sorted(CharSequence rows) {
        final String[] lines = rows.toString().split("\n");
        Arrays.sort(lines, 1, lines.length);
        return String.join("\n", lines);
    }

    static String withoutHints(String sql) {
        return sql.replaceAll("/\\*\\+[^*]*\\*/", "");
    }

    private static String shape(LogicalPlan plan) {
        return switch (plan) {
            case AggregatePlan aggregate -> "group(" + shape(aggregate.getChild()) + ')';
            case JoinPlan join -> {
                final ObjList<JoinInput> steps = join.getOrderedInputs();
                String shape = shape(steps.getQuick(0).getInput());
                for (int i = 1, n = steps.size(); i < n; i++) {
                    final String input = shape(steps.getQuick(i).getInput());
                    shape = steps.getQuick(i).getBuildSide() == BuildSide.MASTER ? '(' + input + ' ' + shape + ')' : '(' + shape + ' ' + input + ')';
                }
                yield shape;
            }
            case ScanPlan scan -> scan.getTableToken().getTableName();
            case SharedReadPlan read -> "shared(" + shape(read.getTarget()) + ')';
            case WindowPlan window -> "window(" + shape(window.getChild()) + ')';
            default -> {
                final StringBuilder shapes = new StringBuilder();
                for (int i = 0, n = plan.inputCount(); i < n; i++) {
                    shapes.append(i > 0 ? " " : "").append(shape(plan.inputAt(i)));
                }
                yield shapes.toString();
            }
        };
    }

    void assertBatchPlan(String sql, String expectedPlan) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            assertQuery(sql).noLeakCheck().assertsPlan(expectedPlan);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    void assertShape(String expected, String sql) throws Exception {
        Assert.assertEquals(sql, expected, shape(sql));
    }
}

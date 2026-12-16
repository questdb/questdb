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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.FuzzConfig;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Compares a LIMIT over joins with the rows of the same query without the LIMIT. The queries join two to
 * four tables with INNER, LEFT, CROSS, ASOF and LT joins, and a sixth of them also unnest an array of the
 * first table. Most of them filter the first table, whose filter a LIMIT over the joins may stop early; they
 * may also filter a joined table, or two tables at once, which filters after the joins, and compare a join key with
 * a column of the joined table, which a hash join checks itself. A runtime constant empties some of the tables. A
 * filter of the first table that stopped at the LIMIT returned too few rows wherever a join or a filter after it
 * dropped rows, see JoinScanLimitTest.
 * <p>
 * Each query runs three ways. Without an ORDER BY a LIMIT may return any rows of the query, in any order, as long
 * as it returns the right number of them, because the planner picks the join order and the side each join hashes
 * for each query on its own. Half of the queries order their rows by the timestamp of the first table, which is
 * unique, either way: there the LIMIT must return the rows of the right master rows too, and may only pick among
 * the rows one master row joins. A constant LIMIT is checked against these rules. The same query with its LIMIT
 * bounds in bind variables compiles to one factory for every bound, so the test reads every row of that factory
 * first, checks them against the query, and then expects exactly the rows the LIMIT keeps of them, in their order.
 * <p>
 * The tables hold NULL keys, rows that match nothing, and up to eight rows each, so the queries return fewer
 * rows than a LIMIT asks for as well as more.
 * RightFullJoinPrefixFuzzTest covers the RIGHT and FULL joins.
 */
public class JoinScanLimitFuzzTest extends AbstractCairoTest {
    // queries that the coverage test draws from a fixed seed
    private static final int CORPUS_SIZE = 1_000;
    // an INNER join that compares its key with another column of the table it joins
    private static final Pattern KEY_COMPARISON = Pattern.compile("(?<!LEFT) JOIN \\S+ ON c\\d = c\\d AND c\\d <= v");
    private static final Pattern LIMIT_FIRST_ROWS = Pattern.compile(" LIMIT \\d+$");
    private static final Pattern LIMIT_LAST_ROWS = Pattern.compile(" LIMIT -\\d+$");
    private static final Pattern LIMIT_LAST_ROWS_RANGE = Pattern.compile(" LIMIT -\\d+, -\\d+$");
    private static final Pattern LIMIT_RANGE = Pattern.compile(" LIMIT \\d+, \\d+$");
    // a LIMIT bound above the row count of every query: four tables of up to eight rows and an UNNEST of up to two
    private static final long EVERY_ROW_LIMIT = 1_000_000;
    private static final int FIRST_TABLE_TIMESTAMP_COLUMN = 4;
    private static final Log LOG = LogFactory.getLog(JoinScanLimitFuzzTest.class);
    // -Dquestdb.fuzz.queries=N runs N queries per test
    private static final int QUERY_COUNT = Integer.getInteger(FuzzConfig.QUERIES_PROP, 300);
    private static final int TABLE_COUNT = 6;

    @Test
    public void testLimitReturnsRowsOfQuery() throws Exception {
        assertLimitsReturnRowsOfQuery();
    }

    @Test
    public void testLimitReturnsRowsOfQueryOverOneRowPageFrames() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1);
        assertLimitsReturnRowsOfQuery();
    }

    @Test
    public void testQueriesCoverJoinAndLimitShapes() {
        // The shapes that the LIMIT advice depends on: INNER joins, which drop rows, LEFT and time-series
        // joins, UNNEST, first tables without a filter, filters after the joins, levels whose filter of the
        // first table takes the LIMIT, and the four LIMIT forms.
        final Rnd rnd = new Rnd(42, 4242);
        int innerCount = 0;
        int leftCount = 0;
        int timeSeriesCount = 0;
        int filterAfterJoinCount = 0;
        int scanLimitCount = 0;
        int firstRowsCount = 0;
        int lastRowsCount = 0;
        int rangeCount = 0;
        int lastRowsRangeCount = 0;
        int unnestCount = 0;
        int unfilteredCount = 0;
        int openedTableCount = 0;
        int emptiedTableCount = 0;
        int keyComparisonCount = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final Query query = generateQuery(rnd);
            final String limit = generateLimit(rnd);
            innerCount += query.hasInnerJoin ? 1 : 0;
            leftCount += query.hasLeftJoin ? 1 : 0;
            timeSeriesCount += query.hasTimeSeriesJoin ? 1 : 0;
            filterAfterJoinCount += query.hasFilterAfterJoin ? 1 : 0;
            unnestCount += query.hasUnnest ? 1 : 0;
            unfilteredCount += query.hasFirstTableFilter ? 0 : 1;
            openedTableCount += query.sql.contains("now() >") ? 1 : 0;
            emptiedTableCount += query.sql.contains("now() <") ? 1 : 0;
            keyComparisonCount += KEY_COMPARISON.matcher(query.sql).find() ? 1 : 0;
            scanLimitCount += !query.hasInnerJoin && !query.hasFilterAfterJoin ? 1 : 0;
            if (LIMIT_FIRST_ROWS.matcher(limit).find()) {
                firstRowsCount++;
            } else if (LIMIT_LAST_ROWS.matcher(limit).find()) {
                lastRowsCount++;
            } else if (LIMIT_RANGE.matcher(limit).find()) {
                rangeCount++;
            } else if (LIMIT_LAST_ROWS_RANGE.matcher(limit).find()) {
                lastRowsRangeCount++;
            }
        }
        final String counts = "inner=" + innerCount + ", left=" + leftCount + ", timeSeries=" + timeSeriesCount
                + ", filterAfterJoin=" + filterAfterJoinCount + ", scanLimit=" + scanLimitCount
                + ", firstRows=" + firstRowsCount + ", lastRows=" + lastRowsCount + ", range=" + rangeCount
                + ", openedTable=" + openedTableCount + ", emptiedTable=" + emptiedTableCount + ", keyComparison=" + keyComparisonCount
                + ", lastRowsRange=" + lastRowsRangeCount + ", unnest=" + unnestCount + ", unfiltered=" + unfilteredCount
                + " of " + CORPUS_SIZE;
        Assert.assertEquals(counts, CORPUS_SIZE, firstRowsCount + lastRowsCount + rangeCount + lastRowsRangeCount);
        Assert.assertTrue(counts, innerCount * 4 >= CORPUS_SIZE);
        Assert.assertTrue(counts, leftCount * 4 >= CORPUS_SIZE);
        Assert.assertTrue(counts, timeSeriesCount * 4 >= CORPUS_SIZE);
        Assert.assertTrue(counts, filterAfterJoinCount * 10 >= CORPUS_SIZE);
        Assert.assertTrue(counts, scanLimitCount * 10 >= CORPUS_SIZE);
        Assert.assertTrue(counts, firstRowsCount * 5 >= CORPUS_SIZE);
        Assert.assertTrue(counts, lastRowsCount * 5 >= CORPUS_SIZE);
        Assert.assertTrue(counts, rangeCount * 5 >= CORPUS_SIZE);
        Assert.assertTrue(counts, lastRowsRangeCount * 5 >= CORPUS_SIZE);
        Assert.assertTrue(counts, unnestCount * 10 >= CORPUS_SIZE);
        Assert.assertTrue(counts, unfilteredCount * 10 >= CORPUS_SIZE);
        Assert.assertTrue(counts, openedTableCount * 10 >= CORPUS_SIZE);
        Assert.assertTrue(counts, emptiedTableCount * 10 >= CORPUS_SIZE);
        Assert.assertTrue(counts, keyComparisonCount * 20 >= CORPUS_SIZE);
    }

    // Appends an ON condition of the table at index joined over a table joined before it: mostly an equality
    // of the INT columns, sometimes a comparison, or an OR, which makes the join a nested loop.
    private static void appendJoinCondition(Rnd rnd, StringBuilder sql, int[] tables, int joined) {
        final int left = tables[rnd.nextInt(joined)];
        final int right = tables[joined];
        switch (rnd.nextInt(9)) {
            case 0 -> sql.append('c').append(left).append(" < c").append(right);
            case 1 ->
                    sql.append('c').append(left).append(" = c").append(right).append(" OR c").append(left).append(" = c").append(right).append(" + 2");
            case 2 ->
                    sql.append('c').append(left).append(" = c").append(right).append(" AND v").append(right).append(" > 1");
            case 3 ->
                    sql.append('c').append(left).append(" = c").append(right).append(" AND c").append(left).append(" <= v").append(right).append(" + 1");
            default -> sql.append('c').append(left).append(" = c").append(right);
        }
    }

    // Appends a table, in one of ten cases under a runtime constant filter, true or false.
    private static void appendTable(Rnd rnd, StringBuilder sql, int table) {
        if (rnd.nextInt(10) == 0) {
            sql.append("(SELECT * FROM t").append(table).append(" WHERE now() ").append(rnd.nextBoolean() ? '>' : '<')
                    .append(" '1971-01-01T00:00:00.000000Z') ");
        }
        sql.append('t').append(table);
    }

    // Appends a predicate on one table: comparisons of the INT and DOUBLE columns, IS [NOT] NULL, and
    // predicates on the SYMBOL column, which is indexed in the even tables.
    private static void appendTablePredicate(Rnd rnd, StringBuilder sql, int table) {
        switch (rnd.nextInt(8)) {
            case 0 -> sql.append('c').append(table).append(" > 0");
            case 1 -> sql.append('c').append(table).append(" IS NOT NULL");
            case 2 -> sql.append('v').append(table).append(" > 1");
            case 3 -> sql.append('s').append(table).append(" = 'a'");
            case 4 -> sql.append('s').append(table).append(" IN ('a', 'b')");
            case 5 -> sql.append('s').append(table).append(" LIKE 'a%'");
            case 6 -> sql.append('c').append(table).append(" != 1");
            default -> sql.append('v').append(table).append(" IS NULL");
        }
    }

    // Returns the LIMIT that reads the bounds of a LIMIT of generateLimit() from bind variables.
    private static String boundLimit(String limit) {
        return limit.indexOf(',') == -1 ? " LIMIT $1" : " LIMIT $1, $2";
    }

    // Sets the bounds of a LIMIT of generateLimit() as bind variables, or, when isEveryRow is set, bounds of the same
    // form that keep every row of the query.
    private static void bindLimit(String limit, boolean isEveryRow) throws SqlException {
        final String bounds = limit.substring(" LIMIT ".length());
        final int comma = bounds.indexOf(',');
        bindVariableService.clear();
        if (comma == -1) {
            bindVariableService.setLong(0, isEveryRow ? EVERY_ROW_LIMIT : Long.parseLong(bounds));
            return;
        }
        bindVariableService.setLong(0, isEveryRow ? 0 : Long.parseLong(bounds.substring(0, comma)));
        bindVariableService.setLong(1, isEveryRow ? EVERY_ROW_LIMIT : Long.parseLong(bounds.substring(comma + 2)));
    }

    // Returns LIMIT n, LIMIT -n, LIMIT lo, hi or LIMIT -hi, -lo, with n from 1 to 6 and 0 <= lo < hi <= 6. The
    // two negative bounds may swap places.
    private static String generateLimit(Rnd rnd) {
        return switch (rnd.nextInt(4)) {
            case 0 -> " LIMIT " + (1 + rnd.nextInt(6));
            case 1 -> " LIMIT -" + (1 + rnd.nextInt(6));
            case 2 -> {
                final int lo = 1 + rnd.nextInt(5);
                final int hi = lo + 1 + rnd.nextInt(6 - lo);
                yield rnd.nextInt(4) > 0 ? " LIMIT -" + hi + ", -" + lo : " LIMIT -" + lo + ", -" + hi;
            }
            default -> {
                final int lo = rnd.nextInt(6);
                yield " LIMIT " + lo + ", " + (lo + 1 + rnd.nextInt(6 - lo));
            }
        };
    }

    // Returns a query that joins two to four of the tables, in an order that rnd picks, and filters the first
    // table. A third of the queries filter a joined table as well, which filters after a LEFT, ASOF or LT
    // join, and a sixth filter on two tables at once, which filters after the joins.
    private static Query generateQuery(Rnd rnd) {
        final int modelCount = 2 + rnd.nextInt(3);
        final int[] tables = new int[TABLE_COUNT];
        for (int i = 0; i < TABLE_COUNT; i++) {
            tables[i] = i;
        }
        for (int i = TABLE_COUNT - 1; i > 0; i--) {
            final int j = rnd.nextInt(i + 1);
            final int tmp = tables[i];
            tables[i] = tables[j];
            tables[j] = tmp;
        }
        final StringBuilder sql = new StringBuilder("SELECT * FROM ");
        appendTable(rnd, sql, tables[0]);
        // whether the join of each table keeps every row it reads: LEFT, ASOF, LT
        final boolean[] isOuterJoined = new boolean[modelCount];
        boolean hasInnerJoin = false;
        boolean hasLeftJoin = false;
        boolean hasTimeSeriesJoin = false;
        for (int joined = 1; joined < modelCount; joined++) {
            final int r = rnd.nextInt(100);
            if (r < 30) {
                sql.append(" JOIN ");
                appendTable(rnd, sql, tables[joined]);
                sql.append(" ON ");
                appendJoinCondition(rnd, sql, tables, joined);
                hasInnerJoin = true;
            } else if (r < 55) {
                sql.append(" LEFT JOIN ");
                appendTable(rnd, sql, tables[joined]);
                sql.append(" ON ");
                appendJoinCondition(rnd, sql, tables, joined);
                isOuterJoined[joined] = true;
                hasLeftJoin = true;
            } else if (r < 70) {
                sql.append(" CROSS JOIN ");
                appendTable(rnd, sql, tables[joined]);
            } else {
                sql.append(r < 85 ? " ASOF JOIN " : " LT JOIN ");
                appendTable(rnd, sql, tables[joined]);
                if (rnd.nextBoolean()) {
                    sql.append(" ON t").append(tables[0]).append(".k = t").append(tables[joined]).append(".k");
                }
                isOuterJoined[joined] = true;
                hasTimeSeriesJoin = true;
            }
        }
        final boolean hasUnnest = rnd.nextInt(6) == 0;
        if (hasUnnest) {
            sql.append(" CROSS JOIN UNNEST(a").append(tables[0]).append(") u(e)");
        }
        final boolean hasFirstTableFilter = rnd.nextInt(5) > 0;
        sql.append(" WHERE ");
        if (hasFirstTableFilter) {
            appendTablePredicate(rnd, sql, tables[0]);
        } else {
            sql.append("true");
        }
        boolean hasFilterAfterJoin = false;
        final int r = rnd.nextInt(6);
        if (r < 2) {
            final int joined = 1 + rnd.nextInt(modelCount - 1);
            sql.append(" AND ");
            appendTablePredicate(rnd, sql, tables[joined]);
            hasFilterAfterJoin = isOuterJoined[joined];
        } else if (r == 2) {
            final int left = rnd.nextInt(modelCount);
            final int right = rnd.nextInt(modelCount);
            sql.append(" AND c").append(tables[left]).append(" = c").append(tables[right]).append(" + 1");
            // a conjunct on two tables filters after the joins, and one on a single table after its join
            hasFilterAfterJoin = left != right || isOuterJoined[left];
        }
        return new Query(sql.toString(), tables[0], hasInnerJoin, hasLeftJoin, hasTimeSeriesJoin, hasFilterAfterJoin, hasUnnest, hasFirstTableFilter);
    }

    // the rows that a LIMIT of generateLimit() keeps of the rows of the query, in their order
    private static List<String> limitedRows(String limit, List<String> rows) {
        final String bounds = limit.substring(" LIMIT ".length());
        final int comma = bounds.indexOf(',');
        final int size = rows.size();
        if (comma == -1) {
            final int n = Integer.parseInt(bounds);
            return n >= 0 ? rows.subList(0, Math.min(n, size)) : rows.subList(Math.max(0, size + n), size);
        }
        final int lo = Integer.parseInt(bounds.substring(0, comma));
        final int hi = Integer.parseInt(bounds.substring(comma + 2));
        return lo < 0
                ? rows.subList(Math.max(0, size + Math.min(lo, hi)), Math.max(0, size + Math.max(lo, hi)))
                : rows.subList(Math.min(lo, size), Math.min(hi, size));
    }

    private static List<String> masterTimestamps(List<String> rows) {
        final List<String> timestamps = new ArrayList<>();
        for (String row : rows) {
            timestamps.add(row.split("\t", -1)[FIRST_TABLE_TIMESTAMP_COLUMN]);
        }
        return timestamps;
    }

    private static void printRows(RecordCursorFactory factory, StringSink sink) throws SqlException {
        sink.clear();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
    }

    private static List<String> rowList(StringSink sink) {
        final String[] lines = sink.toString().split("\n");
        // the first line is the header
        return new ArrayList<>(Arrays.asList(lines).subList(Math.min(1, lines.length), lines.length));
    }

    private static List<String> sorted(List<String> rows) {
        final List<String> copy = new ArrayList<>(rows);
        copy.sort(null);
        return copy;
    }

    private void assertLimitsReturnRowsOfQuery() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> {
            createTables();
            final StringSink rows = new StringSink();
            final StringSink limitRows = new StringSink();
            final int callerJitMode = sqlExecutionContext.getJitMode();
            final boolean callerParallel = sqlExecutionContext.isParallelFilterEnabled();
            try {
                for (int i = 0; i < QUERY_COUNT; i++) {
                    final Query query = generateQuery(rnd);
                    final boolean isOrdered = rnd.nextBoolean();
                    final String sql = isOrdered ? query.sql + " ORDER BY t" + query.firstTable + (rnd.nextBoolean() ? ".ts" : ".ts DESC") : query.sql;
                    final String limit = generateLimit(rnd);
                    final boolean isJit = rnd.nextBoolean();
                    // a parallel filter stops at the LIMIT itself, so most queries use it
                    final boolean isParallel = rnd.nextInt(4) > 0;
                    sqlExecutionContext.setJitMode(isJit ? SqlJitMode.JIT_MODE_ENABLED : SqlJitMode.JIT_MODE_DISABLED);
                    sqlExecutionContext.setParallelFilterEnabled(isParallel);
                    final String message = "sql=" + sql + limit + ", jit=" + isJit + ", parallel=" + isParallel;
                    try {
                        rows.clear();
                        printSql(sql, rows);
                    } catch (Throwable e) {
                        throw new AssertionError("query failed [" + message + ", error=" + e + ']', e);
                    }
                    final List<String> queryRows = rowList(rows);
                    // The LIMIT may pick any rows the order of the query allows, and the planner may plan the query
                    // with the LIMIT another way than without it: the rows are those of the query, as many as the
                    // LIMIT keeps, of the master rows the ORDER BY puts at the bounds of the LIMIT.
                    try {
                        limitRows.clear();
                        printSql(sql + limit, limitRows);
                    } catch (Throwable e) {
                        throw new AssertionError("query with LIMIT failed, although the query runs [" + message + ", error=" + e + ']', e);
                    }
                    final List<String> constantRows = rowList(limitRows);
                    final List<String> expectedConstantRows = limitedRows(limit, queryRows);
                    final String constantMessage = message + ", rows=" + constantRows + ", query rows=" + queryRows;
                    Assert.assertEquals(constantMessage, expectedConstantRows.size(), constantRows.size());
                    if (isOrdered) {
                        Assert.assertEquals(constantMessage, masterTimestamps(expectedConstantRows), masterTimestamps(constantRows));
                    }
                    final List<String> remainingRows = new ArrayList<>(queryRows);
                    for (String row : constantRows) {
                        Assert.assertTrue(constantMessage + ", extra row=" + row, remainingRows.remove(row));
                    }
                    // One factory plans the LIMIT once for all its bounds, so the rows a LIMIT of it returns are
                    // exactly those that the LIMIT keeps of every row the factory returns, in their order.
                    final String boundMessage = "sql=" + sql + boundLimit(limit) + ", bounds=" + limit + ", jit=" + isJit + ", parallel=" + isParallel;
                    try (RecordCursorFactory factory = select(sql + boundLimit(limit))) {
                        bindLimit(limit, true);
                        printRows(factory, limitRows);
                        final List<String> everyRow = rowList(limitRows);
                        Assert.assertEquals(boundMessage + ", every row", sorted(queryRows), sorted(everyRow));
                        if (isOrdered) {
                            Assert.assertEquals(boundMessage + ", every row", masterTimestamps(queryRows), masterTimestamps(everyRow));
                        }
                        bindLimit(limit, false);
                        printRows(factory, limitRows);
                        Assert.assertEquals(
                                boundMessage + ", every row=" + everyRow,
                                String.join("\n", limitedRows(limit, everyRow)),
                                String.join("\n", rowList(limitRows))
                        );
                    } catch (AssertionError e) {
                        throw e;
                    } catch (Throwable e) {
                        throw new AssertionError("query with bound LIMIT failed, although the query runs [" + boundMessage + ", error=" + e + ']', e);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(callerJitMode);
                sqlExecutionContext.setParallelFilterEnabled(callerParallel);
            }
        });
    }

    private void createTables() throws SqlException {
        for (int t = 0; t < TABLE_COUNT; t++) {
            // the SYMBOL column is indexed in the even tables
            execute("CREATE TABLE t" + t + " (c" + t + " INT, k INT, v" + t + " DOUBLE, s" + t + " SYMBOL" + (t % 2 == 0 ? " INDEX" : "")
                    + ", ts TIMESTAMP, a" + t + " DOUBLE[]) TIMESTAMP(ts) PARTITION BY DAY");
            // NULL join keys, keys that match nothing, rows over two days, and NULL, empty and longer arrays
            execute("INSERT INTO t" + t + " SELECT CASE WHEN (x + " + t + ") % 4 = 0 THEN NULL ELSE (x * " + (t + 2) + ") % 5 END, x % 3,"
                    + " CASE WHEN (x + " + t + ") % 5 = 0 THEN NULL ELSE ((x * " + (t + 1) + ") % 4) * 1.5 END,"
                    + " CASE WHEN (x + " + t + ") % 4 = 1 THEN NULL WHEN (x * " + (t + 1) + ") % 3 = 0 THEN 'a' WHEN (x * " + (t + 1) + ") % 3 = 1 THEN 'b' ELSE 'c' END,"
                    + " timestamp_sequence('2024-01-01T20:00:00.000000Z'::TIMESTAMP + " + (t * 1_000_000) + ", 3_600_000_000),"
                    + " CASE x % 4 WHEN 0 THEN NULL WHEN 1 THEN ARRAY[x * 1.0, 2.0] WHEN 2 THEN ARRAY[]::DOUBLE[] ELSE ARRAY[x * 1.0] END"
                    + " FROM long_sequence(" + (3 + (t * 2) % 6) + ")");
        }
    }

    // a query of generateQuery() and its shape
    private record Query(String sql, int firstTable, boolean hasInnerJoin, boolean hasLeftJoin,
                         boolean hasTimeSeriesJoin,
                         boolean hasFilterAfterJoin, boolean hasUnnest, boolean hasFirstTableFilter) {
    }
}

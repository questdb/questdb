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

package io.questdb.test.griffin.fuzz.clauses;

import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.fuzz.FuzzConfig;
import io.questdb.test.griffin.fuzz.FuzzNames;
import io.questdb.test.griffin.fuzz.FuzzSource;
import io.questdb.test.griffin.fuzz.FuzzTable;
import io.questdb.test.griffin.fuzz.GeneratedQuery;
import io.questdb.test.griffin.fuzz.PredicateGenerator;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.expr.ExpressionGenerator;
import io.questdb.test.griffin.fuzz.expr.FuzzExpr;

import java.time.LocalDate;

/**
 * Single-table {@code SELECT [DISTINCT] expr[, expr]* FROM t [WHERE p]
 * [ORDER BY key[, key]* [ASC|DESC]] [LIMIT [-]N]}. Projection entries are
 * typed expressions produced by {@link ExpressionGenerator}. A
 * {@code SELECT *} shape is still emitted occasionally for wildcard
 * coverage. ORDER BY prefers projection aliases when they exist; when
 * aliases are off (or {@code SELECT *} was chosen), it falls back to
 * the designated timestamp column &mdash; or is skipped if the source
 * has none (virtual tables).
 * <p>
 * {@code DISTINCT} is emitted on a fraction of queries to fuzz the
 * generic distinct execution paths (the DISTINCT-to-GROUP BY rewrite and
 * its async variants) over arbitrary projections and source shapes &mdash;
 * separate from the narrow single-column DISTINCT that
 * {@link io.questdb.test.griffin.fuzz.clauses.PostingClause} emits to
 * drive the posting index. The ts-fallback ORDER BY is suppressed under
 * DISTINCT since DISTINCT forbids ordering by a non-projected column.
 * <p>
 * Over a source with a designated timestamp, a query sometimes also reads an
 * interval of it, a conjunct the planner turns into the interval of the table
 * scan: a day, a range or a half-open bound, at row timestamps and between
 * them. A negative LIMIT reads the last rows, which a scan claims from its end.
 * <p>
 * A query over a source with a designated timestamp also sometimes selects rows by their position, with a conjunct
 * over the timestamp that the planner keeps as a filter: rows spread apart, every row whose timestamp is a multiple of
 * a period, or clustered, the run of rows of some hours of each day. A scan that reads the column files explicitly
 * reads the timestamp first, and the other columns of the rows such a filter keeps after it.
 */
public final class SimpleClause {
    // The days past FuzzConfig.TS_START that interval bounds fall in: the rows of every fuzz table and some past them.
    private static final int INTERVAL_DAYS = 4;
    // One query over a source with a designated timestamp in this many reads an interval of it.
    private static final int INTERVAL_ONE_IN_N = 4;
    // Interval bounds fall on this grid: every other point is a row timestamp of the default fuzz tables, the rest
    // fall between rows.
    private static final int INTERVAL_STEP_MINUTES = 15;
    private static final int INTERVAL_STEPS = INTERVAL_DAYS * 24 * 60 / INTERVAL_STEP_MINUTES;
    // One query over a source with a designated timestamp in this many selects rows by their position.
    private static final int SELECTION_ONE_IN_N = 4;
    // The periods, in microseconds, whose multiples the timestamps of the rows a spread selection keeps are: two hours,
    // six hours and a day.
    private static final long[] SELECTION_PERIODS = {7_200_000_000L, 21_600_000_000L, 86_400_000_000L};

    private SimpleClause() {
    }

    public static GeneratedQuery generate(Rnd rnd, FuzzSource source, BindContext ctx, boolean injectFaultFn) {
        FuzzTable table = source.getTable();
        boolean useTableAlias = rnd.nextBoolean();
        boolean useColAliases = rnd.nextBoolean();
        boolean distinct = rnd.nextInt(4) == 0;
        String alias = useTableAlias ? "t0" : null;
        String qualifier = useTableAlias ? alias : null;

        StringSink sql = new StringSink();
        sql.put(source.getPrefixSql());
        sql.put("SELECT ");
        if (distinct) {
            sql.put("DISTINCT ");
        }
        int numAliases = appendProjection(sql, rnd, table, qualifier, useColAliases, ctx);
        sql.put(" FROM ").put(source.getFromSqlWithGarble(rnd));
        if (useTableAlias) {
            sql.put(' ').put(alias);
        }

        boolean hasWhere = PredicateGenerator.appendWhere(sql, rnd, table.getColumns(), qualifier, 2, ctx, injectFaultFn);
        if (table.getTsColumnName() != null && rnd.nextInt(INTERVAL_ONE_IN_N) == 0) {
            sql.put(hasWhere ? " AND " : " WHERE ");
            appendInterval(sql, rnd, qualifier, table.getTsColumnName());
            hasWhere = true;
        }
        if (table.getTsColumnName() != null && rnd.nextInt(SELECTION_ONE_IN_N) == 0) {
            sql.put(hasWhere ? " AND " : " WHERE ");
            appendSelection(sql, rnd, qualifier, table.getTsColumnName());
        }

        if (rnd.nextBoolean()) {
            appendOrderBy(sql, rnd, table, qualifier, numAliases, distinct);
        }

        // LIMIT without a fully-disambiguating ORDER BY can pick a different
        // subset on each run when the source has parallel non-determinism. We
        // emit it half the time and let the runner know which queries are
        // safe to compare row-for-row vs. row-count-only.
        boolean hasLimit = rnd.nextBoolean();
        if (hasLimit) {
            sql.put(" LIMIT ").put(rnd.nextInt(3) == 0 ? -(1 + rnd.nextInt(50)) : 1 + rnd.nextInt(50));
        }
        return new GeneratedQuery(sql.toString(), !hasLimit);
    }

    /**
     * Adds NULLS FIRST or NULLS LAST to about a third of the ORDER BY terms.
     */
    public static void appendNullsPlacement(StringSink sink, Rnd rnd) {
        if (rnd.nextInt(3) == 0) {
            sink.put(rnd.nextBoolean() ? " NULLS FIRST" : " NULLS LAST");
        }
    }

    private static void appendInterval(StringSink sink, Rnd rnd, String qualifier, String tsColumn) {
        if (qualifier != null) {
            sink.put(qualifier).put('.');
        }
        sink.put(tsColumn);
        switch (rnd.nextInt(4)) {
            case 0 ->
                    sink.put(" IN '").put(LocalDate.parse(FuzzConfig.TS_START).plusDays(rnd.nextInt(INTERVAL_DAYS)).toString()).put('\'');
            case 1 -> {
                final int a = rnd.nextInt(INTERVAL_STEPS);
                final int b = rnd.nextInt(INTERVAL_STEPS);
                sink.put(" BETWEEN ");
                appendIntervalBound(sink, Math.min(a, b));
                sink.put(" AND ");
                appendIntervalBound(sink, Math.max(a, b));
            }
            case 2 -> {
                sink.put(rnd.nextBoolean() ? " >= " : " > ");
                appendIntervalBound(sink, rnd.nextInt(INTERVAL_STEPS));
            }
            default -> {
                sink.put(rnd.nextBoolean() ? " < " : " <= ");
                appendIntervalBound(sink, rnd.nextInt(INTERVAL_STEPS));
            }
        }
    }

    // The timestamp literal of point step of the interval grid.
    private static void appendIntervalBound(StringSink sink, int step) {
        sink.put('\'').put(LocalDate.parse(FuzzConfig.TS_START).atStartOfDay().plusMinutes((long) step * INTERVAL_STEP_MINUTES).toString())
                .put(":00.000000Z'");
    }

    private static void appendOrderBy(
            StringSink sink,
            Rnd rnd,
            FuzzTable table,
            String qualifier,
            int numAliases,
            boolean distinct
    ) {
        // With DISTINCT the ts-fallback would order by a possibly-unprojected
        // column, which DISTINCT forbids; only the alias/positional path below
        // (numAliases > 0) is guaranteed to reference projected columns.
        if (numAliases == 0 && (distinct || table.getTsColumnName() == null)) {
            return;
        }
        sink.put(" ORDER BY ");
        if (numAliases > 0) {
            int picks = 1 + rnd.nextInt(Math.min(2, numAliases));
            for (int i = 0; i < picks; i++) {
                if (i > 0) {
                    sink.put(", ");
                }
                int idx = rnd.nextInt(numAliases);
                // alias-style "eN" or 1-based positional reference.
                if (rnd.nextBoolean()) {
                    sink.put('e').put(idx);
                } else {
                    sink.put(idx + 1);
                }
                if (rnd.nextBoolean()) {
                    sink.put(rnd.nextBoolean() ? " ASC" : " DESC");
                }
                appendNullsPlacement(sink, rnd);
            }
            return;
        }
        // Fallback: ORDER BY ts, the one guaranteed-sortable column. A scan already delivers that order, so a
        // second key now and then makes the planner sort rows that arrive in timestamp order, which keep their
        // streamed timestamp through the sort.
        if (qualifier != null) {
            sink.put(qualifier).put('.');
        }
        sink.put(FuzzNames.column(rnd, table.getTsColumnName()));
        sink.put(rnd.nextBoolean() ? " ASC" : " DESC");
        appendNullsPlacement(sink, rnd);
        final String secondKey = rnd.nextInt(4) == 0 ? JoinClauseSupport.pickOrderableColumn(rnd, table) : null;
        if (secondKey != null) {
            sink.put(", ");
            if (qualifier != null) {
                sink.put(qualifier).put('.');
            }
            sink.put(FuzzNames.column(rnd, secondKey));
            appendNullsPlacement(sink, rnd);
        }
    }

    /**
     * @return the number of {@code eN} aliases emitted into the projection
     * (0 when {@code SELECT *} or column aliases are off).
     */
    private static int appendProjection(
            StringSink sink,
            Rnd rnd,
            FuzzTable table,
            String qualifier,
            boolean useColAliases,
            BindContext ctx
    ) {
        if (rnd.nextInt(5) == 0) {
            if (qualifier != null) {
                sink.put(qualifier).put(".*");
            } else {
                sink.put('*');
            }
            return 0;
        }

        ExpressionGenerator gen = new ExpressionGenerator(rnd, table.getColumns(), qualifier, 2);
        int n = 1 + rnd.nextInt(5);
        for (int i = 0; i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            FuzzExpr e = gen.generateAnyKind();
            e.appendSql(sink, ctx);
            if (useColAliases) {
                sink.put(" AS e").put(i);
            }
        }
        return useColAliases ? n : 0;
    }

    private static void appendSelection(StringSink sink, Rnd rnd, String qualifier, String tsColumn) {
        if (rnd.nextBoolean()) {
            sink.put("hour(");
            if (qualifier != null) {
                sink.put(qualifier).put('.');
            }
            final int hour = rnd.nextInt(24);
            sink.put(tsColumn).put(") BETWEEN ").put(hour).put(" AND ").put(Math.min(23, hour + rnd.nextInt(4)));
        } else {
            if (qualifier != null) {
                sink.put(qualifier).put('.');
            }
            sink.put(tsColumn).put("::LONG % ").put(SELECTION_PERIODS[rnd.nextInt(SELECTION_PERIODS.length)]).put(" = 0");
        }
    }
}

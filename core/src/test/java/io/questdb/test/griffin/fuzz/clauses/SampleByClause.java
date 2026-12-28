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
import io.questdb.std.datetime.microtime.Micros;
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
import io.questdb.test.griffin.fuzz.types.ColumnKind;

/**
 * SELECT [keyExpr,] aggExpr, ts FROM t [WHERE p]
 * SAMPLE BY N[s|m|h|d] [FILL(mode)] [ALIGN TO CALENDAR | FIRST OBSERVATION] [HAVING c]
 * <p>
 * A quarter of the queries filter their groups with {@code HAVING count() ...}, which FILL excludes. The select list of
 * such a query may leave out the aggregate, and under DISTINCT the timestamp. It carries a reference query that reads
 * the same buckets as a derived table and filters them with {@code WHERE}.
 * <p>
 * Key slot and aggregate argument are {@link FuzzExpr}s. Table alias is
 * skipped here because SAMPLE BY interacts oddly with a qualified
 * reference to the designated timestamp in some QuestDB paths; column
 * aliases are still randomized.
 */
public final class SampleByClause {

    // the aggregates of a numeric argument the aggregate slot draws: families whose kernels a SAMPLE BY runs bucket by
    // bucket, each with a numeric result that every FILL mode fills, FILL(LINEAR) included
    private static final String[] AGGREGATES = {"avg", "sum", "min", "max", "first", "last", "first_not_null", "last_not_null", "ksum", "count"};

    // The SAMPLE BY key-kind option list. The null at index 4 is the
    // identifier slot: pickGroupableKind fills it from
    // ExpressionGenerator.pickIdentifierKind only when the index draw lands
    // there, so the picker's column scans and its rnd draw cost nothing on the
    // five draws in six that discard it.
    private static final ColumnKind[] GROUPABLE_KINDS = {
            ColumnKind.STRING_LIKE, ColumnKind.NUMERIC, ColumnKind.BOOLEAN,
            ColumnKind.CHAR, null /* identifier */, ColumnKind.DECIMAL
    };

    private static final String[] INTERVALS = {"5m", "15m", "1h", "1d"};
    private static final long[] INTERVAL_MICROS = {5 * Micros.MINUTE_MICROS, 15 * Micros.MINUTE_MICROS, Micros.HOUR_MICROS, Micros.DAY_MICROS};
    // Keep both differential executions within their sort workspace even when every input row has a distinct key.
    private static final int MAX_KEYED_FILL_ROWS = 250_000;

    private SampleByClause() {
    }

    public static GeneratedQuery generate(Rnd rnd, FuzzSource source, BindContext ctx, boolean injectFaultFn, FuzzConfig config) {
        FuzzTable table = source.getTable();
        final boolean hasHaving = rnd.nextInt(4) == 0;
        final boolean isDistinct = hasHaving && rnd.nextInt(3) == 0;
        // the reference query reads the columns by their aliases
        boolean useColAliases = rnd.nextBoolean() || hasHaving;
        ExpressionGenerator exprGen = new ExpressionGenerator(rnd, table.getColumns(), null, 2);
        // Alias slot names in SELECT order. When aliases are off the
        // slots are unnamed, but their 1-based position is still a valid
        // ORDER BY target, so we always keep track of count.
        String[] aliasNames = new String[3];
        int slots = 0;

        StringSink sql = new StringSink();
        sql.put(source.getPrefixSql());
        sql.put(isDistinct ? "SELECT DISTINCT " : "SELECT ");
        final int selectListLo = sql.length();
        if (rnd.nextBoolean()) {
            FuzzExpr key = exprGen.generateOfKind(pickGroupableKind(rnd, exprGen));
            key.appendSql(sql, ctx);
            if (useColAliases) {
                sql.put(" AS k_a");
                aliasNames[slots] = "k_a";
            }
            slots++;
        }
        if (!hasHaving || rnd.nextInt(3) > 0) {
            if (slots > 0) {
                sql.put(", ");
            }
            if (rnd.nextBoolean()) {
                sql.put(AGGREGATES[rnd.nextInt(AGGREGATES.length)]).put('(');
                exprGen.generateOfKind(ColumnKind.NUMERIC).appendSql(sql, ctx);
                sql.put(')');
            } else {
                sql.put("count()");
            }
            if (useColAliases) {
                sql.put(" AS agg_a");
                aliasNames[slots] = "agg_a";
            }
            slots++;
        }
        if (!isDistinct || slots == 0 || rnd.nextBoolean()) {
            if (slots > 0) {
                sql.put(", ");
            }
            sql.put(FuzzNames.column(rnd, table.getTsColumnName()));
            if (useColAliases) {
                sql.put(" AS ts_a");
                aliasNames[slots] = "ts_a";
            }
            slots++;
        }
        final int selectListHi = sql.length();

        sql.put(" FROM ").put(source.getFromSqlWithGarble(rnd));

        PredicateGenerator.appendWhere(sql, rnd, table.getColumns(), null, 1, ctx, injectFaultFn);

        int interval = rnd.nextInt(INTERVALS.length);
        // FILL only applies to a few modes and breaks FROM-TO. Keep simple.
        final int fillMode = hasHaving ? -1 : rnd.nextInt(5);
        if (slots == 3 && fillMode >= 0 && fillMode < 4) {
            // A filled bucket may contain every key. A composite partition adds at most three backdated rows.
            final long maxKeys = config.getRowsPerTable() + 3L;
            final long span = (config.getRowsPerTable() - 1L) * config.getStepMicros();
            while (interval < INTERVALS.length - 1 && maxKeys * (span / INTERVAL_MICROS[interval] + 2) > MAX_KEYED_FILL_ROWS) {
                interval++;
            }
        }
        sql.put(" SAMPLE BY ").put(INTERVALS[interval]);

        switch (fillMode) {
            case 0 -> sql.put(" FILL(NULL)");
            case 1 -> sql.put(" FILL(PREV)");
            case 2 -> sql.put(" FILL(LINEAR)");
            case 3 -> sql.put(" FILL(0)");
            default -> {
                // no FILL
            }
        }

        if (rnd.nextBoolean()) {
            sql.put(" ALIGN TO CALENDAR");
        } else if (rnd.nextInt(4) == 0) {
            sql.put(" ALIGN TO FIRST OBSERVATION");
        }

        final StringSink reference = hasHaving ? new StringSink() : null;
        if (hasHaving) {
            reference.put(source.getPrefixSql()).put(isDistinct ? "SELECT DISTINCT " : "SELECT ");
            for (int i = 0; i < slots; i++) {
                reference.put(i > 0 ? ", " : "").put(aliasNames[i]);
            }
            reference.put(" FROM (SELECT ").put(sql, selectListLo, selectListHi).put(", count() AS h0")
                    .put(sql, selectListHi, sql.length()).put(") WHERE ");
            sql.put(" HAVING ");
            GroupByClause.appendCountTest(sql, reference, rnd);
        }
        final int tailLo = sql.length();

        if (rnd.nextBoolean()) {
            int picks = 1 + rnd.nextInt(Math.min(2, slots));
            sql.put(" ORDER BY ");
            for (int i = 0; i < picks; i++) {
                if (i > 0) {
                    sql.put(", ");
                }
                int idx = rnd.nextInt(slots);
                // Prefer alias names when they exist, otherwise fall back
                // to 1-based positional reference; both are valid in SQL.
                if (aliasNames[idx] != null && rnd.nextBoolean()) {
                    sql.put(aliasNames[idx]);
                } else {
                    sql.put(idx + 1);
                }
                if (rnd.nextBoolean()) {
                    sql.put(rnd.nextBoolean() ? " ASC" : " DESC");
                }
            }
        }

        // SampleByClause never emits LIMIT, so the result multiset is stable
        // across runs.
        final GeneratedQuery query = new GeneratedQuery(sql.toString(), true);
        if (!hasHaving) {
            return query;
        }
        reference.put(sql, tailLo, sql.length());
        return query.withReference(reference.toString());
    }

    /**
     * Draws the kind of the SAMPLE BY key slot. The identifier slot asks
     * {@code exprGen} which of UUID, IPv4 and LONG256 the table carries rather
     * than drawing one of the three blind -- see
     * {@link ExpressionGenerator#pickIdentifierKind} for what a blind draw
     * costs and why the choice cannot move downstream into the leaf.
     * {@link #GROUPABLE_KINDS} carries a {@code null} in that slot and this
     * method resolves it only when the index draw wins it, which keeps the draw
     * distribution unchanged and spares the five calls in six that discard the
     * identifier both column scans and an {@code rnd} draw.
     * <p>
     * Public for the same reason as {@link GroupByClause#pickGroupableKind}:
     * {@code FilterShapeCoverageTest#testIdentifierKeySlotDrawFollowsTheTable}
     * drives this picker itself, so putting
     * {@link ColumnKind#randomIdentifier} back into {@link #GROUPABLE_KINDS}
     * fails that pin instead of quietly orphaning the table-aware draw.
     */
    public static ColumnKind pickGroupableKind(Rnd rnd, ExpressionGenerator exprGen) {
        ColumnKind kind = GROUPABLE_KINDS[rnd.nextInt(GROUPABLE_KINDS.length)];
        return kind != null ? kind : exprGen.pickIdentifierKind();
    }
}

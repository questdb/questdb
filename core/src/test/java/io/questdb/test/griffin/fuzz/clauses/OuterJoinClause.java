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

import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.fuzz.FuzzColumn;
import io.questdb.test.griffin.fuzz.FuzzConfig;
import io.questdb.test.griffin.fuzz.FuzzNames;
import io.questdb.test.griffin.fuzz.FuzzTable;
import io.questdb.test.griffin.fuzz.GeneratedQuery;
import io.questdb.test.griffin.fuzz.PredicateGenerator;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.expr.ExpressionGenerator;
import io.questdb.test.griffin.fuzz.types.ColumnKind;

/**
 * Outer joins over two or three WAL tables, in the two shapes that the planner rewrites:
 * <ul>
 *     <li>A LEFT or RIGHT JOIN whose WHERE rejects NULLs of the side the join NULL-extends, which
 *     reduces it to an inner join and lets the planner push that side's conjuncts into its scan:
 *     <pre>
 *     SELECT ... FROM t a (LEFT | RIGHT) JOIN u b ON a.key = b.key [AND ...]
 *     WHERE [preserved-side predicate AND] nullable-side predicate [AND text column op timestamp]
 *     </pre>
 *     The conjunct that compares a text column with a timestamp may fail on a row whose text is not a
 *     timestamp, so the planner must not evaluate it on rows the join never pairs. One query in four
 *     joins on a text key, keeps the preserved side to the key texts that do not start with
 *     {@code s}, the numbers {@code '5'} and {@code '-5'}, and compares the NULL-extended side's
 *     key with a timestamp: the rows the join pairs hold numbers, which read as timestamps, and the
 *     rows it leaves out hold the other texts. A LIKE keeps the planner from carrying the filter
 *     across the join key to the other side, where it would guard the comparison.</li>
 *     <li>A key-less LEFT JOIN after a keyed join, whose ON compares a column of the joined rows
 *     with one of the third input, which the planner runs as a nested loop that memoizes the
 *     matches of the joined rows' values:
 *     <pre>
 *     SELECT ... FROM t a [LEFT] JOIN u b ON a.key = b.key
 *     LEFT JOIN v c ON (a | b).k op c.k AND c.k = K | (a | b).ts BETWEEN c.ts AND dateadd('h', H, c.ts)
 *     [AND c.k = K] [AND c.lk = L]
 *     [WHERE predicate]
 *     </pre>
 *     Each joined row pairs with the rows of c that the ON keeps, so on the large tables of a
 *     concurrent run the result would reach millions of rows. Equalities on keys of c narrow the ON
 *     until the result fits {@link FuzzConfig#isJoinTooLarge}; on the default tables the ON stays
 *     as drawn.</li>
 * </ul>
 * The join keys are the key columns every fuzz table shares, so the joins pair rows. A query with a
 * WHERE carries a fenced form that wraps the WHERE in a CASE. The CASE does reject a NULL, which
 * reads as false, but the fence relies on the planner not seeing through a CASE, so the planner
 * neither reduces the join nor pushes the WHERE below it. QueryRunner compares the two: a conjunct
 * that the planner pushes where it means something else, or evaluates on rows the join drops, shows
 * as a divergence. The queries carry no LIMIT, so every axis compares their rows.
 */
public final class OuterJoinClause {
    private static final String[] COMPARISONS = {"<", "<=", ">", ">=", "=", "!="};
    private static final String[] KEYS = {"sym", "k", "lk", "vk"};
    // the keys of c, each of 16 values, that narrow the ON of a key-less LEFT JOIN
    private static final String[] NARROWING_KEYS = {"k", "lk"};
    private static final String[] TIMESTAMP_LITERALS = {
            "'2024-01-01T00:00:00.000000Z'", "'2024-01-02T12:00:00.000000Z'", "'1970-01-01T00:00:00.000005Z'"
    };
    private static final int[] WINDOW_HOURS = {1, 2, 6};

    private OuterJoinClause() {
    }

    public static GeneratedQuery generate(
            Rnd rnd,
            ObjList<FuzzTable> tables,
            FuzzTable t,
            BindContext ctx,
            boolean injectFaultFn,
            FuzzConfig config
    ) {
        final FuzzTable other = pickOther(rnd, tables, t);
        return rnd.nextBoolean()
                ? generateReduced(rnd, t, other, ctx, injectFaultFn)
                : generateMemoized(rnd, t, other, tables.getQuick(rnd.nextInt(tables.size())), ctx, injectFaultFn, config);
    }

    private static void appendKeys(StringSink sql, Rnd rnd, String leftAlias, String rightAlias, String firstKey) {
        sql.put(" ON ");
        appendKey(sql, rnd, leftAlias, rightAlias, firstKey);
        if (rnd.nextInt(3) == 0) {
            String second = KEYS[rnd.nextInt(KEYS.length)];
            if (second.equals(firstKey)) {
                second = KEYS[(indexOf(firstKey) + 1) % KEYS.length];
            }
            sql.put(" AND ");
            appendKey(sql, rnd, leftAlias, rightAlias, second);
        }
    }

    private static void appendKey(StringSink sql, Rnd rnd, String leftAlias, String rightAlias, String key) {
        sql.put(leftAlias).put('.').put(FuzzNames.column(rnd, key)).put(" = ").put(rightAlias).put('.').put(FuzzNames.column(rnd, key));
    }

    private static void appendProjection(StringSink sql, Rnd rnd, ObjList<ExpressionGenerator> sides, BindContext ctx) {
        sql.put("SELECT ");
        final int n = 2 + rnd.nextInt(4);
        for (int i = 0; i < n; i++) {
            if (i > 0) {
                sql.put(", ");
            }
            sides.getQuick(rnd.nextInt(sides.size())).generateAnyKind().appendSql(sql, ctx);
            sql.put(" AS e").put(i);
        }
    }

    // A comparison of a text column of the table with a timestamp, which fails on a text that is
    // not a timestamp: a literal, the table's designated timestamp, or an IN list of both.
    private static void appendTextVsTimestamp(StringSink sql, Rnd rnd, FuzzTable table, String alias, String textColumn) {
        final String text = alias + '.' + FuzzNames.column(rnd, textColumn);
        final String ts = alias + '.' + FuzzNames.column(rnd, table.getTsColumnName());
        final String literal = TIMESTAMP_LITERALS[rnd.nextInt(TIMESTAMP_LITERALS.length)] + "::TIMESTAMP";
        switch (rnd.nextInt(4)) {
            case 0 -> sql.put(text).put(' ').put(COMPARISONS[rnd.nextInt(COMPARISONS.length)]).put(' ').put(literal);
            case 1 -> sql.put(ts).put(' ').put(COMPARISONS[rnd.nextInt(COMPARISONS.length)]).put(' ').put(text);
            case 2 ->
                    sql.put(ts).put(" IN (").put(text).put(", ").put(TIMESTAMP_LITERALS[rnd.nextInt(TIMESTAMP_LITERALS.length)]).put(')');
            default -> sql.put(text).put(" = ").put(ts);
        }
    }

    private static String fence(StringSink sql, int whereStart) {
        if (whereStart < 0) {
            return null;
        }
        final String s = sql.toString();
        return s.substring(0, whereStart) + " WHERE CASE WHEN " + s.substring(whereStart + " WHERE ".length()) + " THEN true ELSE false END";
    }

    private static GeneratedQuery generateMemoized(
            Rnd rnd,
            FuzzTable t,
            FuzzTable u,
            FuzzTable v,
            BindContext ctx,
            boolean injectFaultFn,
            FuzzConfig config
    ) {
        final ObjList<ExpressionGenerator> sides = new ObjList<>();
        sides.add(new ExpressionGenerator(rnd, t.getColumns(), "a", 2));
        sides.add(new ExpressionGenerator(rnd, u.getColumns(), "b", 2));
        sides.add(new ExpressionGenerator(rnd, v.getColumns(), "c", 2));
        final StringSink sql = new StringSink();
        appendProjection(sql, rnd, sides, ctx);
        sql.put(" FROM ").put(FuzzNames.table(rnd, t.getName())).put(" a");
        sql.put(rnd.nextBoolean() ? " JOIN " : " LEFT JOIN ").put(FuzzNames.table(rnd, u.getName())).put(" b");
        appendKeys(sql, rnd, "a", "b", KEYS[rnd.nextInt(KEYS.length)]);
        sql.put(" LEFT JOIN ").put(FuzzNames.table(rnd, v.getName())).put(" c ON ");
        // the memo keys on the values of the joined rows that the ON reads, which the keyed join repeats
        final String outer = rnd.nextBoolean() ? "a" : "b";
        // the rows of c that the ON pairs with a joined row
        long pairedRows;
        int narrowingKey = 0;
        if (rnd.nextBoolean()) {
            // c.k = K keeps a sixteenth of c
            sql.put(outer).put('.').put(FuzzNames.column(rnd, "k")).put(' ').put(COMPARISONS[rnd.nextInt(4)]).put(" c.").put(FuzzNames.column(rnd, "k"));
            sql.put(" AND c.").put(FuzzNames.column(rnd, "k")).put(" = ").put(rnd.nextInt(16));
            pairedRows = config.getRowsPerTable() / 16;
            narrowingKey = 1;
        } else {
            final int hours = WINDOW_HOURS[rnd.nextInt(WINDOW_HOURS.length)];
            if (rnd.nextBoolean()) {
                sql.put(outer).put('.').put(FuzzNames.column(rnd, "ts")).put(" BETWEEN c.ts AND dateadd('h', ").put(hours).put(", c.ts)");
            } else {
                sql.put("c.ts BETWEEN dateadd('h', -").put(hours).put(", ").put(outer).put(".ts) AND ").put(outer).put(".ts");
            }
            pairedRows = hours * Micros.HOUR_MICROS / config.getStepMicros() + 1;
        }
        // draws nothing while the result fits, so the default tables keep the draws as they were
        for (; narrowingKey < NARROWING_KEYS.length && config.isJoinTooLarge(pairedRows); narrowingKey++) {
            sql.put(" AND c.").put(FuzzNames.column(rnd, NARROWING_KEYS[narrowingKey])).put(" = ").put(rnd.nextInt(16));
            pairedRows /= 16;
        }
        int whereStart = -1;
        final boolean hasWhere = rnd.nextBoolean();
        if (hasWhere || injectFaultFn) {
            whereStart = sql.length();
            sql.put(" WHERE ");
            if (injectFaultFn) {
                sql.put(TestFaultFunctionFactory.CALL);
                if (hasWhere) {
                    sql.put(" AND ");
                }
            }
            if (hasWhere) {
                final int pick = rnd.nextInt(3);
                sql.put(new PredicateGenerator(rnd, 1).generate(pick == 0 ? t.getColumns() : pick == 1 ? u.getColumns() : v.getColumns(), pick == 0 ? "a" : pick == 1 ? "b" : "c", ctx));
            }
        }
        return new GeneratedQuery(sql.toString(), true).withFencedSql(fence(sql, whereStart));
    }

    private static GeneratedQuery generateReduced(Rnd rnd, FuzzTable t, FuzzTable u, BindContext ctx, boolean injectFaultFn) {
        final boolean isLeft = rnd.nextBoolean();
        // the side the join NULL-extends: b for a LEFT JOIN, a for a RIGHT JOIN
        final FuzzTable nullable = isLeft ? u : t;
        final FuzzTable preserved = isLeft ? t : u;
        final String nullableAlias = isLeft ? "b" : "a";
        final String preservedAlias = isLeft ? "a" : "b";
        final boolean isNumericTextKey = rnd.nextInt(4) == 0;
        final ObjList<ExpressionGenerator> sides = new ObjList<>();
        sides.add(new ExpressionGenerator(rnd, t.getColumns(), "a", 2));
        sides.add(new ExpressionGenerator(rnd, u.getColumns(), "b", 2));
        final StringSink sql = new StringSink();
        appendProjection(sql, rnd, sides, ctx);
        sql.put(" FROM ").put(FuzzNames.table(rnd, t.getName())).put(" a");
        sql.put(isLeft ? " LEFT JOIN " : " RIGHT JOIN ").put(FuzzNames.table(rnd, u.getName())).put(" b");
        final String textKey = rnd.nextBoolean() ? "vk" : "sym";
        appendKeys(sql, rnd, "a", "b", isNumericTextKey ? textKey : KEYS[rnd.nextInt(KEYS.length)]);
        final int whereStart = sql.length();
        sql.put(" WHERE ");
        if (injectFaultFn) {
            sql.put(TestFaultFunctionFactory.CALL).put(" AND ");
        }
        if (isNumericTextKey) {
            sql.put(preservedAlias).put('.').put(FuzzNames.column(rnd, textKey)).put(" NOT LIKE 's%' AND ");
            appendTextVsTimestamp(sql, rnd, nullable, nullableAlias, textKey);
            return new GeneratedQuery(sql.toString(), true).withFencedSql(fence(sql, whereStart));
        }
        if (rnd.nextBoolean()) {
            sql.put(new PredicateGenerator(rnd, 1).generate(preserved.getColumns(), preservedAlias, ctx)).put(" AND ");
        }
        final String textColumn = pickTextColumn(rnd, nullable);
        if (textColumn != null && rnd.nextBoolean()) {
            appendTextVsTimestamp(sql, rnd, nullable, nullableAlias, textColumn);
        } else {
            sql.put(new PredicateGenerator(rnd, 1).generate(nullable.getColumns(), nullableAlias, ctx));
        }
        return new GeneratedQuery(sql.toString(), true).withFencedSql(fence(sql, whereStart));
    }

    private static int indexOf(String key) {
        for (int i = 0; i < KEYS.length; i++) {
            if (KEYS[i].equals(key)) {
                return i;
            }
        }
        throw new AssertionError(key);
    }

    private static FuzzTable pickOther(Rnd rnd, ObjList<FuzzTable> tables, FuzzTable t) {
        FuzzTable other = tables.getQuick(rnd.nextInt(tables.size()));
        if (other == t) {
            other = tables.getQuick((tables.indexOf(t) + 1) % tables.size());
        }
        return other;
    }

    // A text column of the table, the key columns sym and vk included; null when it has none.
    private static String pickTextColumn(Rnd rnd, FuzzTable table) {
        final ObjList<FuzzColumn> columns = table.getColumns();
        int count = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i).getType().getKind() == ColumnKind.STRING_LIKE) {
                count++;
            }
        }
        if (count == 0) {
            return null;
        }
        int pick = rnd.nextInt(count);
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i).getType().getKind() == ColumnKind.STRING_LIKE && pick-- == 0) {
                return columns.getQuick(i).getName();
            }
        }
        throw new AssertionError();
    }
}

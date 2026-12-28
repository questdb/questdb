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

import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.fuzz.FuzzSource;
import io.questdb.test.griffin.fuzz.FuzzTable;
import io.questdb.test.griffin.fuzz.GeneratedQuery;
import io.questdb.test.griffin.fuzz.PredicateGenerator;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.expr.ComparisonExpr;
import io.questdb.test.griffin.fuzz.expr.ExpressionGenerator;
import io.questdb.test.griffin.fuzz.expr.FuzzExpr;
import io.questdb.test.griffin.fuzz.types.ColumnKind;

/**
 * {@code SELECT [DISTINCT] keyExpr [, keyExpr2], aggExpr FROM t [WHERE p]
 * [GROUP BY ...] [HAVING c] [ORDER BY ...] [LIMIT N]}.
 * <p>
 * Key slots are {@link FuzzExpr}s of a groupable kind; the aggregate
 * operates on an expression of a kind compatible with the chosen
 * aggregate (numeric for sum/avg, any-non-array for count/first/last/
 * min/max/count_distinct/approx_count_distinct/mode). An explicit
 * {@code GROUP BY} clause is emitted on roughly half the queries and
 * either references projection aliases or re-emits the expression,
 * which exercises different parser paths.
 * <p>
 * A third of the queries filter their groups with {@code HAVING}, in one of three forms: an
 * aggregate that only HAVING reads, the select list's aggregate by alias or re-emitted, and a key
 * by alias or re-emitted next to an aggregate. A BOOLEAN key, which is never NULL, is the condition
 * itself, also under NOT and as the condition of a CASE, and a re-emitted one may spell {@code <>}
 * as {@code !=}. Each carries a reference query that reads the same grouping as a derived table and
 * filters it with {@code WHERE}.
 * <p>
 * A third of the ORDER BY clauses of a keyed query without HAVING sort by values that the select list
 * does not hold: an expression over a key, then {@code count()}. A DISTINCT query that re-emits a GROUP BY
 * key does not: DISTINCT accepts {@code count()} only when the select list holds every key, and the bind
 * form gives the re-emitted key other bind variables.
 */
public final class GroupByClause {

    // The GROUP BY key-kind option list, biased towards the keys real workloads
    // use. The null at index 5 is the identifier slot: pickGroupableKind
    // fills it from ExpressionGenerator.pickIdentifierKind only when the index
    // draw lands there, so the picker's column scans and its rnd draw cost
    // nothing on the six draws in seven that discard it.
    private static final ColumnKind[] GROUPABLE_KINDS = {
            ColumnKind.STRING_LIKE, ColumnKind.NUMERIC, ColumnKind.TEMPORAL,
            ColumnKind.BOOLEAN, ColumnKind.CHAR, null /* identifier */,
            ColumnKind.DECIMAL
    };

    private static final String[] COMPARISON_OPERATORS = {"=", "<>", ">"};
    private static final int HAVING_AGGREGATE = 1;
    private static final int HAVING_COUNT = 0;
    // The fuzz tables hold up to 150 rows, so these sizes leave groups on both sides of the test.
    private static final int[] HAVING_COUNTS = {0, 1, 2, 3, 5, 10, 25};
    private static final String[] HAVING_COUNT_OPERATORS = {" > ", " < ", " = "};
    private static final int HAVING_KEY = 2;

    private GroupByClause() {
    }

    public static GeneratedQuery generate(Rnd rnd, FuzzSource source, BindContext ctx, boolean injectFaultFn) {
        FuzzTable table = source.getTable();
        boolean useAlias = rnd.nextBoolean();
        String alias = useAlias ? "t0" : null;
        String qualifier = alias;

        ExpressionGenerator exprGen = new ExpressionGenerator(rnd, table.getColumns(), qualifier, 2);

        // Build the list of key expressions and one aggregate.
        ObjList<FuzzExpr> keys = new ObjList<>();
        if (rnd.nextBoolean()) {
            int nKeys = 1 + rnd.nextInt(2);
            for (int i = 0; i < nKeys; i++) {
                keys.add(rnd.nextInt(3) == 0 ? generateComparison(rnd, exprGen) : exprGen.generateOfKind(pickGroupableKind(rnd, exprGen)));
            }
        }
        Aggregate agg = pickAggregate(rnd, exprGen);

        final boolean isDistinct = rnd.nextInt(4) == 0;
        final String select = isDistinct ? "SELECT DISTINCT " : "SELECT ";
        StringSink sql = new StringSink();
        sql.put(source.getPrefixSql());
        sql.put(select);
        final int selectListLo = sql.length();
        final ObjList<String> keySqls = new ObjList<>();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final int keyLo = sql.length();
            keys.getQuick(i).appendSql(sql, ctx);
            keySqls.add(sql.subSequence(keyLo, sql.length()).toString());
            sql.put(" AS e").put(i);
            sql.put(", ");
        }
        agg.appendSql(sql, ctx);
        sql.put(" AS a0");
        final int selectListHi = sql.length();

        sql.put(" FROM ").put(source.getFromSqlWithGarble(rnd));
        if (useAlias) {
            sql.put(' ').put(alias);
        }

        PredicateGenerator.appendWhere(sql, rnd, table.getColumns(), qualifier, 2, ctx, injectFaultFn);

        // Explicit GROUP BY for roughly half of the queries. Each key can
        // be written as the projection alias, the re-emitted expression,
        // or a 1-based positional index, so all three grammar paths get
        // exercised.
        boolean isKeyReemitted = false;
        if (keys.size() > 0 && rnd.nextBoolean()) {
            sql.put(" GROUP BY ");
            StringSink keySink = new StringSink();
            for (int i = 0, n = keys.size(); i < n; i++) {
                if (i > 0) {
                    sql.put(", ");
                }
                int mode = rnd.nextInt(3);
                if (mode == 2) {
                    // Set before the literal check below, whose outcome differs between the two forms.
                    isKeyReemitted = true;
                    keySink.clear();
                    keys.getQuick(i).appendSql(keySink, ctx);
                    // SqlOptimiser interprets a bare integer literal in GROUP BY
                    // as a 1-based positional reference into the select list.
                    // The bind variant rewrites the same literal as :bN::INT,
                    // which is a function call rather than a CONSTANT and so
                    // never triggers positional lookup. Fall back to the alias
                    // mode so the literal and bind forms agree on grouping.
                    if (isBareIntegerLiteral(keySink)) {
                        mode = 0;
                    } else {
                        sql.put(keySink);
                        continue;
                    }
                }
                if (mode == 0) {
                    sql.put('e').put(i);
                } else {
                    // positional: keys occupy positions 1..n; aggregate is n+1.
                    sql.put(i + 1);
                }
            }
        }

        final StringSink reference = rnd.nextInt(3) == 0 ? new StringSink() : null;
        if (reference != null) {
            // which groups an order-dependent aggregate over an unordered source keeps changes between runs
            final boolean isAggregateStable = !agg.isOrderDependent() || source.isOrderStable();
            appendHaving(sql, reference, rnd, ctx, keys, keySqls, agg, isAggregateStable, source.getPrefixSql() + select, selectListLo, selectListHi);
        }
        final int tailLo = sql.length();

        // ORDER BY over the aggregate result set. Every projection slot
        // (keys and aggregate) has a stable alias, so we just pick from
        // {e0..eN-1, a0} and attach ASC/DESC. The reference query of a HAVING
        // orders a derived table, which holds no other value.
        if (rnd.nextBoolean()) {
            if (reference == null && keys.size() > 0 && !(isDistinct && isKeyReemitted) && rnd.nextInt(3) == 0) {
                appendUnselectedOrderBy(sql, rnd, keys, keySqls);
            } else {
                appendOrderBy(sql, rnd, keys.size());
            }
        }

        // LIMIT over a parallel GROUP BY can pick a different valid subset on
        // each run when ORDER BY does not fully disambiguate; emit it half the
        // time and tag the query so the runner can choose the right oracle.
        boolean hasLimit = rnd.nextBoolean();
        if (hasLimit) {
            sql.put(" LIMIT ").put(1 + rnd.nextInt(50));
        }
        // first/last over a hash-grouped CTE/subquery is undefined: the inner
        // iterates a hash map, so which row counts as "first" can change
        // between runs and across JIT modes.
        boolean deterministic = !hasLimit && (!agg.isOrderDependent() || source.isOrderStable());
        final GeneratedQuery query = new GeneratedQuery(sql.toString(), deterministic);
        if (reference == null) {
            return query;
        }
        reference.put(sql, tailLo, sql.length());
        return query.withReference(reference.toString());
    }

    /**
     * Draws the kind of one GROUP BY key slot. Everything except ARRAY is
     * groupable; the option list biases towards the keys real workloads use.
     * <p>
     * The identifier slot asks {@code exprGen} which of UUID, IPv4 and LONG256
     * the table carries instead of drawing one of the three blind, so the slot
     * lands on a real column as often as it did while the three shared a kind.
     * A blind draw picks a kind the table has no column of most of the time,
     * and the generator fills such a slot with a literal constant -- and
     * {@code GROUP BY <constant>} buckets the whole table into one row.
     * {@link #GROUPABLE_KINDS} carries a {@code null} in that slot and this
     * method resolves it only when the index draw wins it, which keeps the draw
     * distribution unchanged and spares the six calls in seven that discard the
     * identifier both column scans and an {@code rnd} draw.
     * <p>
     * Public rather than private so that
     * {@code FilterShapeCoverageTest#testIdentifierKeySlotDrawFollowsTheTable}
     * drives THIS picker rather than re-deriving what it does. A pin that
     * called {@link ExpressionGenerator#pickIdentifierKind} on its own stayed
     * green when the identifier slot of {@link #GROUPABLE_KINDS} went back to
     * {@link ColumnKind#randomIdentifier} -- which orphans the table-aware
     * picker and restores the whole defect. That pin sits in the enclosing
     * package, so package-private access would not reach it.
     */
    public static ColumnKind pickGroupableKind(Rnd rnd, ExpressionGenerator exprGen) {
        ColumnKind kind = GROUPABLE_KINDS[rnd.nextInt(GROUPABLE_KINDS.length)];
        return kind != null ? kind : exprGen.pickIdentifierKind();
    }

    /**
     * Appends a test of {@code count()} to {@code sql} and the same test of {@code h0}, the column that holds it in the
     * derived table, to {@code reference}.
     */
    static void appendCountTest(StringSink sql, StringSink reference, Rnd rnd) {
        final String operator = HAVING_COUNT_OPERATORS[rnd.nextInt(HAVING_COUNT_OPERATORS.length)];
        final int count = HAVING_COUNTS[rnd.nextInt(HAVING_COUNTS.length)];
        sql.put("count()").put(operator).put(count);
        reference.put("h0").put(operator).put(count);
    }

    /**
     * Appends a HAVING clause to {@code sql}, which holds the query up to its GROUP BY, and writes
     * the reference into {@code reference}: the same select list and FROM, WHERE and GROUP BY in a
     * derived table, which an outer WHERE filters on the derived table's columns. The derived
     * table adds {@code count() AS h0} when the condition reads count(). The caller appends the
     * query's ORDER BY and LIMIT to both.
     */
    private static void appendHaving(
            StringSink sql,
            StringSink reference,
            Rnd rnd,
            BindContext ctx,
            ObjList<FuzzExpr> keys,
            ObjList<String> keySqls,
            Aggregate agg,
            boolean isAggregateStable,
            String referenceLo,
            int selectListLo,
            int selectListHi
    ) {
        final int keyCount = keys.size();
        // half of the conditions over a keyed grouping read a key, which has the most spellings
        final int drawnForm = Math.min(rnd.nextInt(keyCount > 0 ? 4 : 2), HAVING_KEY);
        final int form = drawnForm == HAVING_AGGREGATE && !isAggregateStable ? HAVING_COUNT : drawnForm;
        final int fromLo = sql.length();
        reference.put(referenceLo);
        for (int i = 0; i < keyCount; i++) {
            reference.put('e').put(i).put(", ");
        }
        reference.put("a0 FROM (SELECT ").put(sql, selectListLo, selectListHi);
        if (form != HAVING_AGGREGATE) {
            reference.put(", count() AS h0");
        }
        reference.put(sql, selectListHi, fromLo).put(") WHERE ");
        sql.put(" HAVING ");
        switch (form) {
            case HAVING_COUNT -> appendCountTest(sql, reference, rnd);
            case HAVING_AGGREGATE -> {
                // mode() reads as a BOOLEAN, which the condition tests; any other aggregate is
                // tested for NULL
                final boolean isNegated = rnd.nextBoolean();
                final String lo = agg.isNullCheck ? (isNegated ? "NOT (" : "(") : "";
                final String hi = agg.isNullCheck ? ")" : (isNegated ? " IS NULL" : " IS NOT NULL");
                sql.put(lo);
                if (rnd.nextBoolean()) {
                    sql.put("a0");
                } else {
                    agg.appendSql(sql, ctx);
                }
                sql.put(hi);
                reference.put(lo).put("a0").put(hi);
            }
            case HAVING_KEY -> {
                int key = rnd.nextInt(keyCount);
                for (int i = 0; i < keyCount; i++) {
                    if (keys.getQuick(i).getKind() == ColumnKind.BOOLEAN) {
                        key = i;
                    }
                }
                final boolean isCondition = keys.getQuick(key).getKind() == ColumnKind.BOOLEAN;
                final boolean isCase = isCondition && rnd.nextInt(3) == 0;
                final boolean isNegated = rnd.nextBoolean();
                final String lo = (isCase ? "CASE WHEN " : "") + (isCondition && isNegated ? "NOT " : "");
                final String hi = isCondition ? "" : (isNegated ? " IS NULL" : " IS NOT NULL");
                final String operator = isCase ? " THEN " : rnd.nextBoolean() ? " AND " : " OR ";
                sql.put(lo);
                if (rnd.nextBoolean()) {
                    sql.put('e').put(key);
                } else {
                    // the text of the select list, whose bind variables a second appendSql() would not repeat
                    final String keySql = keySqls.getQuick(key);
                    sql.put('(').put(rnd.nextBoolean() ? keySql.replace(" <> ", " != ") : keySql).put(')');
                }
                sql.put(hi).put(operator);
                reference.put(lo).put('e').put(key).put(hi).put(operator);
                appendCountTest(sql, reference, rnd);
                if (isCase) {
                    sql.put(" ELSE ");
                    reference.put(" ELSE ");
                    appendCountTest(sql, reference, rnd);
                    sql.put(" END");
                    reference.put(" END");
                }
            }
        }
    }

    private static void appendOrderBy(StringSink sink, Rnd rnd, int numKeys) {
        int total = numKeys + 1; // eN keys + a0
        int picks = 1 + rnd.nextInt(Math.min(2, total));
        sink.put(" ORDER BY ");
        for (int i = 0; i < picks; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            int idx = rnd.nextInt(total);
            // ORDER BY can name the alias or use a 1-based position.
            if (rnd.nextBoolean()) {
                sink.put(idx + 1);
            } else if (idx < numKeys) {
                sink.put('e').put(idx);
            } else {
                sink.put("a0");
            }
            if (rnd.nextBoolean()) {
                sink.put(rnd.nextBoolean() ? " ASC" : " DESC");
            }
            SimpleClause.appendNullsPlacement(sink, rnd);
        }
    }

    /**
     * Appends an ORDER BY that sorts by an expression over a key and by {@code count()}, which the select list does not
     * hold, then by the selected aggregate; half of them repeat the expression at the end.
     */
    private static void appendUnselectedOrderBy(StringSink sink, Rnd rnd, ObjList<FuzzExpr> keys, ObjList<String> keySqls) {
        final int key = rnd.nextInt(keys.size());
        // the text of the select list, whose bind variables a second appendSql() would not repeat
        final String expression = keys.getQuick(key).getKind() == ColumnKind.BOOLEAN
                ? "NOT (" + keySqls.getQuick(key) + ")"
                : "(" + keySqls.getQuick(key) + ") IS NULL";
        sink.put(" ORDER BY ").put(expression).put(rnd.nextBoolean() ? " DESC" : "");
        sink.put(", count()").put(rnd.nextBoolean() ? " DESC" : "");
        SimpleClause.appendNullsPlacement(sink, rnd);
        sink.put(", a0");
        if (rnd.nextBoolean()) {
            sink.put(", ").put(expression);
        }
    }

    /**
     * A comparison of numbers as a BOOLEAN key: the binder rewrites one under NOT, so a HAVING that repeats the key
     * under NOT matches it only when the key stays whole.
     */
    private static FuzzExpr generateComparison(Rnd rnd, ExpressionGenerator exprGen) {
        return new ComparisonExpr(
                exprGen.generateOfKind(ColumnKind.NUMERIC),
                COMPARISON_OPERATORS[rnd.nextInt(COMPARISON_OPERATORS.length)],
                exprGen.generateOfKind(ColumnKind.NUMERIC)
        );
    }

    private static boolean isBareIntegerLiteral(CharSequence s) {
        int n = s.length();
        if (n == 0) {
            return false;
        }
        int i = s.charAt(0) == '-' ? 1 : 0;
        if (i == n) {
            return false;
        }
        for (; i < n; i++) {
            char c = s.charAt(i);
            if ((c < '0' || c > '9') && c != '_') {
                return false;
            }
        }
        return true;
    }

    private static Aggregate pickAggregate(Rnd rnd, ExpressionGenerator gen) {
        int pick = rnd.nextInt(8);
        return switch (pick) {
            case 0 -> Aggregate.noArg("count").addingOne(rnd.nextInt(4) == 0);
            case 1 -> Aggregate.withArg("count", gen.generateAnyKind()).addingOne(rnd.nextInt(4) == 0);
            case 2 -> Aggregate.withArg(rnd.nextBoolean() ? "sum" : "avg",
                    gen.generateOfKind(ColumnKind.NUMERIC)).addingOne(rnd.nextInt(4) == 0);
            case 3 -> Aggregate.withArg(rnd.nextBoolean() ? "min" : "max", gen.generateAnyKind());
            case 4 -> Aggregate.withArg(rnd.nextBoolean() ? "first" : "last", gen.generateAnyKind());
            case 5 -> Aggregate.withArg("count_distinct", gen.generateAnyKind());
            case 6 -> Aggregate.withArg("approx_count_distinct", gen.generateAnyKind());
            // mode() picks among equally frequent values by hash order, which differs between serial
            // and parallel runs, so the query reads only whether the mode is NULL. A guarded argument
            // is NULL wherever its guard is false, which leaves groups whose values are all NULL in
            // some page frames or in all of them.
            default -> rnd.nextBoolean()
                    ? Aggregate.modeIsNull(gen.generateAnyKind(), null)
                    : Aggregate.modeIsNull(gen.generateAnyKind(), gen.generateOfKind(ColumnKind.BOOLEAN));
        };
    }

    private static final class Aggregate {
        private final FuzzExpr arg;
        // When set, the argument becomes CASE WHEN guard THEN arg END.
        private final FuzzExpr guard;
        private final boolean isNullCheck;
        private final String name;
        // When set, the select list computes the aggregate plus one.
        private boolean isOneAdded;

        private Aggregate(String name, FuzzExpr arg, FuzzExpr guard, boolean isNullCheck) {
            this.name = name;
            this.arg = arg;
            this.guard = guard;
            this.isNullCheck = isNullCheck;
        }

        static Aggregate modeIsNull(FuzzExpr arg, FuzzExpr guard) {
            return new Aggregate("mode", arg, guard, true);
        }

        static Aggregate noArg(String name) {
            return new Aggregate(name, null, null, false);
        }

        static Aggregate withArg(String name, FuzzExpr arg) {
            return new Aggregate(name, arg, null, false);
        }

        Aggregate addingOne(boolean isOneAdded) {
            this.isOneAdded = isOneAdded;
            return this;
        }

        void appendSql(StringSink sink, BindContext ctx) {
            sink.put(name).put('(');
            if (guard != null) {
                sink.put("CASE WHEN ");
                guard.appendSql(sink, ctx);
                sink.put(" THEN ");
            }
            if (arg != null) {
                arg.appendSql(sink, ctx);
            }
            if (guard != null) {
                sink.put(" END");
            }
            sink.put(')');
            if (isOneAdded) {
                sink.put(" + 1");
            }
            if (isNullCheck) {
                sink.put(" IS NULL");
            }
        }

        boolean isOrderDependent() {
            return "first".equals(name) || "last".equals(name);
        }
    }
}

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
import io.questdb.test.griffin.fuzz.FuzzColumn;
import io.questdb.test.griffin.fuzz.FuzzSource;
import io.questdb.test.griffin.fuzz.FuzzTable;
import io.questdb.test.griffin.fuzz.GeneratedQuery;
import io.questdb.test.griffin.fuzz.PredicateGenerator;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.expr.ColumnRefExpr;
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
 * min/max/count_distinct/approx_count_distinct, array for first/last and
 * their _not_null forms as well, boolean, numeric, text or any-non-array
 * for mode (including guarded IS NULL checks), text for string_distinct_agg
 * and string_agg, numeric for the exact percentiles, array_agg, sparkline
 * and the statistical families, the absolute value of a numeric one for the
 * histograms of approx_median and approx_percentile, array for array_elem_max
 * and array_elem_min). An explicit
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

    private static final String[] ARG_EXTREMES = {"arg_max", "arg_min"};
    private static final String[] ARG_VALUE_TYPES = {"DOUBLE", "LONG", "VARCHAR"};
    private static final String[] BIT_AGGREGATES = {"bit_and", "bit_or", "bit_xor"};
    private static final String[] BOOL_AGGREGATES = {"bool_and", "bool_or"};
    private static final String[] COMPARISON_OPERATORS = {"=", "<>", ">"};
    private static final String[] CONVERTED_TYPES = {"BYTE", "SHORT", "INT", "FLOAT"};
    private static final String[] CONVERTING_AGGREGATES = {"sum", "avg", "min", "max", "count"};
    private static final String[] FLOATING_AGGREGATES = {"ksum", "nsum", "geomean"};
    private static final int HAVING_AGGREGATE = 1;
    private static final int HAVING_COUNT = 0;
    // The fuzz tables hold up to 150 rows, so these sizes leave groups on both sides of the test.
    private static final int[] HAVING_COUNTS = {0, 1, 2, 3, 5, 10, 25};
    private static final String[] HAVING_COUNT_OPERATORS = {" > ", " < ", " = "};
    private static final int HAVING_KEY = 2;
    private static final String[] INTEGER_TYPES = {"BYTE", "SHORT", "INT", "LONG"};
    // The kinds mode() reads: BOOLEAN, LONG and DOUBLE, which the narrower
    // numbers widen to, and the text types.
    private static final ColumnKind[] MODE_KINDS = {
            ColumnKind.BOOLEAN, ColumnKind.NUMERIC, ColumnKind.STRING_LIKE
    };
    private static final String[] MOMENT_AGGREGATES = {
            "stddev", "stddev_pop", "stddev_samp", "variance", "var_pop", "var_samp",
            "skewness", "skewness_pop", "skewness_samp", "kurtosis", "kurtosis_pop", "kurtosis_samp"
    };
    private static final String[] NOT_NULL_AGGREGATES = {"first_not_null", "last_not_null"};
    // The families that take a value by its row's place, over arrays.
    private static final String[] ORDERED_AGGREGATES = {"first", "last", "first_not_null", "last_not_null"};
    private static final String[] PAIR_AGGREGATES = {
            "covar_pop", "covar_samp", "corr", "regr_slope", "regr_intercept", "regr_r2",
            "weighted_avg", "weighted_stddev", "weighted_stddev_rel", "weighted_stddev_freq", "vwap"
    };
    // The aggregates of the elements of arrays at each position whose results are exact: legacy's parallel merge of the
    // Kahan sums of array_elem_avg() and array_elem_sum() follows the order its workers finish in.
    private static final String[] SEQUENCE_ARRAY_AGGREGATES = {"array_elem_max", "array_elem_min"};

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
        Aggregate agg = pickAggregate(rnd, exprGen, table.getColumns(), qualifier);

        final String select = rnd.nextInt(4) == 0 ? "SELECT DISTINCT " : "SELECT ";
        StringSink sql = new StringSink();
        sql.put(source.getPrefixSql());
        sql.put(select);
        final int selectListLo = sql.length();
        final ObjList<String> keySqls = new ObjList<>();
        boolean hasGroupingKey = false;
        for (int i = 0, n = keys.size(); i < n; i++) {
            final int keyLo = sql.length();
            final FuzzExpr key = keys.getQuick(i);
            hasGroupingKey |= !key.isConstant();
            key.appendSql(sql, ctx);
            keySqls.add(sql.subSequence(keyLo, sql.length()).toString());
            sql.put(" AS e").put(i);
            sql.put(", ");
        }
        final int aggregateStart = sql.length();
        agg.appendSql(sql, ctx);
        sql.put(" AS a0");
        final int selectListHi = sql.length();

        sql.put(" FROM ").put(source.getFromSqlWithGarble(rnd));
        if (useAlias) {
            sql.put(' ').put(alias);
        }

        boolean hasWhere = PredicateGenerator.appendWhere(sql, rnd, table.getColumns(), qualifier, 2, ctx, injectFaultFn);
        final int whereEnd = sql.length();

        // Explicit GROUP BY for roughly half of the queries. Each key can
        // be written as the projection alias, the re-emitted expression,
        // or a 1-based positional index, so all three grammar paths get
        // exercised.
        if (keys.size() > 0 && rnd.nextBoolean()) {
            sql.put(" GROUP BY ");
            StringSink keySink = new StringSink();
            for (int i = 0, n = keys.size(); i < n; i++) {
                if (i > 0) {
                    sql.put(", ");
                }
                int mode = rnd.nextInt(3);
                if (mode == 2) {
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
        // {e0..eN-1, a0} and attach ASC/DESC.
        if (rnd.nextBoolean()) {
            appendOrderBy(sql, rnd, keys.size());
        }

        // LIMIT over a parallel GROUP BY can pick a different valid subset on
        // each run when ORDER BY does not fully disambiguate; emit it half the
        // time and tag the query so the runner can choose the right oracle.
        boolean hasLimit = rnd.nextBoolean();
        if (hasLimit) {
            sql.put(" LIMIT ").put(1 + rnd.nextInt(50));
        }
        // The planner folds constant grouping expressions into the projection. With one physical group, a
        // filter may read each index key in turn on either storage layout, changing the aggregate's input order.
        boolean isIndexOrdered = !hasGroupingKey && agg.followsInputOrder() && source.canFilterByIndex(hasWhere);
        boolean deterministic = !hasLimit && !agg.hasTies() && (!agg.isOrderDependent() || source.isOrderStable()) && !isIndexOrdered;
        GeneratedQuery query = new GeneratedQuery(sql.toString(), deterministic);
        if (reference != null) {
            reference.put(sql, tailLo, sql.length());
            query = query.withReference(reference.toString());
        }
        final boolean covariance = deterministic && (agg.name.equals("covar_pop") || agg.name.equals("covar_samp"));
        final GeneratedQuery.ScalarCheck scalarCheck = keys.size() == 0 ? switch (agg.name) {
            case "regr_slope" -> GeneratedQuery.ScalarCheck.SLOPE;
            case "percentile_disc" -> GeneratedQuery.ScalarCheck.DISCRETE_PERCENTILE;
            default -> null;
        } : null;
        if (!injectFaultFn && reference == null && (covariance || scalarCheck != null || agg.name.startsWith("skewness"))) {
            // Project the same keys and filtered rows before grouping. The operands are generated column references.
            final StringSink pairs = new StringSink();
            pairs.put(source.getPrefixSql()).put("SELECT ").put(sql, selectListLo, aggregateStart);
            for (int i = 0; i < agg.args.size(); i++) {
                if (i > 0) {
                    pairs.put(", ");
                }
                pairs.put("cast(");
                agg.args.getQuick(i).appendSql(pairs, null);
                pairs.put(" as double) AS operand").put(i);
            }
            if (scalarCheck == GeneratedQuery.ScalarCheck.DISCRETE_PERCENTILE) {
                pairs.put(", cast(").put(agg.constants).put(" as double) AS operand1");
            }
            pairs.put(sql, selectListHi, whereEnd);
            return query.withMomentInputs(new GeneratedQuery.MomentInputs(pairs.toString(), scalarCheck == null ? agg.args.size() : 2, scalarCheck));
        }
        return query;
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

    /**
     * Draws the aggregate of a query: its arguments from {@code gen}, and those of the statistical families from the
     * {@code columns} of their kind. Legacy's parallel plan merges partial moments in the order its workers finish,
     * while the batch engine adds every row in order, as legacy's serial plan does, and the two differ by the condition
     * number of the moment: over a computed value with a large offset, past any tolerance of the engine comparison,
     * and over a constant, whose merged moments legacy's merge does not keep at zero.
     */
    private static Aggregate pickAggregate(Rnd rnd, ExpressionGenerator gen, ObjList<FuzzColumn> columns, String qualifier) {
        int pick = rnd.nextInt(22);
        return switch (pick) {
            case 0 -> Aggregate.noArg("count").addingOne(rnd.nextInt(4) == 0);
            case 1 -> Aggregate.withArg("count", gen.generateAnyKind()).addingOne(rnd.nextInt(4) == 0);
            // sum() and avg() over a DECIMAL and sum() over a LONG256 run on the kernels of those types
            case 2 -> {
                final boolean isSum = rnd.nextBoolean();
                final ColumnKind kind = switch (rnd.nextInt(4)) {
                    case 0 -> ColumnKind.DECIMAL;
                    case 1 -> isSum ? ColumnKind.LONG256 : ColumnKind.NUMERIC;
                    default -> ColumnKind.NUMERIC;
                };
                yield Aggregate.withArg(isSum ? "sum" : "avg", gen.generateOfKind(kind))
                        .addingOne(kind == ColumnKind.NUMERIC && rnd.nextInt(4) == 0);
            }
            case 3 -> Aggregate.withArg(rnd.nextBoolean() ? "min" : "max", gen.generateAnyKind());
            case 4 -> Aggregate.withArg(rnd.nextBoolean() ? "first" : "last", gen.generateAnyKind());
            case 5 -> Aggregate.withArg("count_distinct", gen.generateAnyKind());
            case 6 -> Aggregate.withArg("approx_count_distinct", gen.generateAnyKind());
            // the floating families with their own summation orders
            case 7 ->
                    Aggregate.withArg(FLOATING_AGGREGATES[rnd.nextInt(FLOATING_AGGREGATES.length)], gen.generateOfKind(ColumnKind.NUMERIC));
            // the bitwise families read an integer of each width
            case 8 ->
                    Aggregate.withCast(BIT_AGGREGATES[rnd.nextInt(BIT_AGGREGATES.length)], gen.generateOfKind(ColumnKind.NUMERIC),
                            INTEGER_TYPES[rnd.nextInt(INTEGER_TYPES.length)]);
            case 9 ->
                    Aggregate.withArg(NOT_NULL_AGGREGATES[rnd.nextInt(NOT_NULL_AGGREGATES.length)], gen.generateAnyKind());
            // the value is a function of the key, so that rows whose keys tie give the same value, whichever of them the
            // order of legacy's parallel merge keeps
            case 10 ->
                    Aggregate.withKeyedValue(ARG_EXTREMES[rnd.nextInt(ARG_EXTREMES.length)], gen.generateOfKind(ColumnKind.NUMERIC),
                            ARG_VALUE_TYPES[rnd.nextInt(ARG_VALUE_TYPES.length)]);
            case 11 ->
                    Aggregate.withArg(BOOL_AGGREGATES[rnd.nextInt(BOOL_AGGREGATES.length)], gen.generateOfKind(ColumnKind.BOOLEAN));
            case 12 -> Aggregate.withArg("mode", gen.generateOfKind(MODE_KINDS[rnd.nextInt(MODE_KINDS.length)]));
            case 13 ->
                    Aggregate.withConstants(rnd.nextBoolean() ? "string_distinct_agg" : "string_agg", gen.generateOfKind(ColumnKind.STRING_LIKE),
                            rnd.nextBoolean() ? "','" : "'|'");
            // one percentile: legacy's parallel merge picks -0.0 or 0.0 by the order its workers finish in, which only the
            // floating-point tolerance of a DOUBLE result absorbs
            case 14 ->
                    Aggregate.withConstants(rnd.nextBoolean() ? "percentile_cont" : "percentile_disc", gen.generateOfKind(ColumnKind.NUMERIC),
                            rnd.nextBoolean() ? "0.5" : "0.25");
            case 15 ->
                    Aggregate.withArg(rnd.nextBoolean() ? "array_agg" : "sparkline", gen.generateOfKind(ColumnKind.NUMERIC));
            case 16 -> Aggregate.histogram(rnd, gen.generateOfKind(ColumnKind.NUMERIC));
            // the statistical families: the moments of one value, and the families of two values or of a path
            case 17 -> {
                final FuzzExpr value = column(rnd, columns, ColumnKind.NUMERIC, qualifier);
                yield value != null ? Aggregate.withArg(MOMENT_AGGREGATES[rnd.nextInt(MOMENT_AGGREGATES.length)], value) : Aggregate.noArg("count");
            }
            case 18 -> {
                final FuzzExpr first = column(rnd, columns, ColumnKind.NUMERIC, qualifier);
                final FuzzExpr second = column(rnd, columns, ColumnKind.NUMERIC, qualifier);
                final FuzzExpr timestamp = column(rnd, columns, ColumnKind.TEMPORAL, qualifier);
                if (first == null) {
                    yield Aggregate.noArg("count");
                }
                yield timestamp != null && rnd.nextInt(PAIR_AGGREGATES.length + 1) == 0
                        ? Aggregate.withArgs("haversine_dist_deg", first, second, timestamp)
                        : Aggregate.withArgs(PAIR_AGGREGATES[rnd.nextInt(PAIR_AGGREGATES.length)], first, second);
            }
            // the elements of arrays at each position, or the array a row's place takes
            case 19 ->
                    Aggregate.withArg(rnd.nextBoolean() ? SEQUENCE_ARRAY_AGGREGATES[rnd.nextInt(SEQUENCE_ARRAY_AGGREGATES.length)]
                            : ORDERED_AGGREGATES[rnd.nextInt(ORDERED_AGGREGATES.length)], gen.generateOfKind(ColumnKind.ARRAY));
            // mode() picks among equally frequent values by hash order, which differs between serial
            // and parallel runs, so the query reads only whether the mode is NULL. A guarded argument
            // is NULL wherever its guard is false, which leaves groups whose values are all NULL in
            // some page frames or in all of them.
            case 20 -> rnd.nextBoolean()
                    ? Aggregate.modeIsNull(gen.generateAnyKind(), null)
                    : Aggregate.modeIsNull(gen.generateAnyKind(), gen.generateOfKind(ColumnKind.BOOLEAN));
            // a narrower or another argument type than the overload declares, which converts as the overload reads it
            default ->
                    Aggregate.withCast(CONVERTING_AGGREGATES[rnd.nextInt(CONVERTING_AGGREGATES.length)], gen.generateOfKind(ColumnKind.NUMERIC),
                            CONVERTED_TYPES[rnd.nextInt(CONVERTED_TYPES.length)]);
        };
    }

    /**
     * A reference to one of the {@code columns} of {@code kind}, or null when there is none.
     */
    private static FuzzExpr column(Rnd rnd, ObjList<FuzzColumn> columns, ColumnKind kind, String qualifier) {
        int count = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i).getType().getKind() == kind) {
                count++;
            }
        }
        if (count == 0) {
            return null;
        }
        int pick = rnd.nextInt(count);
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i).getType().getKind() == kind && pick-- == 0) {
                return new ColumnRefExpr(rnd, columns.getQuick(i), qualifier);
            }
        }
        throw new AssertionError("the counting pass found columns the picking pass did not");
    }

    private static final class Aggregate {
        private final ObjList<FuzzExpr> args = new ObjList<>();
        // the type the first argument is cast to, or null
        private final String cast;
        // the constant arguments after the arguments, a literal each, or null
        private final String constants;
        // When set, the argument becomes CASE WHEN guard THEN arg END.
        private final FuzzExpr guard;
        // the type a histogram reads its argument in, null for another aggregate
        private final String histogramType;
        // the argument keys the aggregate as its second argument as well
        private final boolean isKeyedValue;
        private final boolean isNullCheck;
        private final String name;
        // When set, the select list computes the aggregate plus one.
        private boolean isOneAdded;

        private Aggregate(
                String name,
                String cast,
                boolean isKeyedValue,
                String constants,
                String histogramType,
                FuzzExpr guard,
                boolean isNullCheck,
                FuzzExpr... args
        ) {
            this.name = name;
            this.cast = cast;
            this.isKeyedValue = isKeyedValue;
            this.constants = constants;
            this.histogramType = histogramType;
            this.guard = guard;
            this.isNullCheck = isNullCheck;
            for (FuzzExpr arg : args) {
                this.args.add(arg);
            }
        }

        /**
         * approx_median() or approx_percentile() at one percentile, with or without a precision, over the absolute
         * value of {@code arg} below a million, as a LONG or a DOUBLE, which a histogram records: a negative value, or
         * one beyond the reach of a DOUBLE histogram's range, fails the query.
         */
        static Aggregate histogram(Rnd rnd, FuzzExpr arg) {
            final boolean isMedian = rnd.nextBoolean();
            String constants = isMedian ? null : (rnd.nextBoolean() ? "0.5" : "0.9");
            if (rnd.nextBoolean()) {
                constants = (constants == null ? "" : constants + ", ") + rnd.nextInt(6);
            }
            return new Aggregate(isMedian ? "approx_median" : "approx_percentile", null, false, constants, rnd.nextBoolean() ? "DOUBLE" : "LONG", null, false, arg);
        }

        static Aggregate modeIsNull(FuzzExpr arg, FuzzExpr guard) {
            return new Aggregate("mode", null, false, null, null, guard, true, arg);
        }

        static Aggregate noArg(String name) {
            return new Aggregate(name, null, false, null, null, null, false);
        }

        static Aggregate withArg(String name, FuzzExpr arg) {
            return new Aggregate(name, null, false, null, null, null, false, arg);
        }

        static Aggregate withArgs(String name, FuzzExpr... args) {
            return new Aggregate(name, null, false, null, null, null, false, args);
        }

        static Aggregate withCast(String name, FuzzExpr arg, String cast) {
            return new Aggregate(name, cast, false, null, null, null, false, arg);
        }

        static Aggregate withConstants(String name, FuzzExpr arg, String constants) {
            return new Aggregate(name, null, false, constants, null, null, false, arg);
        }

        /**
         * {@code name((key)::valueType, key)}.
         */
        static Aggregate withKeyedValue(String name, FuzzExpr key, String valueType) {
            return new Aggregate(name, valueType, true, null, null, null, false, key);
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
            if (histogramType != null) {
                sink.put("(abs(");
                args.getQuick(0).appendSql(sink, ctx);
                sink.put(") % 1_000_000)::").put(histogramType);
            } else {
                for (int i = 0, n = args.size(); i < n; i++) {
                    if (i > 0) {
                        sink.put(", ");
                    }
                    if (i == 0 && cast != null) {
                        sink.put('(');
                        args.getQuick(i).appendSql(sink, ctx);
                        sink.put(")::").put(cast);
                    } else {
                        args.getQuick(i).appendSql(sink, ctx);
                    }
                }
                if (isKeyedValue) {
                    sink.put(", ");
                    args.getQuick(0).appendSql(sink, ctx);
                }
            }
            if (guard != null) {
                sink.put(" END");
            }
            if (constants != null) {
                sink.put(", ").put(constants);
            }
            sink.put(')');
            if (isOneAdded) {
                sink.put(" + 1");
            }
            if (isNullCheck) {
                sink.put(" IS NULL");
            }
        }

        /**
         * Whether the value follows the order of the input, which a scan leaves open, see
         * {@code FunctionFactory.OrderDependence.INPUT_ORDER}: the text the values join in their order, the extreme
         * that the first of tied rows gives, the path of the points. mode() breaks its ties by slot order, see
         * {@link #hasTies()}.
         */
        boolean followsInputOrder() {
            return switch (name) {
                case "arg_max", "arg_min", "haversine_dist_deg", "string_agg", "string_distinct_agg" -> true;
                default -> false;
            };
        }

        boolean hasTies() {
            return "mode".equals(name) && !isNullCheck && args.getQuick(0).getKind() != ColumnKind.BOOLEAN;
        }

        /**
         * Whether the value depends on the order of the rows: first/last and their _not_null forms take a row by its
         * place; the floating families whose summation order shows in the last bits merge the partial states of
         * legacy's workers in the order the workers finish, as do the statistical families; haversine_dist_deg()
         * follows its path in row order; string_agg(), array_agg() and sparkline() follow the order of the rows, and so
         * does the range of a histogram of DOUBLE values, which the first value places.
         */
        boolean isOrderDependent() {
            return switch (name) {
                case "first", "last", "first_not_null", "last_not_null", "ksum", "nsum", "geomean",
                     "haversine_dist_deg", "string_distinct_agg",
                     "string_agg", "array_agg", "sparkline" -> true;
                default -> "DOUBLE".equals(histogramType) || isStatistical();
            };
        }

        private boolean isStatistical() {
            for (String moment : MOMENT_AGGREGATES) {
                if (moment.equals(name)) {
                    return true;
                }
            }
            for (String pair : PAIR_AGGREGATES) {
                if (pair.equals(name)) {
                    return true;
                }
            }
            return false;
        }
    }
}

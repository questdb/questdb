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
import io.questdb.std.Chars;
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
import io.questdb.test.griffin.fuzz.expr.ColumnRefExpr;
import io.questdb.test.griffin.fuzz.expr.ExpressionGenerator;
import io.questdb.test.griffin.fuzz.types.ColumnKind;
import io.questdb.test.griffin.fuzz.types.SymbolType;

/**
 * Equi-join GROUP BY across two WAL tables: the shape that the fused parallel hash join GROUP BY
 * ({@code Async Hash Join Group By}) replaces. QueryRunner runs every query of this shape with the
 * fused plan on and off and compares the results, so the generator aims most of its queries at
 * what operator planning fuses into a hash join and sends the rest through the features
 * that must keep the ordinary plan.
 * <p>
 * Shape:
 * <pre>
 * SELECT [key AS e0[, key AS e1],] agg AS a0[, ...], count() AS aN, count(x.k) AS aN+1[, count(l.k) AS aN+2]
 * FROM input l (JOIN | LEFT JOIN | RIGHT JOIN | FULL JOIN) input r ON l.key = r.key [AND l.key2 = r.key2]
 *     [AND (one-side predicate)]
 * [WHERE conjunct [AND ...]]
 * [GROUP BY e0[, e1] | SAMPLE BY interval [FILL(...)] [ALIGN TO CALENDAR | ALIGN TO FIRST OBSERVATION]]
 * [ORDER BY ...]
 * [LIMIT N]
 * </pre>
 * The join key is one of the four shared key columns, or two of them together: the INT column
 * {@code k} and the SYMBOL column {@code sym}, which the fused plan reads through its narrow INT
 * layout, and the LONG column {@code lk} and the VARCHAR column {@code vk}, which it stages
 * through a {@link io.questdb.cairo.RecordSink} into a map, as it stages every composite key and
 * the SYMBOL-against-VARCHAR pair. The composite keys (INT and SYMBOL, LONG and VARCHAR, INT and
 * LONG) are also the only ones that put the ordinary hash join's key map on an
 * {@link io.questdb.cairo.map.OrderedMap}, with a fixed-size or a variable-size key; a single key
 * takes one of the unordered maps. A SYMBOL pair compares as an int on either route, because the
 * probe translates its key into the build's domain; only a SYMBOL against text compares as text. Grouping keys, aggregate arguments and single-side predicates
 * come from either input, so every join type sees them on the probe, on the build and on the
 * null-extended side. Each input is the table itself, a projection over it that renames some
 * columns and may filter (the fused planner resolves columns through it), a {@code LATEST ON}
 * sub-query, or a {@code LIMIT} sub-query (a barrier the fused planner must refuse).
 * <p>
 * Most queries reference only the column types and aggregates the fused plan reads. That set is
 * per input rather than global: the build's row heap copies fixed-size columns only, while the
 * probe's columns never reach it, so a STRING or VARCHAR reference joins the set of an input the
 * join type makes the probe - the master of a LEFT OUTER join, the slave of a RIGHT OUTER one.
 * An INNER join picks its build by size, which the generator cannot predict, so neither of its
 * inputs takes the wider set. The row heap restricts only the build columns that the joined record
 * reads: aggregate arguments, grouping keys and post-join filters. The build's own filters - its
 * scan's WHERE filter, which an INNER join's single-side WHERE predicate becomes, and an outer
 * join's ON predicate over the build alone - run over the build's page frames before the heap
 * copies a row, so they may read a build column of any type. Such an ON predicate keeps the
 * ordinary plan when the build table holds more rows than the probe table and the predicate
 * either reads a variable-size column of the build and does more than compare columns, constants
 * and bind variables, or passes a STRING, VARCHAR, BINARY or ARRAY value that it computes from a
 * build column to anything but a comparison. A RIGHT join takes the fused plan only when its build
 * table, the one before the join, holds no more rows than the preserved one after it, and the
 * preserved input has no filter of its own: a projection's filter, or a single-side WHERE
 * predicate that the optimiser pushes into its scan. The generator does not steer around this
 * rule, and QueryRunner compares the results either way.
 * The rest of the queries reach the features the fused planner has to turn down, each of which keeps the ordinary plan
 * in both arms of the fused axis: a constant WHERE conjunct, SAMPLE BY with FILL, a
 * {@code LIMIT} sub-query, a {@code LATEST ON} sub-query, a cross-input WHERE predicate, an ON predicate over the preserved side
 * of an outer join, columns of other types where the joined record reads them, and aggregates
 * outside the fused allowlist. A planner that accepts one of them by mistake returns different
 * rows than the ordinary plan, and the fused axis reports it.
 * <p>
 * A FULL join is never fused, as the fused planner accepts INNER, LEFT and RIGHT joins only, so
 * both arms of the fused axis run the ordinary plan for it. QueryRunner's map page axis checks it
 * instead: it reruns the query with tiny map pages, so that the ordinary hash join's key map can
 * grow while the probe stages its keys. That catches a RIGHT or FULL join that reads its
 * unmatched build rows through a map cursor it took before the map grew.
 * <p>
 * Two exact counts close every projection: {@code count()} counts the joined pairs of the group,
 * and {@code count(x.k)} counts the null-extended side's key, so a match that turns into a
 * null-extended row changes it. A FULL join null-extends both sides and counts both keys. FLOAT
 * and DOUBLE aggregates compare within the runner's floating-point tolerance, and the counts cannot absorb a dropped or duplicated pair the way
 * that tolerance can. The tolerance is relative to the result, so the generator leaves out the
 * aggregates whose result can cancel to near zero while their inputs stay large (covariance,
 * correlation, regression, skewness, kurtosis): their reduction-order noise would exceed it.
 * HashJoinGroupByAggregatesTest covers them. The fuzz integers are small, so integer sums,
 * averages, variances and weighted standard deviations stay exact or nearly so.
 */
public final class HashJoinGroupByClause {
    private static final String[] BOOLEAN_DDLS = {"BOOLEAN"};
    // count() arguments whose count class the fused plan accepts: CountInt, CountLong, CountFloat,
    // CountDouble, CountSymbol, CountIPv4, CountUuid, CountLong256, CountStr and CountVarchar,
    // each for its own argument type only. A STRING or VARCHAR column reaches this only on the
    // probe side: the joined record reads a count() argument, and the build's row heap copies
    // fixed-size columns only, so the fusable set of a build input leaves the two out. Only the
    // build's own filters may read a build column of either type.
    private static final String[] COUNT_ARGUMENT_DDLS = {
            "INT", "LONG", "FLOAT", "DOUBLE", "SYMBOL", "IPv4", "UUID", "LONG256", "STRING", "VARCHAR"
    };
    // The optimiser moves a constant conjunct into the join model's constant WHERE clause,
    // which the fused planner must refuse. Only a false one makes a planner that accepts it
    // visible, so three in four are false.
    private static final String[] CONSTANT_PREDICATES = {"1 = 0", "false", "2 < 1", "1 = 1"};
    private static final String[] CROSS_INPUT_OPS = {"<", "<=", ">", ">=", "!="};
    // Filled SAMPLE BY keeps the ordinary plan; FILL(NONE) does not fill and fuses. FILL(0)
    // needs one value per aggregate, so appendFill() spells it out.
    private static final String[] FILLS = {"FILL(NULL)", "FILL(PREV)", null, "FILL(NONE)"};
    private static final String[] FLOATING_DDLS = {"FLOAT", "DOUBLE"};
    // Fixed-size column types the build's row heap copies, so either input may carry them:
    // HashJoinGroupByMetadata.isSupportedValueType(), minus the DECIMAL widths, whose DDL carries a
    // precision and a scale and which isFusable() matches by kind instead. The fuzz tables carry
    // no GEOHASH column, so that part of the payload set has no fuzz coverage.
    private static final String[] FUSABLE_DDLS = {
            "BOOLEAN", "BYTE", "SHORT", "CHAR", "INT", "LONG", "DATE", "TIMESTAMP", "FLOAT", "DOUBLE",
            "SYMBOL", "IPv4", "UUID", "LONG256"
    };
    // Expression grouping-key kinds whose results the fused plan reads.
    private static final ColumnKind[] FUSABLE_KEY_KINDS = {ColumnKind.NUMERIC, ColumnKind.TEMPORAL, ColumnKind.BOOLEAN, ColumnKind.CHAR};
    private static final String[] INTEGER_DDLS = {"BYTE", "SHORT", "INT", "LONG"};
    private static final String INT_KEY = "k";
    // Interval widths in hours. The fuzz tables start at FuzzConfig's 2024-01-01 and span 30 to
    // 75 hours, so an interval selects anything from no row to every row of a table.
    private static final int[] INTERVAL_HOURS = {1, 3, 12, 48};
    private static final String[] JOIN_KINDS = {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"};
    private static final String LEFT_ALIAS = "l";
    private static final String LONG_KEY = "lk";
    // min() and max() arguments. The fused plan accepts every type but BOOLEAN and BYTE, which the
    // parser passes to classes registered for other argument types, so those two keep the ordinary plan.
    private static final String[] MIN_MAX_DDLS = {
            "BOOLEAN", "BYTE", "SHORT", "CHAR", "INT", "LONG", "DATE", "TIMESTAMP", "FLOAT", "DOUBLE", "IPv4"
    };
    // Variable-size types the row heap cannot copy. The probe never reaches that heap, so only
    // the probe side may carry them; on the build side the shape keeps the ordinary plan.
    private static final String[] PROBE_ONLY_DDLS = {"STRING", "VARCHAR"};
    private static final String RIGHT_ALIAS = "r";
    // The fuzz tables span 30 to 75 hours, so every interval yields several buckets.
    private static final String[] SAMPLE_BY_INTERVALS = {"1h", "6h", "1d"};
    private static final long[] SAMPLE_BY_INTERVAL_MICROS = {Micros.HOUR_MICROS, 6 * Micros.HOUR_MICROS, Micros.DAY_MICROS};
    private static final String SYMBOL_KEY = "sym";
    private static final String VARCHAR_KEY = "vk";
    private static final String[] VARIANCE_FUNCTIONS = {"stddev", "stddev_samp", "stddev_pop", "variance", "var_samp", "var_pop"};
    // The last three are the weighted stddev functions, which appendAggregate() also emits with an abs() weight.
    private static final String[] WEIGHTED_FUNCTIONS = {
            "weighted_avg", "vwap", "weighted_stddev_rel", "weighted_stddev", "weighted_stddev_freq"
    };

    private HashJoinGroupByClause() {
    }

    public static GeneratedQuery generate(
            Rnd rnd,
            FuzzTable left,
            FuzzTable right,
            BindContext ctx,
            boolean injectFaultFn,
            FuzzConfig config
    ) {
        // The draws below depend neither on ctx nor on injectFaultFn, so the bind variant
        // regenerates the same tree.
        final String joinKind = JOIN_KINDS[rnd.nextInt(JOIN_KINDS.length)];
        final boolean isRightJoin = joinKind.startsWith("RIGHT");
        final boolean isLeftJoin = joinKind.startsWith("LEFT");
        final boolean isFullJoin = joinKind.startsWith("FULL");
        // A RIGHT and a FULL join null-extend the master, so l.ts can be NULL.
        final boolean isMasterNullExtended = isRightJoin || isFullJoin;
        // One query in twenty may reference any column, which exercises the fallback for the
        // column types the fused plan does not read.
        final boolean isFusableOnly = rnd.nextInt(20) != 0;
        // The planner builds the slave of a LEFT OUTER join and the master of a RIGHT OUTER one,
        // so the other side is the probe. An INNER join picks its build by size, which this cannot
        // predict, and a FULL join never fuses, so neither of their inputs widens; a side this
        // guesses wrong only keeps the ordinary plan in both arms of the fused axis, which still
        // compares.
        final Input l = pickInput(rnd, left, isFusableOnly, isLeftJoin, ctx);
        final Input r = pickInput(rnd, right, isFusableOnly, isRightJoin, ctx);

        StringSink sql = new StringSink();
        sql.put("SELECT ");
        final int keyCount = rnd.nextBoolean() ? 0 : 1 + rnd.nextInt(2);
        boolean hasLeftKey = false;
        boolean hasRightKey = false;
        for (int i = 0; i < keyCount; i++) {
            final boolean isLeft = rnd.nextBoolean();
            hasLeftKey |= isLeft;
            hasRightKey |= !isLeft;
            appendGroupingKey(sql, rnd, isLeft ? l : r, isLeft ? LEFT_ALIAS : RIGHT_ALIAS, ctx);
            sql.put(" AS e").put(i).put(", ");
        }
        boolean hasVariance = false;
        int aggCount = 1 + rnd.nextInt(3);
        for (int i = 0; i < aggCount; i++) {
            final boolean isLeft = rnd.nextBoolean();
            hasVariance |= appendAggregate(sql, rnd, isLeft ? l : r, isLeft ? LEFT_ALIAS : RIGHT_ALIAS);
            sql.put(" AS a").put(i).put(", ");
        }
        // The row-set guards; see the class comment.
        sql.put("count() AS a").put(aggCount++);
        sql.put(", count(").put(isRightJoin ? LEFT_ALIAS : RIGHT_ALIAS).put('.')
                .put((isRightJoin ? l : r).name(INT_KEY)).put(") AS a").put(aggCount++);
        if (isFullJoin) {
            sql.put(", count(").put(LEFT_ALIAS).put('.').put(l.name(INT_KEY)).put(") AS a").put(aggCount++);
        }

        final int fromStart = sql.length();
        sql.put(" FROM ").put(l.fromSql).put(' ').put(LEFT_ALIAS);
        sql.put(' ').put(joinKind).put(' ').put(r.fromSql).put(' ').put(RIGHT_ALIAS);
        final int fromEnd = sql.length();
        // 0-11: INT key and 12-23: SYMBOL key, the two the narrow INT layout reads.
        // 24-29: LONG key, 30-35: VARCHAR key, 36-37: SYMBOL against VARCHAR, and the composite
        // keys 38-45: INT and SYMBOL, 46-50: LONG and VARCHAR and 51-55: INT and LONG, the ones
        // that stage their key into a map. The composite keys put the ordinary hash join's key map
        // on an OrderedMap, the LONG and VARCHAR pair with a variable-size key.
        final int keyPick = rnd.nextInt(56);
        sql.put(" ON ");
        if (keyPick >= 46 && keyPick < 51) {
            appendKeyEquality(sql, rnd, l.name(LONG_KEY), r.name(LONG_KEY));
            sql.put(" AND ");
            appendKeyEquality(sql, rnd, l.name(VARCHAR_KEY), r.name(VARCHAR_KEY));
        } else if (keyPick >= 51) {
            appendKeyEquality(sql, rnd, l.name(INT_KEY), r.name(INT_KEY));
            sql.put(" AND ");
            appendKeyEquality(sql, rnd, l.name(LONG_KEY), r.name(LONG_KEY));
        } else if (keyPick < 12 || keyPick >= 38) {
            appendKeyEquality(sql, rnd, l.name(INT_KEY), r.name(INT_KEY));
        } else if (keyPick < 24) {
            appendKeyEquality(sql, rnd, l.name(SYMBOL_KEY), r.name(SYMBOL_KEY));
        } else if (keyPick < 30) {
            appendKeyEquality(sql, rnd, l.name(LONG_KEY), r.name(LONG_KEY));
        } else if (keyPick < 36) {
            appendKeyEquality(sql, rnd, l.name(VARCHAR_KEY), r.name(VARCHAR_KEY));
        } else {
            // vk holds sym's texts, so the pair matches rows; it reconciles to VARCHAR and
            // both sides stage their text, which is the one shape that does not translate.
            appendKeyEquality(sql, rnd, l.name(SYMBOL_KEY), r.name(VARCHAR_KEY));
        }
        if (keyPick >= 38 && keyPick < 46) {
            sql.put(" AND ");
            appendKeyEquality(sql, rnd, l.name(SYMBOL_KEY), r.name(SYMBOL_KEY));
        }
        if (rnd.nextInt(4) == 0) {
            // An ON predicate over the build keeps the fused plan, unless the build table holds
            // more rows than the probe table and the predicate either reads a variable-size
            // column of the build and does more than compare columns, constants and bind
            // variables, or passes a STRING, VARCHAR, BINARY or ARRAY value that it computes from
            // a build column to anything but a comparison. One over the preserved side of an
            // outer join never does, so an outer join puts it on the build three times in four.
            // An INNER join moves it into the WHERE clause either way.
            final boolean isOnBuild = rnd.nextInt(4) != 0;
            // A FULL join preserves both sides, so like an INNER one it takes either.
            final boolean isLeft = isRightJoin ? isOnBuild : isLeftJoin ? !isOnBuild : rnd.nextBoolean();
            sql.put(" AND (").put(predicate(rnd, isLeft ? l : r, isLeft ? LEFT_ALIAS : RIGHT_ALIAS, ctx)).put(')');
        }

        final ObjList<String> conjuncts = new ObjList<>();
        if (rnd.nextBoolean()) {
            conjuncts.add(predicate(rnd, l, LEFT_ALIAS, ctx));
        }
        if (rnd.nextBoolean()) {
            conjuncts.add(predicate(rnd, r, RIGHT_ALIAS, ctx));
        }
        // A RIGHT or FULL join NULL-extends l, so SqlOptimiser copies a WHERE conjunct that drops the
        // NULL row of l into the scan of l. Over an indexed SYMBOL column, an equality or an IN list
        // turns that scan into an index scan, which the fused plan's build cannot walk, so it compiles
        // the build without the copy. The predicate generator rarely draws a bare column against
        // constants, so this draws one.
        if (isMasterNullExtended && rnd.nextBoolean()) {
            final String symbolPredicate = symbolPredicate(rnd, l, LEFT_ALIAS);
            if (symbolPredicate != null) {
                conjuncts.add(symbolPredicate);
            }
        }
        // An interval on a table's designated timestamp becomes an interval scan, and with one
        // on either input an INNER join without a SYMBOL key compiles both orientations and
        // builds the input with fewer interval rows on each execution.
        if (l.isTable && rnd.nextInt(4) == 0) {
            conjuncts.add(interval(rnd, LEFT_ALIAS));
        }
        if (r.isTable && rnd.nextInt(4) == 0) {
            conjuncts.add(interval(rnd, RIGHT_ALIAS));
        }
        if (rnd.nextInt(8) == 0) {
            conjuncts.add(CONSTANT_PREDICATES[rnd.nextInt(CONSTANT_PREDICATES.length)]);
        }
        if (rnd.nextInt(40) == 0) {
            // A residual over both inputs keeps the ordinary plan. The operator is never an
            // equality, which an INNER join would turn into a second join key.
            conjuncts.add(LEFT_ALIAS + ".ts " + CROSS_INPUT_OPS[rnd.nextInt(CROSS_INPUT_OPS.length)] + ' ' + RIGHT_ALIAS + ".ts");
        }
        if (injectFaultFn || conjuncts.size() > 0) {
            sql.put(" WHERE ");
            if (injectFaultFn) {
                sql.put(TestFaultFunctionFactory.CALL);
            }
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                if (i > 0 || injectFaultFn) {
                    sql.put(" AND ");
                }
                sql.put('(').put(conjuncts.getQuick(i)).put(')');
            }
        }

        // SAMPLE BY buckets on the master's designated timestamp, l.ts. The optimiser learns a
        // sub-query's designated timestamp only at code generation, so over a sub-query master
        // SAMPLE BY skips the GROUP BY rewrite, and the path without it fails with "base query
        // does not provide designated TIMESTAMP column" unless the query selects l.ts. Only a
        // table master gets a SAMPLE BY.
        final boolean sampleBy = l.isTable && rnd.nextInt(7) == 0;
        if (sampleBy) {
            // The optimiser rewrites SAMPLE BY aligned to calendar into a GROUP BY, which fuses
            // unless it fills. A RIGHT or FULL JOIN null-extends l.ts, and a filled SAMPLE BY
            // fails on a NULL designated timestamp ("SAMPLE BY designated timestamp cannot be
            // NULL"), so only INNER and LEFT joins get a FILL.
            int intervalIndex = rnd.nextInt(SAMPLE_BY_INTERVALS.length);
            final StringSink fill = new StringSink();
            if (!isMasterNullExtended && rnd.nextInt(3) == 0) {
                appendFill(fill, rnd, aggCount);
            }
            // A fill keyed on both inputs emits a row per pair of joined rows and bucket. Widen
            // the interval until the result fits; the draws above stay the same.
            if (hasLeftKey && hasRightKey && fill.length() > 0 && !Chars.equals(fill, " FILL(NONE)")) {
                while (intervalIndex < SAMPLE_BY_INTERVALS.length - 1 && config.isJoinFillTooLarge(SAMPLE_BY_INTERVAL_MICROS[intervalIndex])) {
                    intervalIndex++;
                }
            }
            sql.put(" SAMPLE BY ").put(SAMPLE_BY_INTERVALS[intervalIndex]).put(fill);
            // ALIGN TO FIRST OBSERVATION skips the rewrite and needs l.ts in order, which a
            // RIGHT or FULL JOIN does not keep ("TIMESTAMP column is required but not provided").
            final int align = rnd.nextInt(3);
            if (align == 1) {
                sql.put(" ALIGN TO CALENDAR");
            } else if (align == 2 && !isMasterNullExtended) {
                sql.put(" ALIGN TO FIRST OBSERVATION");
            }
        } else if (keyCount > 0 && rnd.nextBoolean()) {
            sql.put(" GROUP BY ");
            for (int i = 0; i < keyCount; i++) {
                if (i > 0) {
                    sql.put(", ");
                }
                // The alias or the 1-based position: the keys lead the projection.
                if (rnd.nextBoolean()) {
                    sql.put('e').put(i);
                } else {
                    sql.put(i + 1);
                }
            }
        }

        if (rnd.nextBoolean()) {
            JoinClauseSupport.appendOrderBy(sql, rnd, keyCount, aggCount);
        }
        // LIMIT without an ORDER BY over every key picks a different valid subset of groups
        // in each plan, so the runner compares row counts only for these queries.
        final boolean hasLimit = rnd.nextInt(5) == 0;
        if (hasLimit) {
            sql.put(" LIMIT ").put(1 + rnd.nextInt(20));
        }
        final GeneratedQuery query = new GeneratedQuery(sql.toString(), !hasLimit);
        if (hasVariance && joinKind.equals("JOIN") && !sampleBy && !hasLimit && !injectFaultFn) {
            // Welford's running mean can round differently when the join probes the other side.
            // Keep both aliases bound to their original inputs, including any subquery filters.
            return query.withReference(query.sql().substring(0, fromStart)
                    + " FROM " + r.fromSql + " " + RIGHT_ALIAS + " JOIN " + l.fromSql + " " + LEFT_ALIAS
                    + query.sql().substring(fromEnd));
        }
        return query;
    }

    /**
     * Emits one aggregate over {@code input}. Most draws land in the fused allowlist
     * ({@code HashJoinGroupByAggregates}); sum and avg over BYTE and min and max over BOOLEAN or
     * BYTE pass their argument to a class registered for another type, so the query keeps the
     * ordinary plan. Every table carries the INT key {@code k} and the SYMBOL key {@code sym}, so
     * the integer and count arguments always find a column. Returns true for a variance or standard deviation.
     */
    private static boolean appendAggregate(StringSink sql, Rnd rnd, Input input, String alias) {
        final int pick = rnd.nextInt(40);
        if (pick < 5) {
            sql.put("count(*)");
        } else if (pick < 13) {
            appendColumnAggregate(sql, rnd, "count(", input, alias, COUNT_ARGUMENT_DDLS, ")");
        } else if (pick < 17) {
            appendColumnAggregate(sql, rnd, rnd.nextBoolean() ? "sum(" : "avg(", input, alias, INTEGER_DDLS, "::DOUBLE)");
        } else if (pick < 21) {
            // FLOAT and DOUBLE partial sums round differently with the merge order.
            appendColumnAggregate(sql, rnd, rnd.nextBoolean() ? "sum(" : "avg(", input, alias, FLOATING_DDLS, "::DOUBLE)");
        } else if (pick < 26) {
            appendColumnAggregate(sql, rnd, rnd.nextBoolean() ? "sum(" : "avg(", input, alias, INTEGER_DDLS, ")");
        } else if (pick < 31) {
            appendColumnAggregate(sql, rnd, rnd.nextBoolean() ? "min(" : "max(", input, alias, MIN_MAX_DDLS, ")");
        } else if (pick < 34) {
            final int fn = rnd.nextInt(5);
            if (fn < 3) {
                appendColumnAggregate(sql, rnd, fn == 0 ? "bit_and(" : fn == 1 ? "bit_or(" : "bit_xor(", input, alias, INTEGER_DDLS, ")");
            } else {
                appendColumnAggregate(sql, rnd, fn == 3 ? "bool_and(" : "bool_or(", input, alias, BOOLEAN_DDLS, ")");
            }
        } else if (pick < 36) {
            appendColumnAggregate(sql, rnd, rnd.nextBoolean() ? "ksum(" : "nsum(", input, alias, FLOATING_DDLS, "::DOUBLE)");
        } else if (pick < 39) {
            appendColumnAggregate(sql, rnd, VARIANCE_FUNCTIONS[rnd.nextInt(VARIANCE_FUNCTIONS.length)] + "(", input, alias, INTEGER_DDLS, "::DOUBLE)");
            return true;
        } else {
            // Two-argument aggregates take any numeric argument types. Integer sums stay exact.
            final FuzzColumn value = pickColumn(rnd, input.columns, INTEGER_DDLS);
            final FuzzColumn weight = pickColumn(rnd, input.columns, INTEGER_DDLS);
            if (value == null || weight == null) {
                sql.put("count(*)");
                return false;
            }
            // A negative weight makes a weighted stddev group NULL, so an abs() weight keeps groups with
            // values. One draw picks both the function and the abs().
            final int fn = rnd.nextInt(WEIGHTED_FUNCTIONS.length + 3);
            final boolean isAbsWeight = fn >= WEIGHTED_FUNCTIONS.length;
            sql.put(WEIGHTED_FUNCTIONS[isAbsWeight ? fn - 3 : fn]).put('(')
                    .put(alias).put('.').put(FuzzNames.column(rnd, value.getName())).put(", ")
                    .put(isAbsWeight ? "abs(" : "")
                    .put(alias).put('.').put(FuzzNames.column(rnd, weight.getName()))
                    .put(isAbsWeight ? "))" : ")");
        }
        return false;
    }

    private static void appendColumnAggregate(StringSink sql, Rnd rnd, String prefix, Input input, String alias, String[] ddls, String suffix) {
        final FuzzColumn column = pickColumn(rnd, input.columns, ddls);
        if (column == null) {
            sql.put("count(*)");
            return;
        }
        sql.put(prefix).put(alias).put('.').put(FuzzNames.column(rnd, column.getName())).put(suffix);
    }

    private static void appendFill(StringSink sql, Rnd rnd, int aggCount) {
        final String fill = FILLS[rnd.nextInt(FILLS.length)];
        if (fill != null) {
            sql.put(' ').put(fill);
            return;
        }
        sql.put(" FILL(");
        for (int i = 0; i < aggCount; i++) {
            if (i > 0) {
                sql.put(", ");
            }
            sql.put('0');
        }
        sql.put(')');
    }

    /**
     * Emits a grouping key over {@code input}: a column reference on three draws in four, a
     * generated expression otherwise. The expression's kind is one the fused plan reads unless
     * the query may reference any column; a key of another type keeps the ordinary plan.
     */
    private static void appendGroupingKey(StringSink sql, Rnd rnd, Input input, String alias, BindContext ctx) {
        if (rnd.nextInt(4) != 0) {
            final FuzzColumn column = pickGroupableColumn(rnd, input.columns);
            if (column != null) {
                new ColumnRefExpr(rnd, column, alias).appendSql(sql, ctx);
                return;
            }
        }
        final ExpressionGenerator gen = new ExpressionGenerator(rnd, input.columns, alias, 1);
        final ColumnKind kind = input.isFusableOnly
                ? FUSABLE_KEY_KINDS[rnd.nextInt(FUSABLE_KEY_KINDS.length)]
                : GroupByClause.pickGroupableKind(rnd, gen);
        gen.generateOfKind(kind).appendSql(sql, ctx);
    }

    // Both operand orders: the join context records the key per model either way.
    private static void appendKeyEquality(StringSink sql, Rnd rnd, String leftColumn, String rightColumn) {
        if (rnd.nextBoolean()) {
            sql.put(LEFT_ALIAS).put('.').put(leftColumn).put(" = ").put(RIGHT_ALIAS).put('.').put(rightColumn);
        } else {
            sql.put(RIGHT_ALIAS).put('.').put(rightColumn).put(" = ").put(LEFT_ALIAS).put('.').put(leftColumn);
        }
    }

    private static boolean hasValue(String[] values, String value) {
        for (String v : values) {
            if (v.equals(value)) {
                return true;
            }
        }
        return false;
    }

    private static ObjList<FuzzColumn> fusableColumns(ObjList<FuzzColumn> columns, boolean isProbe) {
        final ObjList<FuzzColumn> out = new ObjList<>();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final FuzzColumn c = columns.getQuick(i);
            if (isFusable(c, isProbe)) {
                out.add(c);
            }
        }
        return out;
    }

    private static boolean isFusable(FuzzColumn column, boolean isProbe) {
        // Every DECIMAL width is a payload type, and its DDL spells out a precision and a scale,
        // so the kind answers for the whole family.
        if (column.getType().getKind() == ColumnKind.DECIMAL) {
            return true;
        }
        final String ddl = column.getType().getDdl();
        return hasValue(FUSABLE_DDLS, ddl) || (isProbe && hasValue(PROBE_ONLY_DDLS, ddl));
    }

    private static FuzzColumn pickColumn(Rnd rnd, ObjList<FuzzColumn> columns, String[] ddls) {
        final ObjList<FuzzColumn> matching = new ObjList<>();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final FuzzColumn c = columns.getQuick(i);
            if (hasValue(ddls, c.getType().getDdl())) {
                matching.add(c);
            }
        }
        return matching.size() > 0 ? matching.getQuick(rnd.nextInt(matching.size())) : null;
    }

    private static FuzzColumn pickGroupableColumn(Rnd rnd, ObjList<FuzzColumn> columns) {
        final ObjList<FuzzColumn> matching = new ObjList<>();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final FuzzColumn c = columns.getQuick(i);
            if (c.getType().getKind().isGroupable()) {
                matching.add(c);
            }
        }
        return matching.size() > 0 ? matching.getQuick(rnd.nextInt(matching.size())) : null;
    }

    /**
     * Draws one input: the table itself on 32 draws in 40, a projection over it on six, a
     * {@code LATEST ON} sub-query on one and a {@code LIMIT} sub-query on one. The projection
     * keeps every column and the designated timestamp's name, renames each other column with
     * probability 1/4 and filters on half the draws, so the fused planner has to resolve the outer
     * names through it. The {@code LATEST ON} sub-query keeps the latest row per join key. Written
     * on the table, it is a feature the fused planner refuses; written around a projection of the
     * table, child compilation applies it to the input, which then exposes no page frames, so the
     * planner falls back to the ordinary plan mid-way. The
     * {@code LIMIT} sub-query takes the first rows in timestamp order, which is the same set in
     * every storage layout, and is a barrier that keeps the ordinary plan.
     */
    private static Input pickInput(Rnd rnd, FuzzTable table, boolean isFusableOnly, boolean isProbe, BindContext ctx) {
        final String tableName = FuzzNames.table(rnd, table.getName());
        final int pick = rnd.nextInt(40);
        if (pick < 32) {
            return new Input(tableName, table.getColumns(), isFusableOnly, isProbe, true);
        }
        if (pick == 39) {
            return new Input("(SELECT * FROM " + tableName + " LIMIT " + (10 + rnd.nextInt(50)) + ')', table.getColumns(), isFusableOnly, isProbe, false);
        }
        if (pick == 38) {
            final String latestOn = " LATEST ON " + table.getTsColumnName() + " PARTITION BY " + (rnd.nextBoolean() ? INT_KEY : SYMBOL_KEY);
            final String sql = rnd.nextBoolean()
                    ? "(SELECT * FROM " + tableName + latestOn + ')'
                    : "((SELECT * FROM " + tableName + ')' + latestOn + ')';
            return new Input(sql, table.getColumns(), isFusableOnly, isProbe, false);
        }
        final ObjList<FuzzColumn> exposed = new ObjList<>();
        final StringSink sql = new StringSink();
        sql.put("(SELECT ");
        for (int i = 0, n = table.getColumnCount(); i < n; i++) {
            final FuzzColumn c = table.getColumn(i);
            if (i > 0) {
                sql.put(", ");
            }
            sql.put(c.getName());
            if (!c.getName().equals(table.getTsColumnName()) && rnd.nextInt(4) == 0) {
                final String alias = c.getName() + "_v";
                sql.put(" AS ").put(alias);
                exposed.add(new FuzzColumn(alias, c.getType()));
            } else {
                exposed.add(c);
            }
        }
        sql.put(" FROM ").put(tableName);
        if (rnd.nextBoolean()) {
            final ObjList<FuzzColumn> columns = isFusableOnly ? fusableColumns(table.getColumns(), isProbe) : table.getColumns();
            sql.put(" WHERE ").put(new PredicateGenerator(rnd, 1).generate(columns, null, ctx));
        }
        sql.put(')');
        return new Input(sql.toString(), exposed, isFusableOnly, isProbe, false);
    }

    private static String interval(Rnd rnd, String alias) {
        final int lo = rnd.nextInt(60);
        final int hi = lo + INTERVAL_HOURS[rnd.nextInt(INTERVAL_HOURS.length)];
        return alias + ".ts >= " + hourOf2024(lo) + " AND " + alias + ".ts < " + hourOf2024(hi);
    }

    // The literal of the given hour after 2024-01-01T00:00, within January.
    private static String hourOf2024(int hours) {
        final int day = 1 + hours / 24;
        final int hour = hours % 24;
        return "'2024-01-" + (day < 10 ? "0" : "") + day + 'T' + (hour < 10 ? "0" : "") + hour + ":00:00.000000Z'";
    }

    private static String predicate(Rnd rnd, Input input, String alias, BindContext ctx) {
        return new PredicateGenerator(rnd, 1).generate(input.columns, alias, ctx);
    }

    /**
     * An equality or an IN list of the column against values of {@link SymbolType#DOMAIN}, over a
     * SYMBOL column that the input exposes, or null when it exposes none. An indexed column takes
     * two draws in three when the input has one. The values are literals in the bind variant too.
     */
    private static String symbolPredicate(Rnd rnd, Input input, String alias) {
        final ObjList<FuzzColumn> symbols = new ObjList<>();
        final ObjList<FuzzColumn> indexed = new ObjList<>();
        for (int i = 0, n = input.columns.size(); i < n; i++) {
            final FuzzColumn column = input.columns.getQuick(i);
            if (column.getType() == SymbolType.INSTANCE) {
                symbols.add(column);
                if (column.isIndexed()) {
                    indexed.add(column);
                }
            }
        }
        if (symbols.size() == 0) {
            return null;
        }
        final ObjList<FuzzColumn> pool = indexed.size() > 0 && rnd.nextInt(3) != 0 ? indexed : symbols;
        final StringSink sql = new StringSink();
        sql.put(alias).put('.').put(pool.getQuick(rnd.nextInt(pool.size())).getName());
        final String[] domain = SymbolType.DOMAIN;
        if (rnd.nextBoolean()) {
            sql.put(" = '").put(domain[rnd.nextInt(domain.length)]).put('\'');
        } else {
            sql.put(" IN ('").put(domain[rnd.nextInt(domain.length)]).put("', '").put(domain[rnd.nextInt(domain.length)]).put("')");
        }
        return sql.toString();
    }

    /**
     * One join input: the SQL after {@code FROM} (or after the join keyword), the columns the
     * query may reference under the names the input exposes, and every column it exposes, for
     * the key lookups.
     */
    private static final class Input {
        final ObjList<FuzzColumn> allColumns;
        final ObjList<FuzzColumn> columns;
        final String fromSql;
        final boolean isFusableOnly;
        final boolean isTable;

        Input(String fromSql, ObjList<FuzzColumn> allColumns, boolean isFusableOnly, boolean isProbe, boolean isTable) {
            this.fromSql = fromSql;
            this.allColumns = allColumns;
            this.isFusableOnly = isFusableOnly;
            this.isTable = isTable;
            this.columns = isFusableOnly ? fusableColumns(allColumns, isProbe) : allColumns;
        }

        // The exposed name of a base column: a projection input may have renamed it.
        String name(String baseName) {
            for (int i = 0, n = allColumns.size(); i < n; i++) {
                final String name = allColumns.getQuick(i).getName();
                if (name.equals(baseName) || name.equals(baseName + "_v")) {
                    return name;
                }
            }
            throw new AssertionError("every fuzz table carries the column " + baseName);
        }
    }
}

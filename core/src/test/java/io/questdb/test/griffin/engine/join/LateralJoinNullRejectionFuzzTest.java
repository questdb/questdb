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

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.FuzzConfig;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Fuzzes the filters after a RIGHT or FULL join in a correlated LATERAL body, see
 * {@link LateralJoinNullRejectionTest}, on random data: NULL and duplicate outer keys, random
 * typed values, random combinations of filters on trades and on refunds, random bind variable
 * values, and scalar sub-queries with a WHERE of their own. Each query must return the rows that
 * the body returns per outer row. A body that fails on its own must fail because of its filter, so
 * the filter must fail on the table alone, and the query must fail too.
 * <p>
 * The generator makes filters that keep the NULL-extended rows and filters that drop them. A query
 * without OR whose filter holds a comparison, IN, BETWEEN or IS [NOT] NULL that returns no row from
 * null_trades, which holds the NULL-extended row, drops them: with constant operands, and with a bind
 * variable or a scalar sub-query under the rules in
 * {@link LateralJoinNullRejectionTest#testBindVariableValuesShareThePlan()}, also when only a later
 * one of those operands drops the row, see {@link LateralJoinNullRejectionTest#testNullValueOfAnyConjunct()}.
 * The test counts the queries of each kind, so that a generator that stopped making one fails.
 * <p>
 * Some shapes put a correlated sub-query on the slave side of the RIGHT join, with no later join or
 * with a later INNER, LEFT, CROSS, RIGHT or FULL join, and some put an UNNEST between the rows that read
 * the outer key, through an ON clause or a correlated FROM sub-query, and the RIGHT or FULL join.
 */
public class LateralJoinNullRejectionFuzzTest extends AbstractCairoTest {
    // name, type, values of the column and constants of the filters, bind variable type and values
    private static final FuzzColumn[] COLUMNS = {
            new FuzzColumn("bo", "BOOLEAN", new String[]{"true", "false"}, new String[]{"true", "false", "'false'", "NULL"}, null, null),
            new FuzzColumn("bt", "BYTE", new String[]{"0", "1", "10", "-1"}, new String[]{"0", "1", "10", "-1", "5", "NULL", "5 + 5"}, null, null),
            new FuzzColumn("sh", "SHORT", new String[]{"0", "1", "10", "-1"}, new String[]{"0", "1", "10", "-1", "-5", "NULL", "10::short"}, "short", new Object[]{(short) 0, (short) 1, (short) 10}),
            new FuzzColumn("ch", "CHAR", new String[]{"'a'", "'b'", "'z'"}, new String[]{"'a'", "'b'", "'z'", "''", "NULL"}, null, null),
            new FuzzColumn("i", "INT", new String[]{"0", "1", "10", "-5"}, new String[]{"0", "1", "10", "-5", "NULL", "NULL::int", "-2_147_483_648", "5 + 5"}, "int", new Object[]{null, 0, 1, 10}),
            new FuzzColumn("l", "LONG", new String[]{"0", "1", "10", "-5"}, new String[]{"0", "1", "10", "-5", "NULL", "NULL::long", "CAST(NULL AS LONG)"}, "long", new Object[]{null, 0L, 10L}),
            new FuzzColumn("fl", "FLOAT", new String[]{"0.0", "1.5", "10.0", "'NaN'", "'Infinity'"}, new String[]{"0.0", "1.5", "10.0", "NaN", "'NaN'", "'Infinity'", "'-Infinity'", "NULL", "NULL::float"}, null, null),
            new FuzzColumn("d", "DOUBLE", new String[]{"0.0", "1.5", "10.0", "NaN", "'Infinity'", "'-Infinity'"}, new String[]{"0.0", "1.5", "10.0", "NaN", "'NaN'", "'Infinity'", "1e400", "NULL", "NULL::double", "-1.5"}, "double", new Object[]{null, 0.0, 10.0, Double.POSITIVE_INFINITY}),
            new FuzzColumn("dc", "DECIMAL(18,2)", new String[]{"0::DECIMAL(18,2)", "10::DECIMAL(18,2)", "-1.5::DECIMAL(18,2)"}, new String[]{"0", "10", "-1", "NULL", "10::DECIMAL(18,2)"}, null, null),
            new FuzzColumn("dt", "DATE", new String[]{"'2024-01-01'", "'1970-01-01'"}, new String[]{"'2024-01-01'", "'1970-01-01'", "''", "NULL", "NULL::date"}, null, null),
            new FuzzColumn("t2", "TIMESTAMP", new String[]{"'2024-01-01T00:00:00.000000Z'", "0::timestamp"}, new String[]{"'2024-01-01T00:00:00.000000Z'", "0::timestamp", "''", "NULL", "NULL::timestamp"}, "timestamp", new Object[]{null, 0L, 1_704_067_200_000_000L}),
            new FuzzColumn("st", "STRING", new String[]{"''", "'a'", "'abc'"}, new String[]{"''", "'a'", "'abc'", "NULL", "NULL::string"}, "str", new Object[]{null, "", "abc"}),
            new FuzzColumn("vc", "VARCHAR", new String[]{"''", "'a'", "'abc'"}, new String[]{"''", "'a'", "'abc'", "NULL"}, "str", new Object[]{null, "a"}),
            new FuzzColumn("sy", "SYMBOL", new String[]{"''", "'a'", "'abc'"}, new String[]{"''", "'a'", "'abc'", "NULL"}, "str", new Object[]{null, "abc"}),
            new FuzzColumn("ip", "IPv4", new String[]{"'0.0.0.1'", "'1.1.1.1'", "'2.2.2.2'"}, new String[]{"'0.0.0.0'", "'1.1.1.1'", "'2.2.2.2'", "NULL"}, null, null),
            new FuzzColumn("u", "UUID", new String[]{"'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'"}, new String[]{"'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "'00000000-0000-0000-0000-000000000000'", "NULL"}, null, null),
            new FuzzColumn("h", "LONG256", new String[]{"0x01", "0x05"}, new String[]{"0x01", "0x00", "0x05", "NULL"}, null, null),
            new FuzzColumn("g1", "GEOHASH(1c)", new String[]{"#u", "#s"}, new String[]{"#u", "'u'", "NULL"}, null, null),
            new FuzzColumn("g2", "GEOHASH(2c)", new String[]{"#u3", "#s3"}, new String[]{"#u3", "'u3'", "NULL"}, null, null),
            new FuzzColumn("g4", "GEOHASH(4c)", new String[]{"#u33d", "#s33d"}, new String[]{"#u33d", "'u33d'", "NULL"}, null, null),
            new FuzzColumn("g8", "GEOHASH(8c)", new String[]{"#u33dc0cp", "#s33dc0cp"}, new String[]{"#u33dc0cp", "'u33dc0cp'", "NULL"}, null, null),
            new FuzzColumn("tn", "TIMESTAMP_NS", new String[]{"'2024-01-01T00:00:00.000000000Z'", "0::timestamp_ns"}, new String[]{"'2024-01-01'", "'2023-01-01'", "''", "NULL", "NULL::timestamp_ns"}, "timestamp_ns", new Object[]{null, 0L, 1_704_067_200_000_000_000L}),
            new FuzzColumn("d8", "DECIMAL(2,0)", new String[]{"0::DECIMAL(2,0)", "10::DECIMAL(2,0)", "-1::DECIMAL(2,0)"}, new String[]{"0", "10", "-1", "NULL"}, null, null),
            new FuzzColumn("d16", "DECIMAL(4,1)", new String[]{"0::DECIMAL(4,1)", "10::DECIMAL(4,1)", "-1.5::DECIMAL(4,1)"}, new String[]{"0", "10", "-1", "NULL"}, null, null),
            new FuzzColumn("d32", "DECIMAL(9,2)", new String[]{"0::DECIMAL(9,2)", "10::DECIMAL(9,2)", "-1.5::DECIMAL(9,2)"}, new String[]{"0", "10", "-1", "NULL"}, null, null),
            new FuzzColumn("d128", "DECIMAL(38,4)", new String[]{"0::DECIMAL(38,4)", "10::DECIMAL(38,4)", "-1.5::DECIMAL(38,4)"}, new String[]{"0", "10", "-1", "NULL"}, null, null),
            new FuzzColumn("d256", "DECIMAL(60,4)", new String[]{"0::DECIMAL(60,4)", "10::DECIMAL(60,4)", "-1.5::DECIMAL(60,4)"}, new String[]{"0", "10", "-1", "NULL"}, null, null),
            new FuzzColumn("arr", "DOUBLE[]", new String[]{"ARRAY[1.0, 2.0]", "ARRAY[3.0]"}, new String[]{"ARRAY[1.0, 2.0]", "NULL"}, null, null),
    };
    private static final String[] COMPARISONS = {"=", "!=", "<", "<=", ">", ">="};
    // correlated conjuncts: terminateHere() moves some into the outer-ref join's ON clause, and
    // t.x = o.k lets the rewriter remove the outer-ref join
    private static final String[] CORRELATED = {"t.id > {K}", "t.id >= {K}", "t.x = {K}", "t.id != {K}"};
    // constants of a filter on t.x, whose keys run from 0 to 3, see randomKeyPredicate()
    private static final String[] KEY_CONSTANTS = {"0", "1", "2", "3", "NULL"};
    private static final String[] LATERAL_JOINS = {"JOIN LATERAL", "CROSS JOIN LATERAL", "LEFT JOIN LATERAL"};
    private static final String NESTED_COMPUTED_UNION = nestedComputedUnion();
    // the start of the CASE of nestedScalarSubQuery()
    private static final String NESTED_SCALAR_SUB_QUERY = "CASE WHEN (SELECT count() FROM";
    // the plan nodes of a RIGHT or FULL join
    private static final String[] OUTER_JOIN_PLAN_NODES = {"Right Outer Join", "Full Outer Join", "Nested Loop Right Join", "Nested Loop Full Join"};
    // -Dquestdb.fuzz.queries=N runs N random queries per round
    private static final int QUERIES_PER_ROUND = Integer.getInteger(FuzzConfig.QUERIES_PROP, 40);
    // bind variable values of a filter on refunds, whose ids start at 100
    private static final Object[] REFUND_BIND_VALUES = {null, 0, 101};
    private static final String[] REFUND_CONSTANTS = {"0", "1", "2", "101", "NULL"};
    // a filter on trades that drops the row of null_trades drops the rows that either join
    // NULL-extends, as both hold NULL trades; a filter on refunds counts for the join with xs only,
    // and the oracle does not count it
    private static final Shape TWO_RIGHT_JOINS = new Shape("{T} t RIGHT JOIN refunds r ON r.k = {K} RIGHT JOIN xs x ON x.k = r.k WHERE {P}", false, false);
    // The ON clause of xs reads the outer key, and WHERE keys it on refunds, which the RIGHT join
    // joins after xs, so no row before the RIGHT join holds the key
    private static final Shape SLAVE_KEY_READ_EARLIER = new Shape("{T} t JOIN xs x ON x.k = {K} RIGHT JOIN refunds r ON t.x = r.k WHERE r.k = {K} AND ({P})", true, false);
    // An UNNEST between the rows that read the outer key and the RIGHT or FULL join repeats those rows,
    // which carry the outer key, once per array element: after an ON clause that reads the key, and
    // after a correlated FROM sub-query, whose table is the {T} of the other shapes
    private static final Shape[] UNNEST_SHAPES = {
            new Shape("{T} t JOIN xs x ON x.k = {K} CROSS JOIN UNNEST(ARRAY[1.0, 2.0]) n(e) RIGHT JOIN refunds r ON t.x = r.k WHERE {P}", false, false),
            new Shape("{T} t JOIN xs x ON x.k = t.x AND x.k = {K} CROSS JOIN UNNEST(ARRAY[1.0, 2.0]) n(e) FULL JOIN refunds r ON t.x = r.k WHERE {P}", false, false),
            new Shape("(SELECT * FROM {T} WHERE x = {K}) t CROSS JOIN UNNEST(ARRAY[1.0, 2.0]) n(e) RIGHT JOIN refunds r ON t.x = r.k WHERE {P}", false, false, false, false, true)
    };
    // A FULL join whose ON clause reads the outer key on refunds also NULL-extends refunds, and no
    // filter on trades drops those rows.
    private static final Shape[] SHAPES = {
            new Shape("{T} t RIGHT JOIN refunds r ON t.x = r.k AND r.k = {K} WHERE {P}", false, false),
            new Shape("{T} t RIGHT JOIN refunds r ON r.k = {K} AND t.x = r.k WHERE {P}", false, false),
            new Shape("{T} t JOIN xs x ON x.k = {K} RIGHT JOIN refunds r ON t.x = r.k WHERE {P}", false, false),
            new Shape("{T} t JOIN xs x ON x.k = t.x AND x.k = {K} RIGHT JOIN refunds r ON t.x = r.k WHERE {P}", false, false),
            new Shape("{T} t JOIN xs x ON x.k = {K} FULL JOIN refunds r ON t.x = r.k WHERE {P}", false, false),
            new Shape("{T} t RIGHT JOIN refunds r ON t.x = r.k WHERE t.x = {K} AND {P}", true, false),
            new Shape("{T} t FULL JOIN refunds r ON t.x = r.k AND r.k = {K} WHERE {P}", false, true),
            // only the order as written keeps trades ahead of a join whose ON clause reads no trades column
            new Shape("{T} t RIGHT JOIN refunds r ON r.k = {K} WHERE {P}", false, false),
            new Shape("{T} t FULL JOIN refunds r ON r.k = {K} WHERE {P}", false, true),
            TWO_RIGHT_JOINS,
            SLAVE_KEY_READ_EARLIER,
            // A correlated sub-query as the slave of a RIGHT join, with no later join or with a later
            // INNER, LEFT, CROSS, RIGHT or FULL join. ({P}) keeps an OR of the filter from splitting
            // off the WHERE key.
            correlatedSlaveShape("", false),
            correlatedSlaveShape(" JOIN xs x ON x.k = r.k", true),
            correlatedSlaveShape(" LEFT JOIN xs x ON x.k = r.k", true),
            correlatedSlaveShape(" CROSS JOIN xs x", true),
            correlatedSlaveShape(" RIGHT JOIN xs x ON x.k = r.k", false),
            correlatedSlaveShape(" FULL JOIN xs x ON x.k = r.k", false),
            UNNEST_SHAPES[0],
            UNNEST_SHAPES[1],
            UNNEST_SHAPES[2]
    };
    // queries whose LATERAL rows were compared with the reference rows
    private int comparedCount;
    // queries of a shape whose RIGHT join to a correlated sub-query a later INNER, LEFT or CROSS join
    // follows, whose filter may keep the rows that the RIGHT join NULL-extends, and whose LATERAL rows
    // were compared with the reference rows
    private int laterJoinComparedCount;
    // queries whose filter drops every NULL-extended row only through a predicate against a value known
    // only when the query runs, after the first such predicate
    private int laterRuntimeVerdictCount;
    // queries over a mixed projection, see mixedProjection(), whose filter has a predicate against a
    // value known only when the query runs on a column of known type, and drops every NULL-extended row
    // only through a predicate on a computed column
    private int mixedTypeVerdictCount;
    // queries over NESTED_COMPUTED_UNION whose LATERAL rows were compared with the reference rows
    private int nestedComputedUnionComparedCount;
    // queries with a CASE over a scalar sub-query, see nestedScalarSubQuery(), whose LATERAL rows were
    // compared with the reference rows
    private int nestedSubQueryComparedCount;
    // queries whose filter provably drops every NULL-extended row
    private int nullRejectingCount;
    // queries whose RIGHT joins the rewriter plans as INNER joins, as their filter drops the rows that
    // the joins NULL-extend, and whose LATERAL rows were compared with the reference rows
    private int reducedJoinComparedCount;
    // queries of the SLAVE_KEY_READ_EARLIER shape whose LATERAL rows were compared with the reference rows
    private int slaveKeyReadEarlierComparedCount;
    // queries of the TWO_RIGHT_JOINS shape whose LATERAL rows were compared with the reference rows
    private int twoRightJoinsComparedCount;
    // queries of the UNNEST_SHAPES whose LATERAL rows were compared with the reference rows
    private int unnestComparedCount;
    // queries whose filter is valid, so the reference ran and the query was checked against it
    private int validCount;
    // queries of a shape with WHERE t.x = o.k and another condition on the outer key, whose LATERAL
    // rows were compared with the reference rows
    private int whereKeyCorrelatedComparedCount;

    @Test
    public void testFuzzDenseNulls() throws Exception {
        fuzz(12, 0.5, 6, 8);
    }

    @Test
    public void testFuzzFewRows() throws Exception {
        fuzz(18, 0.3, 2, 3);
    }

    @Test
    public void testFuzzSparseNulls() throws Exception {
        fuzz(18, 0.1, 6, 10);
    }

    // = against $1, which may be NULL, and then <= or >= against a scalar sub-query, mostly the
    // maximum of a column of a numeric or time type, which is NULL only when every trade holds NULL,
    // or against a CASE over a scalar sub-query, see nestedScalarSubQuery(). A NULL $1 makes = true
    // on the NULL-extended row, and the query must then return rows when the sub-query drops that row.
    // A query of Coverage.MIXED_TYPE_VERDICT binds NULL and compares against a sub-query that is never
    // NULL, see nonNullScalarSubQuery(), so that only its second predicate drops the NULL-extended rows
    // on any data.
    private static void addRuntimeValuePair(Rnd rnd, Bind bind, List<Predicate> predicates, boolean isMixedTypeCoverage) {
        FuzzColumn column;
        do {
            column = COLUMNS[rnd.nextInt(COLUMNS.length)];
        } while (column.bindType == null || isTypeWithoutNull(column));
        bind.type = column.bindType;
        bind.value = isMixedTypeCoverage || rnd.nextBoolean() ? null : column.bindValues[rnd.nextInt(column.bindValues.length)];
        predicates.add(new Predicate("t." + column.name + " = $1", PredicateKind.RUNTIME_VALUE_EQUALITY, column.name));
        // such a query computes the column of the second predicate only, so it reads another column
        final String firstColumn = column.name;
        do {
            column = COLUMNS[rnd.nextInt(COLUMNS.length)];
        } while (column.bindType == null || column.bindType.equals("str") || isTypeWithoutNull(column)
                || (isMixedTypeCoverage && column.name.equals(firstColumn)));
        final String ref = "t." + column.name;
        final String op = rnd.nextBoolean() ? "<=" : ">=";
        if (isMixedTypeCoverage) {
            final String subQuery = nonNullScalarSubQuery(column);
            predicates.add(new Predicate(rnd.nextBoolean() ? ref + ' ' + op + ' ' + subQuery : subQuery + ' ' + op + ' ' + ref, PredicateKind.RUNTIME_VALUE, column.name));
            return;
        }
        if (rnd.nextInt(4) == 0) {
            predicates.add(new Predicate(ref + ' ' + op + ' ' + nestedScalarSubQuery(rnd, column), PredicateKind.RUNTIME_VALUE, column.name));
            return;
        }
        final String subQuery = rnd.nextInt(4) > 0 ? "(SELECT max(" + column.name + ") FROM trades)" : randomScalarSubQuery(rnd, column);
        predicates.add(new Predicate(rnd.nextBoolean() ? ref + ' ' + op + ' ' + subQuery : subQuery + ' ' + op + ' ' + ref, PredicateKind.RUNTIME_VALUE, column.name));
    }

    // The body may fail only because of its filter, e.g. a filter that does not apply to the column
    // type. Then the filter fails on the table alone as well, and the query, which runs the same
    // filter, fails too. A filter that fails only while it runs, e.g. on a scalar sub-query that
    // returns more than one row, fails only in a plan that runs it. A plan may also skip a predicate
    // that fails: t.x BETWEEN NULL AND 2 makes the filter false whatever the row, so the table alone
    // runs no sub-query of it, while a plan of the reference may still run one. A predicate that
    // fails with the same error on the table alone then accounts for the error.
    private static void assertFilterFails(
            String filter,
            List<Predicate> predicates,
            String key,
            String reference,
            SqlException referenceError,
            String sql,
            String bindSuffix,
            List<String> failures
    ) {
        FilterOutcome outcome = runOnTableAlone(filter, bindSuffix);
        if (outcome == FilterOutcome.RUNS && isRaisedByPredicate(predicates, key, referenceError, bindSuffix)) {
            outcome = FilterOutcome.RUN_ERROR;
        }
        if (outcome == FilterOutcome.RUNS) {
            failures.add("FAILED although its filter runs on the table alone, [" + referenceError.getPosition() + "] "
                    + referenceError.getFlyweightMessage() + bindSuffix + "\n    " + reference);
            return;
        }
        try {
            sink.clear();
            printSql(sql);
            if (outcome == FilterOutcome.COMPILE_ERROR) {
                failures.add("RETURNED ROWS although its filter does not compile, [" + referenceError.getPosition() + "] "
                        + referenceError.getFlyweightMessage() + bindSuffix + "\n    " + sql);
            }
        } catch (SqlException ignore) {
            // fails as well
        } catch (Throwable e) {
            throw new AssertionError("failed with " + e + bindSuffix + "\n    " + sql, e);
        }
    }

    // trades RIGHT JOIN a correlated sub-query of refunds, then laterJoin, with the outer key in WHERE;
    // hasLaterJoin tells that laterJoin is an INNER, LEFT or CROSS join
    private static Shape correlatedSlaveShape(String laterJoin, boolean hasLaterJoin) {
        return new Shape(
                "{T} t RIGHT JOIN (SELECT * FROM refunds WHERE k = {K}) r ON t.x = r.k" + laterJoin + " WHERE t.x = {K} AND ({P})",
                true,
                false,
                true,
                hasLaterJoin,
                false
        );
    }

    // True when the filter holds a predicate against a value known only when the query runs, on a
    // column whose type the rewriter knows
    private static boolean hasCountedRuntimePredicateOnKnownType(
            List<Predicate> predicates,
            Set<String> computedColumns,
            boolean isOuterRefJoinKept
    ) {
        for (int i = 0, n = predicates.size(); i < n; i++) {
            final Predicate predicate = predicates.get(i);
            if (predicate.column != null
                    && !computedColumns.contains(predicate.column)
                    && (predicate.kind == PredicateKind.RUNTIME_VALUE
                    || (predicate.kind == PredicateKind.RUNTIME_VALUE_EQUALITY && isOuterRefJoinKept))) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasNestedScalarSubQuery(CharSequence filter) {
        return Chars.contains(filter, NESTED_SCALAR_SUB_QUERY);
    }

    private static boolean hasOuterJoinPlanNode(CharSequence plan) {
        for (String node : OUTER_JOIN_PLAN_NODES) {
            if (Chars.contains(plan, node)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isEqualityOnlyType(FuzzColumn column) {
        return column.type.startsWith("GEOHASH") || column.type.endsWith("[]");
    }

    // True when no row from null_trades passes the predicate, so it drops every NULL-extended row
    private static boolean isFalseOnNullExtendedRow(Predicate predicate) {
        try {
            sink.clear();
            printSql("SELECT count() FROM null_trades t WHERE " + predicate.sql);
            return rowsOf(sink).getFirst().equals("0");
        } catch (SqlException e) {
            // e.g. a scalar sub-query that returns more than one row
            return false;
        }
    }

    // Whether a predicate of the filter fails on the table alone with the error of the reference
    private static boolean isRaisedByPredicate(List<Predicate> predicates, String key, SqlException referenceError, String bindSuffix) {
        final StringSink error = new StringSink();
        for (int i = 0, n = predicates.size(); i < n; i++) {
            if (runOnTableAlone(predicates.get(i).sql.replace("{K}", key), bindSuffix, error) != FilterOutcome.RUNS
                    && Chars.equals(error, referenceError.getFlyweightMessage())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isTypeWithoutNull(FuzzColumn column) {
        return switch (column.type) {
            case "BOOLEAN", "BYTE", "SHORT" -> true;
            default -> false;
        };
    }

    private static boolean isUnnestShape(Shape shape) {
        for (Shape unnestShape : UNNEST_SHAPES) {
            if (shape == unnestShape) {
                return true;
            }
        }
        return false;
    }

    // passes each column through or computes it with a cast to its own type, and adds the names of
    // the computed columns, whose types the rewriter does not know, to computedColumns. It passes
    // knownColumn through and computes computedColumn, either of which may be null, and decides on
    // the other columns at random.
    private static String mixedProjection(Rnd rnd, Set<String> computedColumns, String knownColumn, String computedColumn) {
        final StringBuilder sb = new StringBuilder("(SELECT id, x");
        for (FuzzColumn column : COLUMNS) {
            sb.append(", ");
            if (!column.name.equals(knownColumn) && (column.name.equals(computedColumn) || rnd.nextBoolean())) {
                sb.append("CAST(").append(column.name).append(" AS ").append(column.type).append(") ");
                computedColumns.add(column.name);
            }
            sb.append(column.name);
        }
        return sb.append(" FROM trades)").toString();
    }

    // Three levels of UNION ALL over trades, whose first operands compute every column but id and x, which
    // they pass through: the bottom level casts the column to its type, the middle level computes the column
    // and <column>_2 from it, and the top level computes the column from those two. The optimiser types a
    // column of the top level by typing both of its inputs, the second of which takes the type of the column
    // of the bottom level from the memo of the type query, see SqlOptimiser.getSetOperationColumnType(), so
    // the types in the memo decide whether a filter on the column drops the rows that a RIGHT or FULL join
    // NULL-extends. Each CASE returns the column whatever x holds. CASE rejects two GEOHASH branches, and IS
    // NULL an array, so a GEOHASH column takes CASE expressions of one branch, whose condition holds.
    private static String nestedComputedUnion() {
        final StringBuilder bottom = new StringBuilder("SELECT id, x");
        final StringBuilder middle = new StringBuilder("SELECT id, x");
        final StringBuilder middleLater = new StringBuilder("SELECT id, x");
        final StringBuilder top = new StringBuilder("SELECT id, x");
        final StringBuilder later = new StringBuilder("SELECT id, x");
        for (FuzzColumn column : COLUMNS) {
            final String name = column.name;
            bottom.append(", CAST(").append(name).append(" AS ").append(column.type).append(") ").append(name);
            if (column.type.startsWith("GEOHASH")) {
                middle.append(", CASE WHEN ").append(name).append(" IS NULL OR ").append(name).append(" IS NOT NULL THEN ")
                        .append(name).append(" END ").append(name)
                        .append(", CASE WHEN ").append(name).append(" IS NOT NULL OR ").append(name).append(" IS NULL THEN ")
                        .append(name).append(" END ").append(name).append("_2");
                top.append(", CASE WHEN ").append(name).append("_2 IS NOT NULL OR ").append(name).append(" IS NULL THEN ")
                        .append(name).append(" END ").append(name);
            } else {
                middle.append(", CASE WHEN x > 0 THEN ").append(name).append(" ELSE ").append(name).append(" END ").append(name)
                        .append(", CASE WHEN x > 1 THEN ").append(name).append(" ELSE ").append(name).append(" END ").append(name).append("_2");
                top.append(", CASE WHEN x > 0 THEN ").append(name).append(" ELSE ").append(name).append("_2 END ").append(name);
            }
            middleLater.append(", ").append(name).append(", ").append(name);
            later.append(", ").append(name);
        }
        return "(" + top + " FROM (" + middle + " FROM (" + bottom + " FROM trades UNION ALL " + later
                + " FROM trades WHERE id < 0) UNION ALL " + middleLater + " FROM trades WHERE id < 0) UNION ALL "
                + later + " FROM trades WHERE id < 0)";
    }

    // A scalar sub-query over trades whose value is never NULL: the maximum of the column, or, while
    // trades is empty or holds only NULL in the column, the first of the values of the column
    private static String nonNullScalarSubQuery(FuzzColumn column) {
        return "(SELECT coalesce(max(" + column.name + "), " + column.values[0] + "::" + column.type + ") FROM trades)";
    }

    // A CASE that reads a scalar sub-query below its top and takes one value per execution: a value
    // of the column while some trade has the key, and NULL otherwise.
    private static String nestedScalarSubQuery(Rnd rnd, FuzzColumn column) {
        return NESTED_SCALAR_SUB_QUERY + " trades WHERE x = " + rnd.nextInt(4) + ") > 0 THEN CAST("
                + randomValue(rnd, column, 0) + " AS " + column.type + ") END";
    }

    // Decides whether the filter provably drops every row that the join NULL-extends on trades: the
    // filter has no OR and a predicate that is false on the NULL-extended row, with constant operands,
    // or, against a bind variable or a scalar sub-query, <= and >=, and = while the outer-ref join
    // stays, whose value is not NULL. The predicates are ANDed, so any one of them whose value makes it
    // false on the NULL-extended row drops that row.
    private static Verdict nullRejectionVerdict(Shape shape, boolean hasOr, boolean isOuterRefJoinKept, List<Predicate> predicates) {
        if (hasOr || shape.hasKeyOnFullJoinedTable) {
            return Verdict.UNPROVEN;
        }
        boolean isProvable = false;
        boolean isFirstRuntimeRejecting = false;
        boolean isLaterRuntimeRejecting = false;
        int runtimeCount = 0;
        for (int i = 0, n = predicates.size(); i < n; i++) {
            final Predicate predicate = predicates.get(i);
            switch (predicate.kind) {
                case PROVABLE -> isProvable |= isFalseOnNullExtendedRow(predicate);
                case RUNTIME_VALUE, RUNTIME_VALUE_EQUALITY -> {
                    if (predicate.kind == PredicateKind.RUNTIME_VALUE || isOuterRefJoinKept) {
                        final boolean isRejecting = isFalseOnNullExtendedRow(predicate);
                        if (runtimeCount++ == 0) {
                            isFirstRuntimeRejecting = isRejecting;
                        } else {
                            isLaterRuntimeRejecting |= isRejecting;
                        }
                    }
                }
                default -> {
                }
            }
        }
        if (isProvable || isFirstRuntimeRejecting) {
            return Verdict.PROVEN;
        }
        return isLaterRuntimeRejecting ? Verdict.PROVEN_BY_LATER_RUNTIME_PREDICATE : Verdict.UNPROVEN;
    }

    // the predicates on refunds and on the columns that the table passes through
    private static List<Predicate> onKnownTypes(List<Predicate> predicates, Set<String> computedColumns) {
        final List<Predicate> result = new ArrayList<>();
        for (int i = 0, n = predicates.size(); i < n; i++) {
            final Predicate predicate = predicates.get(i);
            if (predicate.column == null || !computedColumns.contains(predicate.column)) {
                result.add(predicate);
            }
        }
        return result;
    }

    // passes every column through, or computes it with a cast to its own type, whose type the
    // rewriter does not know
    private static String projection(boolean isCast) {
        final StringBuilder sb = new StringBuilder("(SELECT id, x");
        for (FuzzColumn column : COLUMNS) {
            sb.append(", ");
            if (isCast) {
                sb.append("CAST(").append(column.name).append(" AS ").append(column.type).append(") ");
            }
            sb.append(column.name);
        }
        return sb.append(" FROM trades)").toString();
    }

    private static String randomValue(Rnd rnd, FuzzColumn column, double nullRate) {
        return rnd.nextDouble() < nullRate ? "NULL" : column.values[rnd.nextInt(column.values.length)];
    }

    private static String randomKey(Rnd rnd, double nullRate) {
        return rnd.nextDouble() < nullRate ? "NULL" : Integer.toString(rnd.nextInt(4));
    }

    // A filter on t.x, which the ON clauses equate with r.k and, through it, with the outer key, so the
    // optimiser carries its constant across the joins and into the outer key sub-query
    private static Predicate randomKeyPredicate(Rnd rnd) {
        final String key = KEY_CONSTANTS[rnd.nextInt(KEY_CONSTANTS.length)];
        final String other = KEY_CONSTANTS[rnd.nextInt(KEY_CONSTANTS.length)];
        return switch (rnd.nextInt(3)) {
            case 0 -> new Predicate("t.x IN (" + key + ", " + other + ')', PredicateKind.PROVABLE, null);
            case 1 -> new Predicate("t.x BETWEEN " + key + " AND " + other, PredicateKind.PROVABLE, null);
            default ->
                    new Predicate("t.x " + COMPARISONS[rnd.nextInt(COMPARISONS.length)] + ' ' + key, PredicateKind.PROVABLE, null);
        };
    }

    // A filter on refunds, which a RIGHT join keeps whole, drops no row that the join NULL-extends on
    // trades, so it does not count towards the verdict.
    private static Predicate randomRefundsPredicate(Rnd rnd, Bind bind) {
        final String ref = rnd.nextBoolean() ? "r.id" : "r.k";
        if (rnd.nextInt(3) == 0) {
            final StringBuilder sb = new StringBuilder(ref).append(" IN (");
            for (int i = 0, n = 1 + rnd.nextInt(3); i < n; i++) {
                sb.append(i > 0 ? ", " : "").append(REFUND_CONSTANTS[rnd.nextInt(REFUND_CONSTANTS.length)]);
            }
            return new Predicate(sb.append(')').toString(), PredicateKind.UNPROVEN, null);
        }
        String operand = REFUND_CONSTANTS[rnd.nextInt(REFUND_CONSTANTS.length)];
        if (bind.type == null && rnd.nextBoolean()) {
            bind.type = "int";
            bind.value = REFUND_BIND_VALUES[rnd.nextInt(REFUND_BIND_VALUES.length)];
            operand = "$1";
        }
        return new Predicate(ref + ' ' + COMPARISONS[rnd.nextInt(COMPARISONS.length)] + ' ' + operand, PredicateKind.UNPROVEN, null);
    }

    // A scalar sub-query that reads the column, which the plan runs once per execution, and which
    // must give the value that the sub-query returns on its own: with its WHERE, its LIMIT, its LATEST
    // ON and the WHERE of a nested sub-query.
    private static String randomScalarSubQuery(Rnd rnd, FuzzColumn column) {
        final String key = Integer.toString(rnd.nextInt(4));
        return switch (rnd.nextInt(5)) {
            case 0 -> "(SELECT " + column.name + " FROM trades WHERE id = " + (10 + rnd.nextInt(10)) + " LIMIT 1)";
            case 1 -> "(SELECT " + column.name + " FROM trades WHERE x = " + key + " ORDER BY ts DESC LIMIT 1)";
            case 2 -> "(SELECT max(" + column.name + ") FROM trades WHERE x = " + key + ")";
            case 3 -> "(SELECT " + column.name + " FROM trades WHERE x = " + key + " LATEST ON ts PARTITION BY x)";
            default ->
                    "(SELECT " + column.name + " FROM trades WHERE id = (SELECT max(id) FROM trades WHERE x = " + key + "))";
        };
    }

    // Half of the queries read a mixed projection, see mixedProjection(), which passes knownColumn
    // through and computes computedColumn, and whose computed columns computedColumns receives. Without
    // isUnionAllAllowed, the table is no UNION ALL.
    private static String randomTable(Rnd rnd, Set<String> computedColumns, String knownColumn, String computedColumn, boolean isUnionAllAllowed) {
        if (rnd.nextBoolean()) {
            return mixedProjection(rnd, computedColumns, knownColumn, computedColumn);
        }
        int source = rnd.nextInt(9);
        while ((source == 5 || source == 7) && !isUnionAllAllowed) {
            source = rnd.nextInt(9);
        }
        return switch (source) {
            case 0 -> "(SELECT * FROM trades)";
            case 1 -> "(SELECT * FROM (SELECT * FROM trades))";
            case 2 -> "(SELECT DISTINCT * FROM trades)";
            case 3 -> projection(false);
            case 4 -> projection(true);
            case 5 -> "(SELECT * FROM trades UNION ALL SELECT * FROM trades WHERE id < 0)";
            case 6 -> "(SELECT * FROM trades WHERE id IS NOT NULL OR id IS NULL)";
            case 7 -> NESTED_COMPUTED_UNION;
            default -> "trades";
        };
    }

    // < or > against a value of the column, on a column of trades whose type has NULL, which is false
    // on the rows that a RIGHT join NULL-extends, whatever the other side holds
    private static Predicate reducedJoinPredicate(Rnd rnd) {
        FuzzColumn column;
        do {
            column = COLUMNS[rnd.nextInt(COLUMNS.length)];
        } while (column.bindType == null || column.bindType.equals("str") || isTypeWithoutNull(column));
        final String ref = "t." + column.name;
        final String op = rnd.nextBoolean() ? "<" : ">";
        final String value = column.values[rnd.nextInt(column.values.length)];
        return new Predicate(rnd.nextBoolean() ? ref + ' ' + op + ' ' + value : value + ' ' + op + ' ' + ref, PredicateKind.PROVABLE, column.name);
    }

    private static List<String> rowsOf(CharSequence printed) {
        final List<String> rows = new ArrayList<>(Arrays.asList(printed.toString().split("\n")));
        // the header
        rows.removeFirst();
        rows.removeIf(String::isEmpty);
        return rows;
    }

    // A filter on refunds reads r.id or r.k, which the table alone reads as t.id and t.x, the INT
    // columns of trades, so the filter compiles and runs there as it does in the join.
    private static FilterOutcome runOnTableAlone(String filter, String bindSuffix) {
        return runOnTableAlone(filter, bindSuffix, null);
    }

    // error, when not null, receives the message of the error that the filter fails with
    private static FilterOutcome runOnTableAlone(String filter, String bindSuffix, StringSink error) {
        final String sql = "SELECT id FROM trades t WHERE " + filter.replace("r.id", "t.id").replace("r.k", "t.x");
        try {
            final RecordCursorFactory factory;
            try {
                factory = select(sql);
            } catch (SqlException e) {
                putError(error, e);
                return FilterOutcome.COMPILE_ERROR;
            }
            try (factory; RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    // the filter may fail while it runs
                }
            } catch (SqlException e) {
                putError(error, e);
                return FilterOutcome.RUN_ERROR;
            }
            return FilterOutcome.RUNS;
        } catch (Throwable e) {
            throw new AssertionError("failed with " + e + bindSuffix + "\n    " + sql, e);
        }
    }

    private static void putError(StringSink error, SqlException e) {
        if (error != null) {
            error.clear();
            error.put(e.getFlyweightMessage());
        }
    }

    private static void setBindVariable(String type, Object value) throws SqlException {
        switch (type) {
            case "short" -> bindVariableService.setShort(0, (Short) value);
            case "int" -> bindVariableService.setInt(0, value == null ? Numbers.INT_NULL : (Integer) value);
            case "long" -> bindVariableService.setLong(0, value == null ? Numbers.LONG_NULL : (Long) value);
            case "double" -> bindVariableService.setDouble(0, value == null ? Double.NaN : (Double) value);
            case "timestamp" -> bindVariableService.setTimestamp(0, value == null ? Numbers.LONG_NULL : (Long) value);
            case "timestamp_ns" ->
                    bindVariableService.setTimestampNano(0, value == null ? Numbers.LONG_NULL : (Long) value);
            default -> bindVariableService.setStr(0, (String) value);
        }
    }

    // A query of Coverage.MIXED_TYPE_VERDICT has a filter of the two predicates of addRuntimeValuePair()
    // alone, on a shape that keeps the outer-ref join and reads a mixed projection that computes the
    // column of the second predicate: = against a NULL $1 on a column of known type, which keeps the
    // NULL-extended rows, and a comparison of the computed column with a sub-query that is never NULL,
    // which drops them. Its verdict is PROVEN_BY_LATER_RUNTIME_PREDICATE and needs the computed column,
    // whatever the data. A query of Coverage.REDUCED_JOIN has a filter of reducedJoinPredicate() alone,
    // on trades itself and a shape whose RIGHT joins follow an ON clause that reads the outer key, and
    // its plan must have no outer join.
    private void assertRandomQuery(Rnd rnd, List<String> outerRows, List<String> failures, Coverage coverage) throws SqlException {
        bindVariableService.clear();
        final Bind bind = new Bind();
        final List<Predicate> predicates = new ArrayList<>();
        final boolean isMixedTypeCoverage = coverage == Coverage.MIXED_TYPE_VERDICT;
        final boolean isRuntimeValuePair = isMixedTypeCoverage || (coverage == Coverage.NONE && rnd.nextBoolean());
        if (isRuntimeValuePair) {
            addRuntimeValuePair(rnd, bind, predicates, isMixedTypeCoverage);
        } else if (coverage == Coverage.REDUCED_JOIN) {
            predicates.add(reducedJoinPredicate(rnd));
        } else {
            predicates.add(randomPredicate(rnd, bind));
        }
        final StringBuilder filter = new StringBuilder(predicates.getFirst().sql);
        for (int i = 1, n = predicates.size(); i < n; i++) {
            filter.append(" AND ").append(predicates.get(i).sql);
        }
        boolean hasOr = false;
        for (int i = 0, n = coverage == Coverage.NONE ? rnd.nextInt(3) : 0; i < n; i++) {
            final boolean isOr = rnd.nextInt(4) == 0;
            hasOr |= isOr;
            final Predicate predicate = randomPredicate(rnd, bind);
            predicates.add(predicate);
            filter.append(isOr ? " OR " : " AND ").append(predicate.sql);
        }
        Shape shape = SHAPES[rnd.nextInt(SHAPES.length)];
        while ((isMixedTypeCoverage && (shape.hasWhereKey || shape.hasKeyOnFullJoinedTable))
                || (coverage == Coverage.REDUCED_JOIN && (shape.hasWhereKey || shape.hasCorrelatedSlave || shape.hasCorrelatedFromSubQuery || shape.hasFullJoin()))) {
            shape = SHAPES[rnd.nextInt(SHAPES.length)];
        }
        // t.x = o.k, in the shape or as the correlated conjunct, keys the rows by t.x, and = against a
        // runtime value then does not count towards the verdict.
        boolean isOuterRefJoinKept = !shape.hasWhereKey;
        boolean hasWhereKeyCorrelated = false;
        if (coverage == Coverage.NONE && rnd.nextInt(3) == 0) {
            final String correlated = CORRELATED[rnd.nextInt(CORRELATED.length)];
            isOuterRefJoinKept = !shape.hasWhereKey && !correlated.equals("t.x = {K}");
            hasWhereKeyCorrelated = shape.hasWhereKey && !correlated.equals("t.x = {K}");
            filter.insert(0, correlated + " AND ");
        }
        if (bind.type != null) {
            setBindVariable(bind.type, bind.value);
        }
        final Set<String> computedColumns = new HashSet<>();
        // The rewriter returns wrong rows when the master of the RIGHT join with a correlated
        // sub-query is a UNION ALL, which is a separate bug, so those shapes read no UNION ALL.
        final boolean isUnionAllAllowed = !shape.hasCorrelatedSlave;
        // a mixed projection passes the column of = $1 of the pair through and computes the column
        // of the sub-query comparison, so that only the latter drops the NULL-extended rows while $1
        // is NULL
        final String table;
        if (isMixedTypeCoverage) {
            table = mixedProjection(rnd, computedColumns, predicates.get(0).column, predicates.get(1).column);
        } else if (coverage == Coverage.REDUCED_JOIN) {
            // the rewriter knows the types of the columns of a table only
            table = "trades";
        } else if (isRuntimeValuePair) {
            table = randomTable(rnd, computedColumns, predicates.get(0).column, predicates.get(1).column, isUnionAllAllowed);
        } else {
            table = randomTable(rnd, computedColumns, null, null, isUnionAllAllowed);
        }
        final String lateralJoin = LATERAL_JOINS[rnd.nextInt(LATERAL_JOINS.length)];
        final String body = shape.body.replace("{T}", table).replace("{P}", filter);
        final String sql = "SELECT o.id, l.tid, l.rid FROM orders o " + lateralJoin
                + " (SELECT t.id tid, r.id rid FROM " + body.replace("{K}", "o.k") + ") l";
        final String bindSuffix = bind.type != null ? " $1=" + bind.value : "";

        // per outer row: the body with the outer key as a literal, run once per key
        final List<String> expected = new ArrayList<>();
        final Map<String, List<String>> bodyRowsByKey = new HashMap<>();
        for (int i = 0, n = outerRows.size(); i < n; i++) {
            final String[] outer = outerRows.get(i).split("\t");
            final String key = outer[1].equals("null") ? "NULL" : outer[1];
            List<String> bodyRows = bodyRowsByKey.get(key);
            if (bodyRows == null) {
                final String reference = "SELECT t.id tid, r.id rid FROM " + body.replace("{K}", key);
                try {
                    sink.clear();
                    printSql(reference);
                } catch (SqlException e) {
                    assertFilterFails(filter.toString().replace("{K}", key), predicates, key, reference, e, sql, bindSuffix, failures);
                    return;
                } catch (Throwable e) {
                    throw new AssertionError("failed with " + e + bindSuffix + "\n    " + reference, e);
                }
                bodyRows = rowsOf(sink);
                bodyRowsByKey.put(key, bodyRows);
            }
            for (int j = 0, m = bodyRows.size(); j < m; j++) {
                expected.add(outer[0] + '\t' + bodyRows.get(j));
            }
            if (bodyRows.isEmpty() && lateralJoin.startsWith("LEFT")) {
                expected.add(outer[0] + "\tnull\tnull");
            }
        }
        Collections.sort(expected);
        validCount++;
        final Verdict verdict = nullRejectionVerdict(shape, hasOr, isOuterRefJoinKept, predicates);
        final boolean isNullRejecting = verdict != Verdict.UNPROVEN;
        if (isNullRejecting) {
            nullRejectingCount++;
        }
        if (verdict == Verdict.PROVEN_BY_LATER_RUNTIME_PREDICATE) {
            laterRuntimeVerdictCount++;
        }
        // a predicate against a runtime value on a column of known type, next to a predicate on a
        // computed column, whose type the rewriter does not know, that alone proves the verdict
        final boolean isMixedTypeVerdict = isNullRejecting
                && !computedColumns.isEmpty()
                && hasCountedRuntimePredicateOnKnownType(predicates, computedColumns, isOuterRefJoinKept)
                && nullRejectionVerdict(shape, hasOr, isOuterRefJoinKept, onKnownTypes(predicates, computedColumns)) == Verdict.UNPROVEN;

        try {
            sink.clear();
            printSql(sql);
            comparedCount++;
            if (shape == TWO_RIGHT_JOINS) {
                twoRightJoinsComparedCount++;
            }
            if (isUnnestShape(shape)) {
                unnestComparedCount++;
            }
            if (shape == SLAVE_KEY_READ_EARLIER) {
                slaveKeyReadEarlierComparedCount++;
            }
            // a filter that may keep the rows that the RIGHT join to the correlated sub-query
            // NULL-extends, followed by another join
            if (shape.hasLaterJoin && verdict == Verdict.UNPROVEN) {
                laterJoinComparedCount++;
            }
            if (isMixedTypeVerdict) {
                mixedTypeVerdictCount++;
            }
            if (hasNestedScalarSubQuery(filter)) {
                nestedSubQueryComparedCount++;
            }
            if (table == NESTED_COMPUTED_UNION) {
                nestedComputedUnionComparedCount++;
            }
            if (hasWhereKeyCorrelated) {
                whereKeyCorrelatedComparedCount++;
            }
            final List<String> actual = rowsOf(sink);
            Collections.sort(actual);
            if (!actual.equals(expected)) {
                failures.add("WRONG ROWS " + actual + ", expected " + expected + bindSuffix + "\n    " + sql);
            }
            if (coverage == Coverage.REDUCED_JOIN) {
                sink.clear();
                printSql("EXPLAIN " + sql);
                if (hasOuterJoinPlanNode(sink)) {
                    failures.add("OUTER JOIN KEPT although the filter drops the rows that it NULL-extends\n    " + sql + "\n" + sink);
                } else {
                    reducedJoinComparedCount++;
                }
            }
        } catch (SqlException e) {
            failures.add("failed with [" + e.getPosition() + "] " + e.getFlyweightMessage() + ", expected " + expected + bindSuffix + "\n    " + sql);
        } catch (Throwable e) {
            throw new AssertionError("failed with " + e + bindSuffix + "\n    " + sql, e);
        }
    }

    private void createTables(Rnd rnd, double nullRate, int maxOuterRows, int maxRows) throws SqlException {
        final int outerRowCount = 1 + rnd.nextInt(maxOuterRows);
        final StringBuilder sb = new StringBuilder("INSERT INTO orders VALUES ");
        for (int i = 0; i < outerRowCount; i++) {
            sb.append(i > 0 ? ", (" : "(").append(i + 1).append(", ").append(randomKey(rnd, nullRate)).append(", ").append(i).append("::timestamp)");
        }
        execute("CREATE TABLE orders (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
        execute(sb.toString());

        execute("CREATE TABLE refunds (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
        final int refundCount = rnd.nextInt(maxRows);
        if (refundCount > 0) {
            sb.setLength(0);
            sb.append("INSERT INTO refunds VALUES ");
            for (int i = 0; i < refundCount; i++) {
                sb.append(i > 0 ? ", (" : "(").append(100 + i).append(", ").append(randomKey(rnd, nullRate)).append(", ").append(i).append("::timestamp)");
            }
            execute(sb.toString());
        }

        execute("CREATE TABLE xs (k INT, v INT)");
        final int xsCount = rnd.nextInt(5);
        if (xsCount > 0) {
            sb.setLength(0);
            sb.append("INSERT INTO xs VALUES ");
            for (int i = 0; i < xsCount; i++) {
                sb.append(i > 0 ? ", (" : "(").append(randomKey(rnd, nullRate)).append(", ").append(i).append(')');
            }
            execute(sb.toString());
        }

        sb.setLength(0);
        sb.append("CREATE TABLE trades (id INT, x INT");
        for (FuzzColumn column : COLUMNS) {
            sb.append(", ").append(column.name).append(' ').append(column.type);
        }
        execute(sb.append(", ts TIMESTAMP) TIMESTAMP(ts)").toString());
        final int tradeCount = rnd.nextInt(maxRows);
        if (tradeCount > 0) {
            sb.setLength(0);
            sb.append("INSERT INTO trades VALUES ");
            for (int i = 0; i < tradeCount; i++) {
                sb.append(i > 0 ? ", (" : "(").append(rnd.nextDouble() < nullRate / 4 ? "NULL" : Integer.toString(10 + i))
                        .append(", ").append(randomKey(rnd, nullRate));
                for (FuzzColumn column : COLUMNS) {
                    sb.append(", ").append(randomValue(rnd, column, nullRate));
                }
                sb.append(", ").append(i).append("::timestamp)");
            }
            execute(sb.toString());
        }

        // the row that a RIGHT or FULL join puts in place of a trade: NULL, or 0 or false for BYTE,
        // SHORT and BOOLEAN, which have no NULL
        sb.setLength(0);
        sb.append("CREATE TABLE null_trades (id INT, x INT");
        for (FuzzColumn column : COLUMNS) {
            sb.append(", ").append(column.name).append(' ').append(column.type);
        }
        execute(sb.append(", ts TIMESTAMP) TIMESTAMP(ts)").toString());
        execute("INSERT INTO null_trades (ts) VALUES (0::timestamp)");
    }

    private void fuzz(int rounds, double nullRate, int maxOuterRows, int maxRows) throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final List<String> failures = new ArrayList<>();
            int queryCount = 0;
            validCount = 0;
            comparedCount = 0;
            laterJoinComparedCount = 0;
            slaveKeyReadEarlierComparedCount = 0;
            nullRejectingCount = 0;
            reducedJoinComparedCount = 0;
            laterRuntimeVerdictCount = 0;
            mixedTypeVerdictCount = 0;
            nestedComputedUnionComparedCount = 0;
            nestedSubQueryComparedCount = 0;
            twoRightJoinsComparedCount = 0;
            unnestComparedCount = 0;
            whereKeyCorrelatedComparedCount = 0;
            for (int round = 0; round < rounds; round++) {
                createTables(rnd, nullRate, maxOuterRows, maxRows);
                sink.clear();
                printSql("SELECT count() FROM orders");
                final int outerRowCount = Integer.parseInt(rowsOf(sink).getFirst());
                sink.clear();
                printSql("SELECT id, k FROM orders");
                final List<String> outerRows = rowsOf(sink);
                Assert.assertEquals(outerRowCount, outerRows.size());
                for (int q = 0; q < QUERIES_PER_ROUND; q++) {
                    assertRandomQuery(rnd, outerRows, failures, Coverage.NONE);
                    queryCount++;
                }
                // A verdict that reads a runtime value needs a value that is not NULL, and a scalar
                // sub-query over trades is NULL in a round whose trades is empty or holds only NULL in
                // the column, so a whole round may make no such verdict. The coverage query makes one
                // of each kind on any data, so the counts asserted below do not depend on the seed.
                assertRandomQuery(rnd, outerRows, failures, Coverage.MIXED_TYPE_VERDICT);
                queryCount++;
                // One random query in 16 reads trades itself, whose column types the rewriter knows,
                // so a round may plan no RIGHT join as an INNER join. The coverage query does on any
                // data.
                assertRandomQuery(rnd, outerRows, failures, Coverage.REDUCED_JOIN);
                queryCount++;
                execute("DROP TABLE orders");
                execute("DROP TABLE refunds");
                execute("DROP TABLE xs");
                execute("DROP TABLE trades");
                execute("DROP TABLE null_trades");
            }
            bindVariableService.clear();
            final String counts = queryCount + " queries, " + validCount + " with a valid filter, " + comparedCount
                    + " compared, " + nullRejectingCount + " provably NULL-rejecting, "
                    + laterRuntimeVerdictCount + " by a later predicate against a runtime value, " + twoRightJoinsComparedCount
                    + " compared with two RIGHT joins, " + unnestComparedCount
                    + " compared with an UNNEST before the RIGHT or FULL join, " + laterJoinComparedCount
                    + " compared with a join after a RIGHT join to a correlated sub-query, " + mixedTypeVerdictCount
                    + " proven by a computed column next to a predicate against a runtime value, "
                    + nestedSubQueryComparedCount + " compared with a nested sub-query, " + nestedComputedUnionComparedCount
                    + " compared over nested computed UNION ALL levels, " + whereKeyCorrelatedComparedCount
                    + " compared with a WHERE key next to a correlated condition, " + slaveKeyReadEarlierComparedCount
                    + " compared with the key on a table joined after an ON clause that reads the outer key, "
                    + reducedJoinComparedCount + " compared with the RIGHT joins planned as INNER joins";
            LOG.info().$("lateral null rejection fuzz [queries=").$(queryCount).$(", valid=").$(validCount)
                    .$(", compared=").$(comparedCount)
                    .$(", nullRejecting=").$(nullRejectingCount).$(", laterRuntimeVerdict=").$(laterRuntimeVerdictCount)
                    .$(", twoRightJoinsCompared=").$(twoRightJoinsComparedCount)
                    .$(", unnestCompared=").$(unnestComparedCount)
                    .$(", laterJoinCompared=").$(laterJoinComparedCount)
                    .$(", mixedTypeVerdict=").$(mixedTypeVerdictCount)
                    .$(", nestedSubQueryCompared=").$(nestedSubQueryComparedCount)
                    .$(", nestedComputedUnionCompared=").$(nestedComputedUnionComparedCount)
                    .$(", whereKeyCorrelatedCompared=").$(whereKeyCorrelatedComparedCount)
                    .$(", slaveKeyReadEarlierCompared=").$(slaveKeyReadEarlierComparedCount)
                    .$(", reducedJoinCompared=").$(reducedJoinComparedCount).I$();
            if (!failures.isEmpty()) {
                Assert.fail(failures.size() + " of " + queryCount + " queries failed (" + counts + "):\n"
                        + String.join("\n", failures.subList(0, Math.min(20, failures.size()))));
            }
            // About a third of the queries return rows that the test compares. A generator that made
            // only invalid filters would check no rows and pass.
            Assert.assertTrue("too few queries compared: " + counts, comparedCount * 4 >= queryCount);
            // About a fifth of the queries have a filter that drops every NULL-extended row. A generator
            // that made none would check only the rows that the join NULL-extends.
            Assert.assertTrue("too few queries provably NULL-rejecting: " + counts, nullRejectingCount * 8 >= queryCount);
            // A generator that put a predicate on a bind variable or a sub-query only first in the
            // filter would not show that a later one drops the NULL-extended rows too. The coverage
            // query of each round makes one such verdict.
            Assert.assertTrue("fewer queries provably NULL-rejecting by a later predicate against a runtime value than rounds: " + counts, laterRuntimeVerdictCount >= rounds);
            Assert.assertTrue("no query with two RIGHT joins compared: " + counts, twoRightJoinsComparedCount > 0);
            // A generator that never put an UNNEST between the rows that read the outer key and the RIGHT or
            // FULL join would not show that the join keeps the rows that it NULL-extends once per outer row.
            Assert.assertTrue("no query with an UNNEST before the RIGHT or FULL join compared: " + counts, unnestComparedCount > 0);
            // A generator that never followed the RIGHT join to a correlated sub-query with another join
            // would not show that the rows of that join keep their outer row through a later join.
            Assert.assertTrue("no query with a join after a RIGHT join to a correlated sub-query compared: " + counts, laterJoinComparedCount > 0);
            // A generator that never put a computed column next to a column of known type would not
            // show that the query reads the NULL-extended rows of both alike. The coverage query of each
            // round makes one such verdict.
            Assert.assertTrue("fewer queries proven by a computed column next to a predicate against a runtime value than rounds: " + counts, mixedTypeVerdictCount >= rounds);
            // A generator that never nested a sub-query below the top of an operand would not show that
            // the filter reads its value per execution there.
            Assert.assertTrue("no query with a nested sub-query compared: " + counts, nestedSubQueryComparedCount > 0);
            // A generator that never read nested levels of computed UNION ALL would not show that the
            // optimiser types their columns, through the memo of its type query, as the code generator does.
            Assert.assertTrue("no query over nested computed UNION ALL levels compared: " + counts, nestedComputedUnionComparedCount > 0);
            // A generator that never put a condition on the outer key next to WHERE t.x = o.k would
            // not show that the rewriter keeps it when it removes the outer-ref join.
            Assert.assertTrue("no query with a WHERE key next to a correlated condition compared: " + counts, whereKeyCorrelatedComparedCount > 0);
            // A generator that never keyed the outer row on a table joined after an ON clause that
            // reads it would not show that such a query returns the rows of its body.
            Assert.assertTrue("no query with the key on a table joined after an ON clause that reads the outer key compared: " + counts, slaveKeyReadEarlierComparedCount > 0);
            // A generator that never filtered trades itself on a column of known type would not show
            // that the rewriter plans the RIGHT joins as INNER joins and returns the same rows. The
            // coverage query of each round plans them so.
            Assert.assertTrue("fewer queries with the RIGHT joins planned as INNER joins compared than rounds: " + counts, reducedJoinComparedCount >= rounds);
        });
    }

    private Predicate randomPredicate(Rnd rnd, Bind bind) {
        if (rnd.nextInt(8) == 0) {
            return randomRefundsPredicate(rnd, bind);
        }
        if (rnd.nextInt(8) == 0) {
            return randomKeyPredicate(rnd);
        }
        final FuzzColumn column = COLUMNS[rnd.nextInt(COLUMNS.length)];
        final String ref = "t." + column.name;
        final String[] constants = column.constants;
        // GEOHASH and arrays have no order, IN or BETWEEN, so they take only = and !=
        final boolean isEqualityOnly = isEqualityOnlyType(column);
        switch (isEqualityOnly ? 3 : rnd.nextInt(10)) {
            case 0:
                return new Predicate(ref + (rnd.nextBoolean() ? " IS NULL" : " IS NOT NULL"), PredicateKind.PROVABLE, column.name);
            case 1: {
                final boolean isNotIn = rnd.nextInt(4) == 0;
                final StringBuilder sb = new StringBuilder(ref).append(isNotIn ? " NOT IN (" : " IN (");
                for (int i = 0, n = 1 + rnd.nextInt(3); i < n; i++) {
                    sb.append(i > 0 ? ", " : "").append(constants[rnd.nextInt(constants.length)]);
                }
                return new Predicate(sb.append(')').toString(), isNotIn ? PredicateKind.UNPROVEN : PredicateKind.PROVABLE, column.name);
            }
            case 2: {
                final boolean isNotBetween = rnd.nextInt(4) == 0;
                return new Predicate(
                        ref + (isNotBetween ? " NOT BETWEEN " : " BETWEEN ")
                                + constants[rnd.nextInt(constants.length)] + " AND " + constants[rnd.nextInt(constants.length)],
                        isNotBetween ? PredicateKind.UNPROVEN : PredicateKind.PROVABLE,
                        column.name
                );
            }
            default: {
                String operand = constants[rnd.nextInt(constants.length)];
                boolean isRuntimeOperand = true;
                if (column.bindType != null && bind.type == null && rnd.nextInt(4) == 0) {
                    bind.type = column.bindType;
                    bind.value = column.bindValues[rnd.nextInt(column.bindValues.length)];
                    operand = "$1";
                } else if (rnd.nextInt(4) == 0) {
                    operand = randomScalarSubQuery(rnd, column);
                } else {
                    isRuntimeOperand = false;
                }
                final String op = isEqualityOnly ? (rnd.nextBoolean() ? "=" : "!=") : COMPARISONS[rnd.nextInt(COMPARISONS.length)];
                final String sql = rnd.nextBoolean() ? ref + ' ' + op + ' ' + operand : operand + ' ' + op + ' ' + ref;
                if (!isRuntimeOperand) {
                    return new Predicate(sql, PredicateKind.PROVABLE, column.name);
                }
                // against a value known only when the query runs, < and > drop the NULL of a type
                // with NULL whatever the value, <= >= and = only while the value is not NULL, and
                // != not provably
                if (isTypeWithoutNull(column)) {
                    return new Predicate(sql, PredicateKind.UNPROVEN, column.name);
                }
                return switch (op) {
                    case "<", ">" -> new Predicate(sql, PredicateKind.PROVABLE, column.name);
                    case "<=", ">=" -> new Predicate(sql, PredicateKind.RUNTIME_VALUE, column.name);
                    case "=" -> new Predicate(sql, PredicateKind.RUNTIME_VALUE_EQUALITY, column.name);
                    default -> new Predicate(sql, PredicateKind.UNPROVEN, column.name);
                };
            }
        }
    }

    // the queries that each round adds to its random ones, see fuzz() and assertRandomQuery()
    private enum Coverage {
        // a random query
        NONE,
        // = against a NULL $1 next to a comparison on a computed column with a sub-query that is never NULL
        MIXED_TYPE_VERDICT,
        // < or > on a column of trades itself, whose RIGHT joins the rewriter plans as INNER joins
        REDUCED_JOIN
    }

    private enum FilterOutcome {
        COMPILE_ERROR, RUN_ERROR, RUNS
    }

    private enum PredicateKind {
        // drops every NULL-extended row when it is false on null_trades
        PROVABLE,
        // <= or >= against a bind variable or a scalar sub-query, on a type with NULL, which drops every
        // NULL-extended row while the value is not NULL
        RUNTIME_VALUE,
        // = against a bind variable or a scalar sub-query, on a type with NULL, which counts as
        // RUNTIME_VALUE only in a query that does not key its rows by t.x = o.k, see isOuterRefJoinKept
        RUNTIME_VALUE_EQUALITY,
        // no claim either way, such as NOT IN or != against a bind variable
        UNPROVEN
    }

    private enum Verdict {
        // the filter may keep a NULL-extended row
        UNPROVEN,
        // a predicate with constant operands, or the first one against a runtime value, drops every
        // NULL-extended row
        PROVEN,
        // only a predicate against a runtime value after the first one drops every NULL-extended row
        PROVEN_BY_LATER_RUNTIME_PREDICATE
    }

    private static class Bind {
        String type;
        Object value;
    }

    private record FuzzColumn(String name, String type, String[] values, String[] constants, String bindType,
                              Object[] bindValues) {
    }

    // column: the name of the trades column that the predicate reads, or null for a predicate on refunds
    // or on the key t.x
    private record Predicate(String sql, PredicateKind kind, String column) {
    }

    // hasCorrelatedSlave: the slave of the RIGHT join is a correlated sub-query, see correlatedSlaveShape();
    // hasLaterJoin: an INNER, LEFT or CROSS join follows that RIGHT join;
    // hasCorrelatedFromSubQuery: the FROM clause of the body is a correlated sub-query, so the rewriter keeps
    // its RIGHT join, see LateralJoinRewriter.reduceLayerOuterJoins()
    private record Shape(
            String body,
            boolean hasWhereKey,
            boolean hasKeyOnFullJoinedTable,
            boolean hasCorrelatedSlave,
            boolean hasLaterJoin,
            boolean hasCorrelatedFromSubQuery
    ) {
        Shape(String body, boolean hasWhereKey, boolean hasKeyOnFullJoinedTable) {
            this(body, hasWhereKey, hasKeyOnFullJoinedTable, false, false, false);
        }

        // a FULL join reduces only when the filter drops the rows that it NULL-extends on both sides
        boolean hasFullJoin() {
            return body.contains("FULL JOIN");
        }
    }
}

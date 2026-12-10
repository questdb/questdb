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
import io.questdb.test.griffin.fuzz.FuzzTable;
import io.questdb.test.griffin.fuzz.GeneratedQuery;
import io.questdb.test.griffin.fuzz.types.StringType;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.VarcharKeyType;
import io.questdb.test.griffin.fuzz.types.VarcharType;

/**
 * Filters that guard a condition which fails on the rows its guard rejects. Each query holds one or
 * two guarded pairs over a VARCHAR or STRING column, each in one of two forms:
 * <ul>
 *   <li>{@code <guard> AND <thrower>}, the AND form;</li>
 *   <li>{@code <negated guard> OR <thrower>}, the OR form.</li>
 * </ul>
 * The guard is a regex that admits one to six digits, or an {@code =} or {@code IN} over numeric
 * texts, so it admits only values on which the thrower succeeds. The thrower reads the column as a
 * number: a cast to {@code DECIMAL(9, 2)}, or an implicit read as an INT, which fails on any other
 * text, such as the {@code s0} to {@code s5} of {@code vk}. Zero to two conditions that cannot fail
 * ({@code k} and {@code sym} comparisons) join the pairs.
 * <p>
 * The pairs filter a table scan, a CTE over it, a subquery with LIMIT, the null-extended input in
 * the ON clause of a LEFT JOIN, or the output of that join in a WHERE. In the sixth context a LIMIT
 * subquery computes the thrower as a column and the filter above it compares that column, so the
 * filter reads a value that fails when computed on a row that the guard rejects.
 * <p>
 * {@link GeneratedQuery#referenceSql()} spells each pair as a CASE that runs the thrower only where
 * the guard admits the row. Neither query can fail: the guard runs before its thrower, and the other
 * conditions cannot fail. QueryRunner therefore fails a query of this shape that fails where its
 * reference runs, instead of skipping it on the error.
 * <p>
 * The generator takes no bind variables, so the bind form draws the same random sequence.
 */
public final class GuardedFilterClause {
    // The fuzz tables hold fewer rows than this, so the LIMIT keeps every row of its scan and the
    // query returns the same rows on every run.
    private static final String ALL_ROWS_LIMIT = " LIMIT 1000";
    private static final String GUARD_REGEX = "'^[0-9]{1,6}$'";
    private static final String NUMERIC_TEXTS = "('5', '12', '345')";

    private GuardedFilterClause() {
    }

    public static GeneratedQuery generate(Rnd rnd, FuzzTable table, FuzzTable other) {
        final StringSink sql = new StringSink();
        final StringSink reference = new StringSink();
        switch (rnd.nextInt(6)) {
            case 0 -> {
                // WHERE over the table scan.
                final String column = pickColumn(rnd, table);
                final String prefix = "SELECT k, ts FROM " + table.getName() + " WHERE ";
                appendConditions(rnd, prefix, null, column, sql, reference);
            }
            case 1 -> {
                // WHERE over a CTE, which the optimiser pushes into the scan.
                final String column = pickColumn(rnd, table);
                final String prefix = "WITH q AS (SELECT * FROM " + table.getName() + ") SELECT k, ts FROM q WHERE ";
                appendConditions(rnd, prefix, null, column, sql, reference);
            }
            case 2 -> {
                // WHERE over a subquery with LIMIT, which keeps the filter above it.
                final String column = pickColumn(rnd, table);
                final String prefix = "SELECT k, ts FROM (SELECT * FROM " + table.getName() + ALL_ROWS_LIMIT + ") WHERE ";
                appendConditions(rnd, prefix, null, column, sql, reference);
            }
            case 3 -> {
                // ON clause of a LEFT JOIN, over the input it null-extends.
                final String column = pickColumn(rnd, other);
                final String prefix = "SELECT a.k, b.k FROM " + table.getName() + " a LEFT JOIN " + other.getName()
                        + " b ON a.k = b.k AND ";
                appendConditions(rnd, prefix, "b", column, sql, reference);
            }
            case 4 -> {
                // WHERE after a LEFT JOIN, over the input it null-extends.
                final String column = pickColumn(rnd, other);
                final String prefix = "SELECT a.k, b.k FROM " + table.getName() + " a LEFT JOIN " + other.getName()
                        + " b ON a.k = b.k WHERE ";
                appendConditions(rnd, prefix, "b", column, sql, reference);
            }
            default -> appendComputedColumn(rnd, table, sql, reference);
        }
        return new GeneratedQuery(sql.toString(), true).withReference(reference.toString());
    }

    // A LIMIT subquery computes the thrower as column y, and the filter above it compares y behind
    // the guard. Reading y computes it, so the comparison fails on a row the guard rejects.
    private static void appendComputedColumn(Rnd rnd, FuzzTable table, StringSink sql, StringSink reference) {
        final String column = pickColumn(rnd, table);
        final boolean isDecimal = rnd.nextBoolean();
        final String computed = isDecimal ? column + "::DECIMAL(9, 2)" : column + " + 1";
        final String from = "SELECT k FROM (SELECT k, " + column + ", " + computed + " y FROM " + table.getName()
                + ALL_ROWS_LIMIT + ") WHERE ";
        final String comparison = "y > " + rnd.nextInt(10);
        final boolean isOrForm = rnd.nextBoolean();
        final int guardKind = rnd.nextInt(3);
        sql.put(from);
        reference.put(from);
        if (isOrForm) {
            final String negatedGuard = negatedGuard(guardKind, column);
            sql.put(negatedGuard).put(" OR ").put(comparison);
            reference.put("CASE WHEN ").put(negatedGuard).put(" THEN true ELSE ").put(comparison).put(" END");
        } else {
            final String guard = guard(guardKind, column);
            sql.put(guard).put(" AND ").put(comparison);
            reference.put("CASE WHEN ").put(guard).put(" THEN ").put(comparison).put(" ELSE false END");
        }
    }

    private static void appendConditions(Rnd rnd, String prefix, String qualifier, String column, StringSink sql, StringSink reference) {
        sql.put(prefix);
        reference.put(prefix);
        final String target = qualifier != null ? qualifier + '.' + column : column;
        final int pairs = 1 + rnd.nextInt(2);
        final int leaves = rnd.nextInt(3);
        for (int i = 0; i < pairs; i++) {
            if (i > 0) {
                sql.put(" AND ");
                reference.put(" AND ");
            }
            appendPair(rnd, target, sql, reference);
        }
        for (int i = 0; i < leaves; i++) {
            final String leaf = leaf(rnd, qualifier);
            sql.put(" AND ").put(leaf);
            reference.put(" AND ").put(leaf);
        }
    }

    private static void appendPair(Rnd rnd, String column, StringSink sql, StringSink reference) {
        final boolean isOrForm = rnd.nextBoolean();
        final int guardKind = rnd.nextInt(3);
        final String thrower = rnd.nextBoolean()
                ? column + "::DECIMAL(9, 2) > " + rnd.nextInt(10)
                : column + " > " + rnd.nextInt(10);
        if (isOrForm) {
            final String negatedGuard = negatedGuard(guardKind, column);
            sql.put('(').put(negatedGuard).put(" OR ").put(thrower).put(')');
            reference.put("CASE WHEN ").put(negatedGuard).put(" THEN true ELSE ").put(thrower).put(" END");
        } else {
            final String guard = guard(guardKind, column);
            sql.put(guard).put(" AND ").put(thrower);
            reference.put("CASE WHEN ").put(guard).put(" THEN ").put(thrower).put(" ELSE false END");
        }
    }

    private static String guard(int kind, String column) {
        return switch (kind) {
            case 0 -> column + " ~ " + GUARD_REGEX;
            case 1 -> column + " IN " + NUMERIC_TEXTS;
            default -> column + " = '5'";
        };
    }

    // A condition that cannot fail, over k or sym of the given input.
    private static String leaf(Rnd rnd, String qualifier) {
        final String prefix = qualifier != null ? qualifier + '.' : "";
        return switch (rnd.nextInt(4)) {
            case 0 -> prefix + "k > " + rnd.nextInt(10);
            case 1 -> prefix + "k IN (1, 3, 5)";
            case 2 -> prefix + "sym = '" + SymbolType.DOMAIN[rnd.nextInt(SymbolType.DOMAIN.length)] + '\'';
            default -> prefix + "sym IN ('s0', 's2', '5')";
        };
    }

    private static String negatedGuard(int kind, String column) {
        return switch (kind) {
            case 0 -> column + " !~ " + GUARD_REGEX;
            case 1 -> column + " NOT IN " + NUMERIC_TEXTS;
            default -> column + " <> '5'";
        };
    }

    // vk, always present, holds the texts of SymbolType.DOMAIN, among them '5', which the guards
    // admit, and 's0' to 's5', which they reject; the other VARCHAR and STRING columns hold random
    // letters, which every guard rejects.
    private static String pickColumn(Rnd rnd, FuzzTable table) {
        final ObjList<FuzzColumn> columns = table.getColumns();
        final ObjList<String> candidates = new ObjList<>();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final FuzzColumn c = columns.getQuick(i);
            if (c.getType() == VarcharType.INSTANCE || c.getType() == StringType.INSTANCE || c.getType() == VarcharKeyType.INSTANCE) {
                candidates.add(c.getName());
            }
        }
        // The two-in-three draw keeps vk, which the guards sometimes admit, the most frequent target.
        if (candidates.size() == 1 || rnd.nextInt(3) > 0) {
            return "vk";
        }
        return candidates.getQuick(rnd.nextInt(candidates.size()));
    }
}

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

package io.questdb.griffin;

import io.questdb.std.Chars;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public final class SqlHints {
    public static final String ASOF_DENSE_HINT = "asof_dense";
    public static final String ASOF_INDEX_HINT = "asof_index";
    public static final String ASOF_LINEAR_HINT = "asof_linear";
    public static final String ASOF_MEMOIZED_DRIVEBY_HINT = "asof_memoized_driveby";
    public static final String ASOF_MEMOIZED_HINT = "asof_memoized";
    public static final String ENABLE_PRE_TOUCH_HINT = "enable_pre_touch";
    public static final String FORCE_USE_COVERING_HINT = "force_use_covering";
    public static final char HINTS_PARAMS_DELIMITER = ' ';
    /**
     * Fixes the order and the shape of a join: {@code leading(a b c)} probes the hash table of b with a, then that of c
     * with the rows both give, and {@code leading(a (b c))} joins b and c first and builds the hash table that a probes
     * from the result. The left side probes, the right side builds, also for an outer join: {@code leading(b a)} builds a
     * of {@code a LEFT JOIN b}. The inputs the hint does not name join after the ones it names, as the optimiser orders
     * them. {@code table@sub_query} names the input that the join of the SELECT has for a sub-query of EXISTS or IN, by one
     * of its tables and by its {@link #QB_NAME_HINT}; as the left side it probes the rows it filters, which build. A
     * sub-query of EXISTS or IN that the hint does not name joins right after the inputs it reads, or filters the only
     * input it reads; one stays behind an input that a filter of the query makes smaller. Without the hint they join after
     * every input.
     */
    public static final String LEADING_HINT = "leading";
    public static final String MARKOUT_HORIZON_HINT = "markout_horizon";
    /**
     * Forces a CTE or query block to materialize and share its result across readers in the batch engine.
     */
    public static final String MATERIALIZE_HINT = "materialize";
    public static final String NO_COVERING_HINT = "no_covering";
    public static final String NO_INDEX_HINT = "no_index";
    public static final String NO_SYMBOL_PATTERN_INDEX_HINT = "no_symbol_pattern_index";
    /**
     * The most workers that help the thread of the statement, {@code parallel(4)}, on its outermost SELECT; with
     * {@code parallel(1)} that thread runs the statement alone.
     */
    public static final String PARALLEL_HINT = "parallel";
    /**
     * Joins the tables it names, {@code place_group_by(a b)}, and aggregates them for the GROUP BY of the SELECT before
     * the other tables join; the GROUP BY merges the partial results.
     */
    public static final String PLACE_GROUP_BY_HINT = "place_group_by";
    /**
     * Names the SELECT, {@code qb_name(name)}, for the other hints of the statement.
     */
    public static final String QB_NAME_HINT = "qb_name";
    /**
     * Selects the query execution engine for the statement on its outermost SELECT: {@code query_engine(batch)} or
     * {@code query_engine(legacy)}.
     */
    public static final String QUERY_ENGINE_HINT = "query_engine";
    /**
     * Sets the batch engine scan read mode ({@code mmap}, {@code io}, or {@code direct_io}) on the outermost SELECT:
     * statement-wide {@code read_mode(direct_io)}, targeted {@code read_mode(direct_io fact orders)}, or grouped
     * {@code read_mode((io) (direct_io fact@q1) (mmap dim))}.
     */
    public static final String READ_MODE_HINT = "read_mode";
    /**
     * Enables hash join runtime dynamic filter pushdown in the batch engine: bare {@code runtime_filter} or
     * {@code runtime_filter()} enables pushdown for every eligible hash join in scope, {@code runtime_filter(f1 f2 f@sub)}
     * restricts consumers to the named probe targets, and {@code runtime_filter((d1 f) (d2 f))} constrains producer build
     * and consumer probe pairs without changing join order or build side.
     */
    public static final String RUNTIME_FILTER_HINT = "runtime_filter";
    /**
     * Computes the aggregate sub-queries it names, {@code use_window(@name)}, as window functions over the rows of the
     * query around them, which then reads their tables once.
     */
    public static final String USE_WINDOW_HINT = "use_window";

    public static boolean hasHintWithParams(
            @Nullable LowerCaseCharSequenceObjHashMap<CharSequence> hints,
            @NotNull CharSequence hintName,
            @Nullable CharSequence tableNameA,
            @Nullable CharSequence tableNameB
    ) {
        final CharSequence params = hints == null ? null : hints.get(hintName);
        return Chars.containsWordIgnoreCase(params, tableNameA, HINTS_PARAMS_DELIMITER) &&
                Chars.containsWordIgnoreCase(params, tableNameB, HINTS_PARAMS_DELIMITER);
    }

    /**
     * Whether the hint steers the plan of the statement and EXPLAIN tells why the statement ignores it, see
     * {@link io.questdb.griffin.plan.logical.PlanHints}.
     */
    public static boolean isPlanHint(@NotNull CharSequence hintName) {
        return Chars.equalsIgnoreCase(hintName, LEADING_HINT)
                || Chars.equalsIgnoreCase(hintName, PARALLEL_HINT)
                || Chars.equalsIgnoreCase(hintName, PLACE_GROUP_BY_HINT)
                || Chars.equalsIgnoreCase(hintName, QB_NAME_HINT)
                || Chars.equalsIgnoreCase(hintName, QUERY_ENGINE_HINT)
                || Chars.equalsIgnoreCase(hintName, READ_MODE_HINT)
                || Chars.equalsIgnoreCase(hintName, RUNTIME_FILTER_HINT)
                || Chars.equalsIgnoreCase(hintName, USE_WINDOW_HINT);
    }
}

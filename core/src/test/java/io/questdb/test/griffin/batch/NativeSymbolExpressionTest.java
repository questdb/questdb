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

package io.questdb.test.griffin.batch;

import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

/**
 * Compares the operations over symbols of the Rust expression engine with LEGACY's functions, over the
 * dictionary of a table, whose files the engine reads, over dictionaries that a query computes, which it copies, and
 * over the dictionaries of a table that takes new symbols between two reads.
 */
public class NativeSymbolExpressionTest extends AbstractCairoTest {
    private static final String COLUMNS = "sy, sz, late, s, v, c, i, l, ts";
    /**
     * Every pair of the texts, as a symbol and another one, a STRING, a VARCHAR and a CHAR.
     */
    private static final String FILL = """
            INSERT INTO t SELECT a.x, b.x, b.x, a.x::VARCHAR, left(b.x, 1)::CHAR, a.i - 3, b.i - 4, (a.i * 100 + b.i)::TIMESTAMP
            FROM (SELECT x, row_number() OVER () i FROM texts) a CROSS JOIN (SELECT x, row_number() OVER () i FROM texts) b
            """;
    private static final String[] PROJECTIONS = {
            // equality
            "sy = sz, sy != sz, sz = sy, sy = sy, sy != sy",
            "sy = 'ab', sy != 'ab', 'ab' = sy, sy = 'missing', sy != 'missing', sy = '', sy != ''",
            "sy = NULL, sy != NULL, NULL = sy, sy = NULL::STRING, sy = NULL::VARCHAR, sy = NULL::SYMBOL",
            "sy = s, sy != s, s = sy, s != sz",
            "sy = v, sy != v, v = sy, v != sz, sy = 'ab'::VARCHAR",
            "sy = c, sy != c, c = sy, sy = 'a'::CHAR, sy != 'a'::CHAR, sy = 'q'::CHAR",
            "sy = l, sy != l, l = sy, sy = 5, sy != 5, 5 = sy, sy = 0, sy = NULL::LONG",
            "sy = i, sy != i, sy = 5::INT, sy = 5::SHORT, sy = 5::BYTE",
            "sy = 'ab'::SYMBOL, sy != 'missing'::SYMBOL, 'ab'::SYMBOL = s",
            // sets
            "sy IN ('a', 'ab'), sy NOT IN ('a', 'ab'), sy IN ('missing'), sy NOT IN ('missing', 'gone'), sy IN ('a', NULL), sy NOT IN ('a', NULL)",
            "sy IN ('', '5', 'x', 'y', 'z'), sy IN (5, 'ab'), sy IN ('a'::CHAR, 'ab'::VARCHAR), sy IN (NULL)",
            "sy::VARCHAR IN ('ab', 'a'), sy::STRING IN ('ab', NULL)",
            // the text of a symbol
            "length(sy), length(sz) + i, length(sy) = 2, length(sy::STRING), length(sy::VARCHAR), length_bytes(sy::VARCHAR)",
            "sy::STRING, sy::VARCHAR, sy::STRING::VARCHAR, sy::VARCHAR::SYMBOL",
            "left(sy, 1), right(sy, 2), substring(sy, 2), substring(sy, 1, 2), left(sy, i)",
            "sy < sz, sy <= sz, sy > sz, sy >= sz, sy < 'b', sy >= 'b', sy < NULL, sy <= NULL",
            "sy < s, s <= sy, v < sy::VARCHAR, sy >= v",
            // symbols as results
            "sy, sz, late",
            "s::SYMBOL, v::SYMBOL, c::SYMBOL, 'ab'::SYMBOL, NULL::SYMBOL, '5'::SYMBOL",
            "s::SYMBOL = sy, v::SYMBOL != sy, length(s::SYMBOL), s::SYMBOL::STRING, s::SYMBOL IN ('ab', NULL)",
            "CASE WHEN i > 0 THEN sy ELSE sz END, CASE WHEN i > 0 THEN sy END, CASE WHEN i > 0 THEN 'x' ELSE sy END",
            "CASE WHEN i > 0 THEN sy WHEN l > 0 THEN s::SYMBOL ELSE 'none'::SYMBOL END",
            "coalesce(sy, sz), coalesce(sy, 'none'), coalesce(sy, s), coalesce(sy, sz, late, 'none')",
            "CASE sy WHEN 'a' THEN 1 WHEN 'missing' THEN 2 WHEN NULL THEN 3 ELSE 4 END, CASE sy WHEN 'ab' THEN sz ELSE sy END",
            "length(CASE WHEN i > 0 THEN sy ELSE sz END), coalesce(sy, sz) = 'ab', coalesce(sy, sz) = s",
            // a column added to a table that held rows
            "late = sy, late != sy, late = 'ab', late = NULL, late != NULL, late IN ('ab', NULL), length(late), late::VARCHAR, coalesce(late, sy)",
    };

    @Test
    public void testBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison t = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t");
            for (String value : new String[]{"ab", "missing", "", null}) {
                bindVariableService.clear();
                bindVariableService.setStr(0, value);
                bindVariableService.setVarchar(1, value == null ? null : new io.questdb.std.str.Utf8String(value));
                bindVariableService.setChar(2, value == null || value.isEmpty() ? 0 : value.charAt(0));
                bindVariableService.setLong(3, 5);
                t.compare("sy = $1, sy != $1, sy = $2, sy = $3, sy = $4, $1 = sy, late = $1");
                t.compare("sy IN ($1), sy IN ($1, 'a'), sy NOT IN ($1, 'a'), sy IN ($2, 'b', $1), sy IN ($3)");
                t.compare("sy < $1, sy >= $2, coalesce(sy, $1), CASE WHEN i > 0 THEN sy ELSE $1 END, CASE WHEN i > 0 THEN $1 END = sy");
            }
        });
    }

    @Test
    public void testComputedDictionaries() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String source : new String[]{
                    // the dictionaries of two tables
                    "(SELECT * FROM t UNION ALL SELECT * FROM t WHERE i > 2)",
                    // a dictionary that a cast fills as the query runs
                    "(SELECT s::SYMBOL sy, v::SYMBOL sz, late, s, v, c, i, l, ts FROM t UNION ALL SELECT sy, 'one'::SYMBOL, NULL, s, v, c, i, l, ts FROM t)",
                    "(SELECT * FROM t ORDER BY i, l)",
                    "(SELECT first(sy) sy, first(sz) sz, last(late) late, s, max(v) v, max(c) c, max(i) i, max(l) l, max(ts) ts FROM t GROUP BY s)",
            }) {
                final NativeExpressionComparison t = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, source);
                for (String projection : PROJECTIONS) {
                    t.compare(projection);
                }
            }
        });
    }

    @Test
    public void testCursor() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison t = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t");
            t.compare("sy IN (SELECT sz FROM t WHERE i > 2), sy NOT IN (SELECT sz FROM t WHERE l > 2)");
            t.compare("sy IN (SELECT s FROM t WHERE s = 'ab'), sy NOT IN (SELECT v FROM t WHERE s = 'ab')");
            t.compare("sy IN (SELECT s FROM t WHERE i > 100), sy NOT IN (SELECT s FROM t WHERE i > 100)");
            t.compare("sy IN (SELECT NULL FROM t), sy NOT IN (SELECT NULL FROM t), sy IN (SELECT NULL::STRING)");
        });
    }

    @Test
    public void testGrowingDictionary() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison t = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t");
            for (int i = 0; i < 3; i++) {
                t.compare("sy, sy = 'new0', sy = 'new1', sy IN ('new1', 'new2'), length(sy), sy = sz, coalesce(sy, 'new1')");
                execute("INSERT INTO t VALUES ('new" + i + "', 'new" + i + "', 'new" + i + "', 'new" + i + "', 'n', 1, 1, 86400000000, 'new" + i + "')");
            }
            execute("ALTER TABLE t DROP COLUMN late");
            execute("TRUNCATE TABLE t");
            execute("INSERT INTO t VALUES ('new2', 'new1', 'new1', 'new2', 'n', 1, 1, 0), (NULL, 'new2', NULL, NULL, NULL, 1, 1, 0)");
            new NativeExpressionComparison(sqlExecutionContext, "sy, sz, s, v, c, i, l, ts", "t")
                    .compare("sy, sy = 'new0', sy = 'new1', sy IN ('new1', 'new2'), length(sy), sy = sz, coalesce(sy, 'new1')");
        });
    }

    @Test
    public void testLargeDictionary() throws Exception {
        assertMemoryLeak(() -> {
            // more keys than a batch has rows, and a list that takes a set of its own
            execute("CREATE TABLE big AS (SELECT ('s' || (x * 7919 % 200_000))::SYMBOL sy, ('s' || x % 300)::SYMBOL sz, x l FROM long_sequence(100_000))");
            final StringSink list = new StringSink();
            for (int i = 0; i < 500; i++) {
                list.put(i == 0 ? "" : ", ").put("'s").put(i * 13).put('\'');
            }
            final NativeExpressionComparison t = new NativeExpressionComparison(sqlExecutionContext, "sy, sz, l", "big");
            t.compare("sy IN (" + list + "), sz IN (" + list + ")");
            t.compare("sy = 's7919', length(sy), length(sz), sz = sy, sy::VARCHAR, left(sz, 2), coalesce(sy, sz)");
        });
    }

    @Test
    public void testTableDictionary() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final NativeExpressionComparison t = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t");
            for (String projection : PROJECTIONS) {
                t.compare(projection);
            }
            t.compare("nullif(sy, sz), nullif(sy, 'ab'), nullif(sy, NULL)");
        });
    }

    private void createTable() throws Exception {
        execute("CREATE TABLE texts AS (SELECT NULL::STRING x UNION ALL SELECT '' UNION ALL SELECT 'a' UNION ALL SELECT 'ab' UNION ALL"
                + " SELECT 'b' UNION ALL SELECT '5' UNION ALL SELECT '-1' UNION ALL SELECT 'a longer text, past any prefix' UNION ALL SELECT '\u0436\u4e00\ud83d\ude00')");
        execute("CREATE TABLE t (sy SYMBOL, sz SYMBOL, s STRING, v VARCHAR, c CHAR, i INT, l LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute(FILL);
        execute("ALTER TABLE t ADD COLUMN late SYMBOL");
        execute("INSERT INTO t SELECT sz, sy, s, v, c, i, l, ts + 43200000000, sy FROM t WHERE l != 0");
    }
}

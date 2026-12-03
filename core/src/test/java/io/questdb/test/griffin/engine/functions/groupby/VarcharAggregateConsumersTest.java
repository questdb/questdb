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

package io.questdb.test.griffin.engine.functions.groupby;

import io.questdb.PropertyKey;
import io.questdb.test.AbstractCairoTest;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;

/**
 * Consumers that read a VARCHAR through {@code Utf8Sequence.ptr()} receive the text of a VARCHAR
 * aggregate's result. The aggregates keep their result in group-by memory behind a header, and
 * {@code ptr()} must address the first byte of the text, not the header. Each test drives one
 * such consumer through SQL:
 * <ul>
 *     <li>an outer GROUP BY keyed on the aggregate, which hashes and copies the key in
 *     {@code UnorderedVarcharMap} on its deferred-copy path;</li>
 *     <li>a hash JOIN on the aggregate, whose key map takes {@code UnorderedVarcharMap}'s
 *     defensive-copy path;</li>
 *     <li>{@code regexp_replace} with a single-group ASCII pattern, which matches over a view of
 *     the bytes at {@code ptr()}.</li>
 * </ul>
 * The input is either the column itself, which {@code first}, {@code last} and {@code arg_max}
 * reference in place (native partitions give stable values), or a cast that yields an unstable
 * value, which they copy. {@code min}, {@code max} and {@code mode} always copy.
 */
@RunWith(Parameterized.class)
public class VarcharAggregateConsumersTest extends AbstractCairoTest {
    private static final String BARCLAYS = "BARCLAYS BANK PLC IPATH BLOOMBERG";
    private static final String STATE = "STATE STREET SPDR PORTFOLIO S&";
    // Each aggregate, with the value it gives key 'a'. Every other key has a single row, so every
    // aggregate gives that row's value.
    private static final String[][] AGGREGATES = {
            {"first(%s)", STATE},
            {"first_not_null(%s)", STATE},
            {"max(%s)", STATE},
            {"arg_max(%s, n)", STATE},
            {"arg_max(%s, n::INT)", STATE},
            {"arg_max(%s, n::DOUBLE)", STATE},
            {"last(%s)", BARCLAYS},
            {"last_not_null(%s)", BARCLAYS},
            {"min(%s)", BARCLAYS},
            {"mode(%s)", BARCLAYS},
            {"arg_max(%s, ts)", BARCLAYS},
    };
    private final String input;
    private final boolean isParallel;

    public VarcharAggregateConsumersTest(boolean isParallel, String input) {
        this.isParallel = isParallel;
        this.input = input;
    }

    @Parameterized.Parameters(name = "parallel={0}, input={1}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {false, "v"},
                {false, "v::STRING::VARCHAR"},
                {true, "v"},
                {true, "v::STRING::VARCHAR"},
        });
    }

    @Override
    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, String.valueOf(isParallel));
        super.setUp();
    }

    @Test
    public void testHashJoinOnAggregate() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String[] aggregate : AGGREGATES) {
                final String agg = String.format(aggregate[0], input);
                // The outer filter drops the NULL value, so the expected pairs depend only on equal
                // text. It filters the aggregate, so the inner GROUP BY scans the whole table and
                // runs in parallel when enabled.
                final String subquery = "(SELECT k, " + agg + " r FROM t)";
                final String expected = STATE.equals(aggregate[1])
                        ? """
                        ak\tbk
                        a\ta
                        a\tc
                        b\tb
                        c\ta
                        c\tc
                        d\td
                        d\te
                        e\td
                        e\te
                        f\tf
                        g\tg
                        h\th
                        j\tj
                        """
                        : """
                        ak\tbk
                        a\ta
                        a\tb
                        b\ta
                        b\tb
                        c\tc
                        d\td
                        d\te
                        e\td
                        e\te
                        f\tf
                        g\tg
                        h\th
                        j\tj
                        """;
                assertQuery("SELECT a.k ak, b.k bk FROM " + subquery + " a JOIN " + subquery + " b ON a.r = b.r WHERE a.r IS NOT NULL ORDER BY ak, bk")
                        .noLeakCheck()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testMinMaxAfterLeadingNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u (k SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // Key 'a' starts with NULL, so min and max store their value only at its second row.
            execute("""
                    INSERT INTO u VALUES
                        ('a', NULL, '2024-01-01T00:00:00.000000Z'),
                        ('a', 'BARCLAYS BANK PLC IPATH BLOOMBERG', '2024-01-01T01:00:00.000000Z'),
                        ('b', 'BARCLAYS BANK PLC IPATH BLOOMBERG', '2024-01-01T02:00:00.000000Z')
                    """);
            for (String aggregate : new String[]{"min(%s)", "max(%s)"}) {
                final String agg = String.format(aggregate, input);
                assertQuery("SELECT r, count() c FROM (SELECT k, " + agg + " r FROM u) ORDER BY r")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                r\tc
                                BARCLAYS BANK PLC IPATH BLOOMBERG\t2
                                """);
            }
        });
    }

    @Test
    public void testOuterGroupByOnAggregate() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String[] aggregate : AGGREGATES) {
                final String agg = String.format(aggregate[0], input);
                // Equal values must fall into one group: keys a and c share STATE, keys a and b
                // share BARCLAYS, keys d and e share an inlined value. Key j's value, of the same
                // length, forms a group of its own.
                final String expected = STATE.equals(aggregate[1])
                        ? """
                        r\tis_null\tc
                        \tfalse\t1
                        BARCLAYS BANK PLC IPATH BLOOMBERG\tfalse\t1
                        STATE STREET SPDR PORTFOLIO S&\tfalse\t2
                        mint\tfalse\t1
                        tiny\tfalse\t2
                        ñ\tfalse\t1
                        привет, мир\tfalse\t1
                        \ttrue\t1
                        """
                        : """
                        r\tis_null\tc
                        \tfalse\t1
                        BARCLAYS BANK PLC IPATH BLOOMBERG\tfalse\t2
                        STATE STREET SPDR PORTFOLIO S&\tfalse\t1
                        mint\tfalse\t1
                        tiny\tfalse\t2
                        ñ\tfalse\t1
                        привет, мир\tfalse\t1
                        \ttrue\t1
                        """;
                assertQuery("SELECT r, r IS NULL is_null, c FROM (SELECT r, count() c FROM (SELECT k, " + agg + " r FROM t)) ORDER BY is_null, r")
                        .noLeakCheck()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testRegexpReplaceSingleGroupOverAggregate() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String[] aggregate : AGGREGATES) {
                final String agg = String.format(aggregate[0], input);
                // '^([^ ]+).*$' with '$1' keeps the first space-delimited word. The empty value
                // has no match and stays empty; NULL stays NULL. Both print as empty.
                final String firstWordOfA = STATE.equals(aggregate[1]) ? "STATE" : "BARCLAYS";
                assertQuery("SELECT k, regexp_replace(" + agg + ", '^([^ ]+).*$', '$1') r FROM t ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("k\tr\n" +
                                "a\t" + firstWordOfA + "\n" +
                                """
                                        b\tBARCLAYS
                                        c\tSTATE
                                        d\ttiny
                                        e\ttiny
                                        f\tпривет,
                                        g\tñ
                                        h\t
                                        i\t
                                        j\tmint
                                        """);
            }
        });
    }

    private static void createTable() throws Exception {
        execute("CREATE TABLE t (k SYMBOL INDEX, v VARCHAR, n LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        // Key 'a' spans three partitions. The other keys cover a repeated long value, a repeated
        // value short enough to be inlined, long and short multi-byte UTF-8, empty and NULL.
        // Key 'j' holds a different value with the same byte length as the repeated inlined one,
        // so equal length never makes two keys equal.
        execute("""
                INSERT INTO t VALUES
                    ('a', 'STATE STREET SPDR PORTFOLIO S&', 3, '2024-01-01T00:00:00.000000Z'),
                    ('a', 'BARCLAYS BANK PLC IPATH BLOOMBERG', 1, '2024-01-02T00:00:00.000000Z'),
                    ('a', 'BARCLAYS BANK PLC IPATH BLOOMBERG', 2, '2024-01-03T00:00:00.000000Z'),
                    ('b', 'BARCLAYS BANK PLC IPATH BLOOMBERG', 1, '2024-01-03T01:00:00.000000Z'),
                    ('c', 'STATE STREET SPDR PORTFOLIO S&', 1, '2024-01-03T02:00:00.000000Z'),
                    ('d', 'tiny', 1, '2024-01-03T03:00:00.000000Z'),
                    ('e', 'tiny', 1, '2024-01-03T04:00:00.000000Z'),
                    ('f', 'привет, мир', 1, '2024-01-03T05:00:00.000000Z'),
                    ('g', 'ñ', 1, '2024-01-03T06:00:00.000000Z'),
                    ('h', '', 1, '2024-01-03T07:00:00.000000Z'),
                    ('i', NULL, 1, '2024-01-03T08:00:00.000000Z'),
                    ('j', 'mint', 1, '2024-01-03T09:00:00.000000Z')
                """);
    }
}

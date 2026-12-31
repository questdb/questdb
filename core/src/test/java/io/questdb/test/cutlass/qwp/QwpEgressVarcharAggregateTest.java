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

package io.questdb.test.cutlass.qwp;

import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * VARCHAR results of GROUP BY aggregates arrive over QWP egress as their text. The server copies
 * a VARCHAR cell from the address {@code Utf8Sequence.ptr()} returns, so the aggregates' result
 * holders must return the address of the first byte of the text, not of their header.
 * <p>
 * Every aggregate runs over the column itself, which {@code first}, {@code last} and
 * {@code arg_max} reference in place, and over a cast that yields an unstable value, which they
 * copy. {@code min}, {@code max} and {@code mode} always copy. The query shapes are keyed, keyed
 * with a filter on the indexed key, and non-keyed.
 */
public class QwpEgressVarcharAggregateTest extends AbstractReusedServerQwpEgressTest {
    private static final String BARCLAYS = "BARCLAYS BANK PLC IPATH BLOOMBERG";
    private static final String[] INPUTS = {"v", "v::STRING::VARCHAR"};
    private static final String STATE = "STATE STREET SPDR PORTFOLIO S&";
    // Aggregates that give key 'a' its first value (STATE), then those that give its last value
    // (BARCLAYS). Every other key has a single row, so every aggregate gives that row's value.
    private static final String[] AGGREGATES_FIRST_VALUE = {
            "first(%s)", "first_not_null(%s)", "max(%s)", "arg_max(%s, n)", "arg_max(%s, n::INT)", "arg_max(%s, n::DOUBLE)"
    };
    private static final String[] AGGREGATES_LAST_VALUE = {
            "last(%s)", "last_not_null(%s)", "min(%s)", "mode(%s)", "arg_max(%s, ts)"
    };

    @Test
    public void testVarcharAggregatesRoundTrip() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startEgressServer()) {
                serverMain.execute("CREATE TABLE t (k SYMBOL INDEX, v VARCHAR, n LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY MONTH WAL");
                // Key 'a' spans two partitions. The other keys cover a long value, a value short
                // enough to be inlined, long and short multi-byte UTF-8, empty and NULL. The last
                // row of the table is 'tiny'.
                serverMain.execute("""
                        INSERT INTO t VALUES
                            ('a', 'STATE STREET SPDR PORTFOLIO S&', 3, '2024-01-01T00:00:00.000000Z'),
                            ('a', 'BARCLAYS BANK PLC IPATH BLOOMBERG', 1, '2024-01-02T00:00:00.000000Z'),
                            ('a', 'BARCLAYS BANK PLC IPATH BLOOMBERG', 2, '2024-02-01T00:00:00.000000Z'),
                            ('b', 'BARCLAYS BANK PLC IPATH BLOOMBERG', 1, '2024-02-01T01:00:00.000000Z'),
                            ('h', '', 1, '2024-02-01T02:00:00.000000Z'),
                            ('i', NULL, 1, '2024-02-01T03:00:00.000000Z'),
                            ('f', 'привет, мир', 1, '2024-02-01T04:00:00.000000Z'),
                            ('g', 'ñ', 1, '2024-02-01T05:00:00.000000Z'),
                            ('e', 'tiny', 1, '2024-02-01T06:00:00.000000Z')
                        """);
                serverMain.awaitTable("t");

                final String aggregates = aggregateList();
                try (QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();

                    final List<String> keyed = new ArrayList<>();
                    keyed.add(expectedRow("a", STATE, BARCLAYS));
                    keyed.add(expectedRow("b", BARCLAYS, BARCLAYS));
                    keyed.add(expectedRow("e", "tiny", "tiny"));
                    keyed.add(expectedRow("f", "привет, мир", "привет, мир"));
                    keyed.add(expectedRow("g", "ñ", "ñ"));
                    keyed.add(expectedRow("h", "", ""));
                    keyed.add(expectedRow("i", null, null));
                    assertRows(keyed, client, "SELECT k, " + aggregates + " FROM t GROUP BY k");

                    assertRows(
                            List.of(expectedRow("a", STATE, BARCLAYS)),
                            client,
                            "SELECT k, " + aggregates + " FROM t WHERE k = 'a' GROUP BY k"
                    );

                    // Over the whole table: first is STATE and the largest n is STATE's; max is
                    // the multi-byte value, whose lead byte is the highest. last and the latest
                    // ts are 'tiny'; min is the empty value (min skips NULL); mode is BARCLAYS.
                    final StringBuilder nonKeyed = new StringBuilder();
                    for (int i = 0; i < INPUTS.length; i++) {
                        appendValue(nonKeyed, STATE);
                        appendValue(nonKeyed, STATE);
                        appendValue(nonKeyed, "привет, мир");
                        appendValue(nonKeyed, STATE);
                        appendValue(nonKeyed, STATE);
                        appendValue(nonKeyed, STATE);
                        appendValue(nonKeyed, "tiny");
                        appendValue(nonKeyed, "tiny");
                        appendValue(nonKeyed, "");
                        appendValue(nonKeyed, BARCLAYS);
                        appendValue(nonKeyed, "tiny");
                    }
                    assertRows(List.of(nonKeyed.substring(1)), client, "SELECT " + aggregates + " FROM t");
                }
            }
        });
    }

    private static String aggregateList() {
        final StringBuilder sb = new StringBuilder();
        for (String input : INPUTS) {
            for (String aggregate : AGGREGATES_FIRST_VALUE) {
                sb.append(sb.isEmpty() ? "" : ", ").append(String.format(aggregate, input));
            }
            for (String aggregate : AGGREGATES_LAST_VALUE) {
                sb.append(", ").append(String.format(aggregate, input));
            }
        }
        return sb.toString();
    }

    private static void appendValue(StringBuilder row, @Nullable String value) {
        row.append('|');
        if (value == null) {
            row.append("null");
        } else {
            row.append('\'').append(value).append('\'');
        }
    }

    /**
     * Runs {@code sql} and asserts its rows, sorted as text, equal {@code expected}. Every column
     * must arrive as VARCHAR, except a leading SYMBOL key.
     */
    private static void assertRows(List<String> expected, QwpQueryClient client, String sql) {
        final List<String> rows = new ArrayList<>();
        final long[] totalRows = {-1};
        client.execute(sql, new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                final StringBuilder row = new StringBuilder();
                for (int r = 0; r < batch.getRowCount(); r++) {
                    row.setLength(0);
                    for (int c = 0; c < batch.getColumnCount(); c++) {
                        final byte wireType = batch.getColumnWireType(c);
                        if (wireType != QwpConstants.TYPE_SYMBOL || c > 0) {
                            Assert.assertEquals(sql + " [column=" + c + ']', QwpConstants.TYPE_VARCHAR, wireType);
                        }
                        appendValue(row, batch.isNull(c, r) ? null : batch.getString(c, r));
                    }
                    rows.add(row.substring(1));
                }
            }

            @Override
            public void onEnd(long total) {
                totalRows[0] = total;
            }

            @Override
            public void onError(byte status, String message) {
                Assert.fail("[" + sql + "] " + message);
            }
        });
        Assert.assertEquals(sql, rows.size(), totalRows[0]);
        Collections.sort(rows);
        Assert.assertEquals(sql, String.join("\n", expected), String.join("\n", rows));
    }

    /**
     * The row a keyed query returns for {@code key}: for each input, the aggregates that give
     * the key's first value, then those that give its last value.
     */
    private static String expectedRow(String key, @Nullable String firstValue, @Nullable String lastValue) {
        final StringBuilder row = new StringBuilder();
        row.append('\'').append(key).append('\'');
        for (int i = 0; i < INPUTS.length; i++) {
            for (int j = 0; j < AGGREGATES_FIRST_VALUE.length; j++) {
                appendValue(row, firstValue);
            }
            for (int j = 0; j < AGGREGATES_LAST_VALUE.length; j++) {
                appendValue(row, lastValue);
            }
        }
        return row.toString();
    }
}

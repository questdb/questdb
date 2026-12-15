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

package io.questdb.test.cutlass.http;

import io.questdb.PropertyKey;
import io.questdb.client.Sender;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.time.temporal.ChronoUnit;

/**
 * Ingests through the real ILP over HTTP and QWP clients into a server whose network workers
 * yield after every receive ({@code http.recv.time.slice=0}), so each request body and each
 * QWP stream resumes across many dispatcher turns. Every row must land.
 */
public class HttpRecvTimeSliceBootstrapTest extends AbstractBootstrapTest {
    private static final int ROW_COUNT = 100_000;

    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @Test
    public void testIngestionWithOneReceivePerTurn() throws Exception {
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_RECV_TIME_SLICE.getEnvVarName(), "0",
                    // A small receive buffer splits each stream into many receives. It still has to
                    // hold the QWP client's default batch.
                    PropertyKey.HTTP_RECV_BUFFER_SIZE.getEnvVarName(), "262144"
            )) {
                Assert.assertEquals(0, serverMain.getConfiguration().getHttpServerConfiguration().getRecvTimeSliceMillis());
                final int httpPort = serverMain.getHttpServerPort();

                // one request whose body is far larger than the receive buffer
                try (Sender sender = Sender.fromConfig("http::addr=127.0.0.1:" + httpPort + ";auto_flush=off;")) {
                    sendRows(sender, "ilp_http");
                }
                try (Sender sender = Sender.fromConfig("ws::addr=127.0.0.1:" + httpPort + ";")) {
                    sendRows(sender, "qwp_ws");
                }

                // sum of v over 0 .. ROW_COUNT - 1
                final long expectedSum = (long) ROW_COUNT * (ROW_COUNT - 1) / 2;
                for (String table : new String[]{"ilp_http", "qwp_ws"}) {
                    serverMain.awaitTable(table);
                    serverMain.assertSql(
                            "SELECT count(), sum(v), count_distinct(s) FROM " + table,
                            "count\tsum\tcount_distinct\n" + ROW_COUNT + '\t' + expectedSum + "\t10\n"
                    );
                }
            }
        });
    }

    private static void sendRows(Sender sender, String table) {
        for (int i = 0; i < ROW_COUNT; i++) {
            sender.table(table)
                    .symbol("s", "sym" + i % 10)
                    .longColumn("v", i)
                    .stringColumn("pad", "a string that makes each row a few dozen bytes longer")
                    .at(1_700_000_000_000_000L + i, ChronoUnit.MICROS);
        }
        sender.flush();
    }
}

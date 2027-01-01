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

package io.questdb.test.cutlass.line.tcp;

import io.questdb.cairo.TableWriter;
import io.questdb.network.NetworkFacadeImpl;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static io.questdb.test.tools.TestUtils.assertEventually;

public class LineTcpBusyTableTest extends AbstractLineTcpReceiverTest {

    @Test
    public void testBusyNonWalTableDoesNotStallOtherConnections() throws Exception {
        // The only IO worker reads the line of the busy table, so it has tried the table's writer before it reads
        // the next connection.
        final CountDownLatch busyLineRead = new CountDownLatch(1);
        nf = new NetworkFacadeImpl() {
            @Override
            public int recvRaw(long fd, long buffer, int bufferLen) {
                final int read = super.recvRaw(fd, buffer, bufferLen);
                if (read > 0) {
                    busyLineRead.countDown();
                }
                return read;
            }
        };
        runInContext((_) -> {
            execute("CREATE TABLE busy (x LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE other (x LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
            try (Socket busySocket = newSocket()) {
                try (TableWriter ignore = getWriter("busy")) {
                    sendToSocket(busySocket, "busy x=1i 1465839830100400000\n");
                    Assert.assertTrue(busyLineRead.await(30, TimeUnit.SECONDS));
                    send("other", WAIT_ENGINE_TABLE_RELEASE, () -> {
                        try (Socket otherSocket = newSocket()) {
                            sendToSocket(otherSocket, "other x=2i 1465839830100400000\n");
                            otherSocket.halfCloseAndAwaitServerClose(30_000);
                        }
                    });
                    drainWalQueue();
                    assertRow("other", 2);
                }
                // The line of the busy table waited for the writer.
                assertEventually(() -> assertRow("busy", 1));
            }
        });
    }

    private void assertRow(String table, long x) throws Exception {
        assertQuery("SELECT x, timestamp FROM " + table)
                .noLeakCheck()
                .timestamp("timestamp")
                .expectSize()
                .returns("x\ttimestamp\n" + x + "\t2016-06-13T17:43:50.100400Z\n");
    }
}

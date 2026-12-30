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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.DefaultDdlListener;
import io.questdb.cairo.TableToken;
import io.questdb.client.Sender;
import io.questdb.cutlass.line.tcp.LineTcpConnectionContext;
import io.questdb.cutlass.line.tcp.LineTcpMeasurementScheduler;
import io.questdb.log.LogFactory;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.time.temporal.ChronoUnit;

public class LineTcpRefusedColumnTest extends AbstractLineTcpReceiverTest {
    private static final LogCapture capture = new LogCapture();

    @Before
    @Override
    public void setUp() {
        LogFactory.enableGuaranteedLogging(LineTcpConnectionContext.class);
        LogFactory.enableGuaranteedLogging(LineTcpMeasurementScheduler.class);
        super.setUp();
        capture.start();
    }

    @After
    @Override
    public void tearDown() throws Exception {
        engine.setDdlListener(DefaultDdlListener.INSTANCE);
        LogFactory.disableGuaranteedLogging(LineTcpConnectionContext.class);
        LogFactory.disableGuaranteedLogging(LineTcpMeasurementScheduler.class);
        capture.stop();
        super.tearDown();
    }

    /**
     * A new column the table refuses, as one a lake export cannot hold, is the sender's bad data: the line is refused
     * with an error, not as a server fault, and the rows before it stay.
     */
    @Test
    public void testRefusedColumnIsNotAServerFault() throws Exception {
        runInContext(r -> {
            execute("CREATE TABLE refusing (a LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void checkColumnAllowed(TableToken tableToken, short command, CharSequence columnName, int columnType) {
                    throw CairoException.schemaMismatch().put("column refused [columnName=").put(columnName).put(']');
                }
            });
            try (Sender sender = Sender.builder(Sender.Transport.TCP).address("127.0.0.1").port(bindPort).build()) {
                sender.table("refusing").longColumn("a", 1).at(1_000_000L, ChronoUnit.MICROS);
                sender.table("refusing").longColumn("a", 2).longColumn("b", 3).at(2_000_000L, ChronoUnit.MICROS);
                sender.flush();
            }
            capture.waitFor("] could not process line data 1 [table=refusing");
            capture.drain();
            capture.assertLogged("could not write ILP message [tableName=refusing, error=column refused [columnName=b]]");
            capture.assertNotLogged("could not write ILP message to WAL");
            capture.assertNotLogged("closing writer because of error");
            // The server commits the rows before the refused line as it closes the connection.
            TestUtils.assertEventually(() -> {
                drainWalQueue();
                assertTable("""
                        a\tts
                        1\t1970-01-01T00:00:01.000000Z
                        """, "refusing");
            }, 20);
        });
    }
}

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

package io.questdb.test.cutlass.websocket;

import io.questdb.PropertyKey;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.test.cutlass.websocket.QwpIngressWireHarness.*;

/**
 * QWP ingress limits table and column names by {@code cairo.max.file.name.length},
 * like the other ingestion paths, not by a fixed 127 bytes.
 */
public class QwpIngressNameLengthTest extends AbstractCairoTest {
    // Above the 127-byte default; tests use it for table or column separately
    // so WAL and partition paths stay under Windows MAX_PATH (259).
    private static final int LONG_NAME_LENGTH = 140;

    @Test
    public void testColumnNameLongerThanDefaultLimitAccepted() throws Exception {
        assertLongNameAccepted("t", "c".repeat(LONG_NAME_LENGTH));
    }

    @Test
    public void testColumnNameOverConfiguredLimitRejected() throws Exception {
        setProperty(PropertyKey.CAIRO_MAX_FILE_NAME_LENGTH, 255);
        assertMemoryLeak(() -> {
            try (QwpIngressTestConnection connection = new QwpIngressTestConnection(
                    engine,
                    configuration,
                    RECV_BUFFER_SIZE,
                    createMaskedFrame(WebSocketOpcode.BINARY, qwpMessage(tableBlockWithColumn("t", 1, "c".repeat(256), 2, 1_000_000)))
            )) {
                connection.deliverFrames(1);
                Assert.assertTrue(indexOfBinaryFrame(connection.sentFrames(), QwpConstants.STATUS_PARSE_ERROR, 0) >= 0);
            }
            Assert.assertNull(engine.getTableTokenIfExists("t"));
        });
    }

    @Test
    public void testTableNameLongerThanDefaultLimitAccepted() throws Exception {
        assertLongNameAccepted("t".repeat(LONG_NAME_LENGTH), "c");
    }

    @Test
    public void testTableNameOverConfiguredLimitRejected() throws Exception {
        setProperty(PropertyKey.CAIRO_MAX_FILE_NAME_LENGTH, 255);
        assertMemoryLeak(() -> {
            final String table = "t".repeat(256);
            try (QwpIngressTestConnection connection = new QwpIngressTestConnection(
                    engine,
                    configuration,
                    RECV_BUFFER_SIZE,
                    createMaskedFrame(WebSocketOpcode.BINARY, qwpMessage(tableBlockWithColumn(table, 1, "c", 2, 1_000_000)))
            )) {
                connection.deliverFrames(1);
                Assert.assertTrue(indexOfBinaryFrame(connection.sentFrames(), QwpConstants.STATUS_PARSE_ERROR, 0) >= 0);
            }
            Assert.assertNull(engine.getTableTokenIfExists(table));
        });
    }

    private void assertLongNameAccepted(String table, String column) throws Exception {
        setProperty(PropertyKey.CAIRO_MAX_FILE_NAME_LENGTH, 255);
        assertMemoryLeak(() -> {
            try (QwpIngressTestConnection connection = new QwpIngressTestConnection(
                    engine,
                    configuration,
                    RECV_BUFFER_SIZE,
                    createMaskedFrame(WebSocketOpcode.BINARY, qwpMessage(tableBlockWithColumn(table, 1, column, 2, 1_000_000)))
            )) {
                connection.deliverFrames(1);
                Assert.assertEquals(0, QwpIngressTestConnection.maxCumulativeOkAck(connection.sentFrames()));
            }
            drainWalQueue();
            assertQuery("SELECT v, \"" + column + "\" FROM \"" + table + "\"")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\t" + column + "\n1\t2\n");
        });
    }
}

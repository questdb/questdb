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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.client.cutlass.qwp.client.GlobalSymbolDictionary;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketEncoder;
import io.questdb.client.cutlass.qwp.protocol.QwpTableBuffer;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.line.tcp.DefaultColumnTypes;
import io.questdb.cutlass.qwp.protocol.QwpColumnDef;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.server.QwpIngressProcessorState;
import io.questdb.cutlass.qwp.server.QwpTudCache;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

public class QwpMalformedUtf8TableNameTest extends AbstractCairoTest {

    @Test
    public void testDirectTudCacheRejectsMalformedUtf8TableName() throws Exception {
        assertMemoryLeak(() -> {
            final LineHttpProcessorConfiguration lineConfig = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            final DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            final ObjList<QwpColumnDef> schema = new ObjList<>();
            schema.add(new QwpColumnDef("val", QwpConstants.TYPE_LONG));
            schema.add(new QwpColumnDef("ts", QwpConstants.TYPE_TIMESTAMP));

            final Utf8String malformedName = new Utf8String(new byte[]{'t', '1', (byte) 0xE9}, false);

            try (QwpTudCache cache = new QwpTudCache(engine, true, true, defaultColumnTypes, PartitionBy.DAY)) {
                assertMalformedTableNameRejected(cache, malformedName, schema);
                Assert.assertNull("malformed table name must not auto-create truncated table", engine.getTableTokenIfExists("t1"));
                Assert.assertNull("malformed table name must not be cached", cache.getCachedTableUpdateDetails(malformedName));

                // Pre-create "t1" and confirm malformed "t1\xE9" still fails rather than resolving to "t1".
                execute("CREATE TABLE t1 (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                assertMalformedTableNameRejected(cache, malformedName, schema);
                Assert.assertNull("malformed table name must not be cached after pre-existing table", cache.getCachedTableUpdateDetails(malformedName));
            }
        });
    }

    @Test
    public void testIngressStateRejectsMalformedUtf8TableNameWithoutCreatingOrWritingTruncatedTable() throws Exception {
        assertMemoryLeak(() -> {
            final LineHttpProcessorConfiguration lineConfig = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                sendMalformedTableNameFrame(state, "t1", 42L, 1_000_000L);
                Assert.assertEquals(QwpIngressProcessorState.Status.PARSE_ERROR, state.getStatus());
                TestUtils.assertContains(state.getErrorText(), "invalid UTF8 in table name");
                TestUtils.assertContains(state.getErrorText(), "\\xE9");
                Assert.assertNull("malformed QWP table name must not create truncated table", engine.getTableTokenIfExists("t1"));
            }

            // Pre-create "t1" and ensure QwpIngressProcessorState rejects malformed "t1\xE9" without writing to "t1".
            execute("CREATE TABLE t1 (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig)) {
                state.of(2, AllowAllSecurityContext.INSTANCE);

                sendMalformedTableNameFrame(state, "t1", 99L, 2_000_000L);
                Assert.assertEquals(QwpIngressProcessorState.Status.PARSE_ERROR, state.getStatus());
                TestUtils.assertContains(state.getErrorText(), "invalid UTF8 in table name");
                TestUtils.assertContains(state.getErrorText(), "\\xE9");
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM t1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");
        });
    }

    private static void assertMalformedTableNameRejected(
            QwpTudCache cache,
            Utf8String malformedName,
            ObjList<QwpColumnDef> schema
    ) {
        try {
            cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, malformedName, schema, null, 10);
            Assert.fail("expected malformed UTF-8 table name to throw CairoException");
        } catch (CairoException e) {
            Assert.assertTrue("expected isMalformedUtf8() to be true", e.isMalformedUtf8());
            TestUtils.assertContains(e.getFlyweightMessage(), "invalid UTF8 in table name");
            TestUtils.assertContains(e.getFlyweightMessage(), "\\xE9");
        }
    }

    private static void sendMalformedTableNameFrame(
            QwpIngressProcessorState state,
            String validPrefix,
            long val,
            long tsMicros
    ) {
        final String placeholder = validPrefix + "X";
        final int prefixByteLen = validPrefix.getBytes(StandardCharsets.UTF_8).length;
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
             QwpTableBuffer table = new QwpTableBuffer(placeholder)) {
            table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false).addLong(val);
            table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(tsMicros);
            table.nextRow();
            encoder.beginMessage(1, new GlobalSymbolDictionary(), -1, -1);
            encoder.addTable(table);
            final int length = encoder.finishMessage();
            final long address = encoder.getBuffer().getBufferPtr();
            // Table header begins immediately after the delta symbol dictionary section:
            // [1-byte varint nameLen][name bytes...]. Replace trailing 'X' with invalid UTF-8 0xE9.
            final int tableHeaderStart = encoder.getDeltaEntriesStart() + encoder.getDeltaEntriesLen();
            final long corruptPos = address + tableHeaderStart + 1 + prefixByteLen;
            Assert.assertEquals((byte) 'X', Unsafe.getByte(corruptPos));
            Unsafe.putByte(corruptPos, (byte) 0xE9);
            state.addData(address, address + length);
        }
        state.prepareMessage();
        state.processPreparedMessage();
    }
}

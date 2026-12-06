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

package io.questdb.test.cairo.pool;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class WalWriterPoolTest extends AbstractCairoTest {

    @Test
    public void testReleaseIdleWalWritersLeavesWriterInUse() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createWalTable();
            try (KeepingEngine keepingEngine = new KeepingEngine()) {
                final WalWriter idle = keepingEngine.getWalWriter(token);
                final WalWriter busy = keepingEngine.getWalWriter(token);
                Assert.assertEquals(1, idle.getWalId());
                Assert.assertEquals(2, busy.getWalId());
                idle.close();
                Assert.assertTrue(idle.isOpen());

                keepingEngine.releaseIdleWalWriters();
                Assert.assertFalse(idle.isOpen());
                Assert.assertTrue(busy.isOpen());
                appendRow(busy);
                busy.commit();
                busy.close();
                Assert.assertTrue(busy.isOpen());
            }
        });
    }

    @Test
    public void testWriterTheEngineDoesNotKeepClosesOnReturn() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createWalTable();
            try (KeepingEngine keepingEngine = new KeepingEngine()) {
                final WalWriter writer = keepingEngine.getWalWriter(token);
                Assert.assertEquals(1, writer.getWalId());
                writer.close();
                Assert.assertTrue(writer.isOpen());

                keepingEngine.isKept = false;
                Assert.assertSame(writer, keepingEngine.getWalWriter(token));
                appendRow(writer);
                writer.commit();
                writer.close();
                Assert.assertFalse(writer.isOpen());
                try (WalWriter next = keepingEngine.getWalWriter(token)) {
                    Assert.assertEquals(2, next.getWalId());
                }

                keepingEngine.isKept = true;
                try (WalWriter next = keepingEngine.getWalWriter(token)) {
                    Assert.assertEquals(3, next.getWalId());
                }
                try (WalWriter next = keepingEngine.getWalWriter(token)) {
                    Assert.assertEquals(3, next.getWalId());
                }
            }
        });
    }

    private static void appendRow(WalWriter writer) {
        final TableWriter.Row row = writer.newRow(0);
        row.putInt(0, 42);
        row.append();
    }

    private static TableToken createWalTable() throws Exception {
        execute("CREATE TABLE w (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        return engine.verifyTableName("w");
    }

    private static class KeepingEngine extends CairoEngine {
        volatile boolean isKept = true;

        KeepingEngine() {
            super(AbstractCairoTest.configuration);
        }

        @Override
        public boolean isIdleWalWriterKept(TableToken tableToken) {
            return isKept;
        }
    }
}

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

package io.questdb.test.cairo.wal;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.wal.OperationExecutor;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.test.AbstractCairoTest;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * WAL apply skips the transactions that {@link WalTxnTypeHandler#getSkipUpToSeqTxn} names, wherever they fall in the
 * block of transactions that it would otherwise apply together.
 */
public class WalApplySkippedTxnTest extends AbstractCairoTest {
    private static final SkippingHandler HANDLER = new SkippingHandler();

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            public WalTxnTypeHandler getWalTxnTypeHandler() {
                return HANDLER;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @After
    @Override
    public void tearDown() throws Exception {
        HANDLER.of(0, 0);
        super.tearDown();
    }

    @Test
    public void testSkipsFirstTxn() throws Exception {
        assertSkipped(1, 1, """
                id\tsym\tts
                2\ts2\t2024-01-01T00:00:02.000000Z
                3\ts3\t2024-01-01T00:00:03.000000Z
                4\ts4\t2024-01-01T00:00:04.000000Z
                5\ts5\t2024-01-01T00:00:05.000000Z
                """);
    }

    @Test
    public void testSkipsLastTxn() throws Exception {
        assertSkipped(5, 5, """
                id\tsym\tts
                1\ts1\t2024-01-01T00:00:01.000000Z
                2\ts2\t2024-01-01T00:00:02.000000Z
                3\ts3\t2024-01-01T00:00:03.000000Z
                4\ts4\t2024-01-01T00:00:04.000000Z
                """);
    }

    @Test
    public void testSkipsRangeInsideBlock() throws Exception {
        assertSkipped(3, 4, """
                id\tsym\tts
                1\ts1\t2024-01-01T00:00:01.000000Z
                2\ts2\t2024-01-01T00:00:02.000000Z
                5\ts5\t2024-01-01T00:00:05.000000Z
                """);
    }

    @Test
    public void testSkippedTruncateKeepsEarlierRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES (1, '2024-01-01T00:00:01.000000Z')");
            execute("INSERT INTO t VALUES (2, '2024-01-01T00:00:02.000000Z')");
            execute("TRUNCATE TABLE t");
            execute("INSERT INTO t VALUES (4, '2024-01-01T00:00:04.000000Z')");
            HANDLER.of(3, 3);
            drainWalQueue();
            assertQuery("t").timestamp("ts").expectSize().returns("""
                    id\tts
                    1\t2024-01-01T00:00:01.000000Z
                    2\t2024-01-01T00:00:02.000000Z
                    4\t2024-01-01T00:00:04.000000Z
                    """);
        });
    }

    private void assertSkipped(long from, long to, String expected) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int i = 1; i < 6; i++) {
                execute("INSERT INTO t VALUES (" + i + ", 's" + i + "', '2024-01-01T00:00:0" + i + ".000000Z')");
            }
            HANDLER.of(from, to);
            drainWalQueue();
            assertQuery("t").timestamp("ts").expectSize().returns(expected);
            assertQuery("SELECT writerTxn, sequencerTxn, suspended FROM wal_tables()").noLeakCheck().noRandomAccess().returns("""
                    writerTxn\tsequencerTxn\tsuspended
                    5\t5\tfalse
                    """);
        });
    }

    private static final class SkippingHandler implements WalTxnTypeHandler {
        private long from;
        private long to;

        @Override
        public int applyUnknownWalTxn(
                byte walTxnType,
                TableWriter writer,
                WalEventCursor cursor,
                long seqTxn,
                @Nullable OperationExecutor operationExecutor
        ) {
            throw CairoException.critical(0).put("unexpected walTxnType=").put(walTxnType);
        }

        @Override
        public long getNextSkippedSeqTxn(TableToken tableToken, long seqTxn) {
            return seqTxn < from ? from : seqTxn < to ? seqTxn + 1 : Long.MAX_VALUE;
        }

        @Override
        public long getSkipUpToSeqTxn(TableToken tableToken, long seqTxn) {
            return seqTxn >= from && seqTxn <= to ? to : -1L;
        }

        void of(long from, long to) {
            this.from = from;
            this.to = to;
        }
    }
}

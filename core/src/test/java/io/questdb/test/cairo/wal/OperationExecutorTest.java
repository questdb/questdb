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

import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.wal.OperationExecutor;
import io.questdb.griffin.SqlException;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class OperationExecutorTest extends AbstractCairoTest {

    @Test
    public void testExecuteAlterNonRecoverableSqlExceptionDoesNotAdvanceCommittedSeqTxn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES (1, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            try (
                    TableWriter writer = getWriter(token);
                    OperationExecutor executor = new OperationExecutor(engine, 1)
            ) {
                final long committedBefore = writer.getCommittedSeqTxn();
                final long nextSeqTxn = committedBefore + 1;
                try {
                    executor.executeAlter(writer, "ALTER TABLE t SET PARAM maxUncommittedRows = -1", nextSeqTxn);
                    Assert.fail("expected non-recoverable SqlException");
                } catch (SqlException ex) {
                    Assert.assertFalse("expected non-WAL-recoverable SqlException", ex.isWalRecoverable());
                }
                Assert.assertEquals(
                        "non-recoverable SqlException must not advance committedSeqTxn",
                        committedBefore,
                        writer.getCommittedSeqTxn()
                );
            }
        });
    }

    @Test
    public void testExecuteAlterWalRecoverableSqlExceptionAdvancesCommittedSeqTxn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES (1, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            try (
                    TableWriter writer = getWriter(token);
                    OperationExecutor executor = new OperationExecutor(engine, 1)
            ) {
                final long committedBefore = writer.getCommittedSeqTxn();
                final long nextSeqTxn = committedBefore + 1;
                try {
                    executor.executeAlter(writer, "ALTER TABLE t ALTER COLUMN x SYMBOL CAPACITY 128", nextSeqTxn);
                    Assert.fail("expected WAL-recoverable SqlException");
                } catch (SqlException ex) {
                    Assert.assertTrue("expected WAL-recoverable SqlException", ex.isWalRecoverable());
                }
                Assert.assertEquals(
                        "WAL-recoverable SqlException must advance committedSeqTxn",
                        nextSeqTxn,
                        writer.getCommittedSeqTxn()
                );
            }
        });
    }
}

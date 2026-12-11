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

package io.questdb.test.tools;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TableModel;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * A running server's WAL apply job can reach a table as soon as its name is registered. The engine runs WAL apply
 * the moment {@link TestUtils#createTable(CairoEngine, io.questdb.cairo.TableStructure)} registers the name, so a
 * WAL table must have its sequencer by then, or the apply job suspends it.
 */
public class TestUtilsCreateTableTest extends AbstractCairoTest {

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractCairoTest.engineFactory = conf -> new CairoEngine(conf) {
            @Override
            public void registerTableToken(TableToken tableToken) {
                super.registerTableToken(tableToken);
                if (tableToken.isWal()) {
                    notifyWalTxnCommitted(tableToken);
                    TestUtils.drainWalQueue(this);
                }
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testWalTableIsReadyWhenItsNameIsRegistered() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = TestUtils.createTable(
                    engine,
                    new TableModel(configuration, "x", PartitionBy.DAY)
                            .col("i", ColumnType.INT)
                            .timestamp("ts")
                            .wal()
            );
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));

            execute("insert into x values (1, '2024-09-01T00:00:00.000000Z')");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("select * from x")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            i\tts
                            1\t2024-09-01T00:00:00.000000Z
                            """);
        });
    }
}

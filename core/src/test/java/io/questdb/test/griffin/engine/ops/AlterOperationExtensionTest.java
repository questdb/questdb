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

package io.questdb.test.griffin.engine.ops;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.std.Misc;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * {@link AlterOperation#EXTENSION}: a non-structural command that only a subclass built by an extension of
 * the engine knows how to apply.
 */
public class AlterOperationExtensionTest extends AbstractCairoTest {

    @Test
    public void testExtensionIsNonStructural() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("x");
            final AlterOperation operation = new AlterOperationBuilder().ofExtension(12, tableToken, tableToken.getTableId()).build();
            try {
                // a non-structural change travels the WAL as its SQL text and leaves the views over the table valid
                Assert.assertEquals(AlterOperation.EXTENSION, operation.getCommand());
                Assert.assertEquals(31, operation.getCommand());
                Assert.assertFalse(operation.isStructural());
                Assert.assertNull(operation.matViewInvalidationReason());
                Assert.assertEquals(12, operation.getTableNamePosition());
                Assert.assertEquals(tableToken, operation.getTableToken());
            } finally {
                Misc.free(operation);
            }
        });
    }

    @Test
    public void testExtensionWithoutSubclassFailsApply() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final TableToken tableToken = engine.verifyTableName("x");
            final AlterOperation operation = new AlterOperationBuilder().ofExtension(0, tableToken, tableToken.getTableId()).build();
            operation.withSecurityContext(AllowAllSecurityContext.INSTANCE);
            try (TableWriter writer = getWriter(tableToken)) {
                writer.apply(operation, true);
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertEquals("invalid alter table command [code=31, table=x]", e.getFlyweightMessage());
            } finally {
                Misc.free(operation);
            }
            // the table goes on working
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            assertQuery("SELECT * FROM x").noLeakCheck().timestamp("ts").expectSize().returns("""
                    ts\tv
                    2024-01-01T00:00:00.000000Z\t1
                    """);
        });
    }
}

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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import org.junit.Assert;
import org.junit.Test;

public class SortedRowsTest extends AbstractKeptMemoryTest {
    public SortedRowsTest() {
        super(
                true,
                "SELECT v, w FROM t WHERE v <= $1::LONG ORDER BY v DESC",
                "SELECT v, k, w FROM t WHERE v <= $1::LONG ORDER BY k DESC, v",
                "SELECT v, w FROM t WHERE v <= $1::LONG ORDER BY w, v DESC",
                "SELECT v, s FROM t WHERE v <= $1::LONG ORDER BY s, v DESC",
                "SELECT v FROM t WHERE v <= $1::LONG ORDER BY v % 1_000, w LIMIT 10",
                "SELECT v FROM t WHERE v <= $1::LONG ORDER BY k LIMIT -10",
                "SELECT v FROM t WHERE v <= 50 * $1::LONG ORDER BY k, v LIMIT $1::LONG",
                "SELECT v, w FROM t WHERE v <= 50 * $1::LONG ORDER BY k, v DESC LIMIT -$1::LONG, -2",
                "SELECT v, w || k c FROM t WHERE v <= $1::LONG ORDER BY c DESC, v",
                "SELECT * FROM (SELECT k, s, count() c FROM t WHERE v <= $1::LONG GROUP BY k, s) ORDER BY k, s DESC"
        );
    }

    @Test
    public void testASortTooLargeToStayLeavesTheRest() throws Exception {
        assertOnWorkers((_, compiler, context) -> {
            try (RecordCursorFactory factory = compile("SELECT v + 1 a FROM t WHERE v <= $1::LONG ORDER BY v", compiler, context)) {
                final long order = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TREE_CHAIN);
                final long rest = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                // the entries of 10_000 rows take more than all that may stay: they go, and what else the query keeps does not
                for (int rows : new int[]{10, 10, 10_000, 10_000, 10, 10}) {
                    context.getBindVariableService().setLong(0, rows);
                    Assert.assertEquals(rows, rows(factory, context).lines().count());
                    final long keptOrder = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TREE_CHAIN) - order;
                    Assert.assertTrue("rows=" + rows + ", order=" + keptOrder, rows == 10 ? keptOrder > 0 : keptOrder == 0);
                    final long keptRest = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - rest;
                    Assert.assertTrue("rows=" + rows + ", rest=" + keptRest, 8 * 1024 < keptRest && keptRest + keptOrder <= MAX_IDLE_BYTES);
                }
            }
        });
    }

    @Test
    public void testSortsOfAQueryShareWhatMayStay() throws Exception {
        assertOnWorkers((_, compiler, context) -> {
            final StringBuilder sql = new StringBuilder();
            final StringBuilder expected = new StringBuilder();
            for (int i = 1; i <= 8; i++) {
                sql.append(i > 1 ? " UNION ALL " : "").append("(SELECT v, k FROM t WHERE v = ").append(i).append(" ORDER BY k, v LIMIT 5)");
                expected.append(i).append('\t').append(i).append('\n');
            }
            try (RecordCursorFactory factory = compile(sql.toString(), compiler, context)) {
                final long compiled = idleMemory();
                for (int i = 0; i < 3; i++) {
                    Assert.assertEquals(expected.toString(), rows(factory, context));
                    // some of the operators stay, whichever have the room
                    final long idle = idleMemory() - compiled;
                    Assert.assertTrue("idle=" + idle, 0 < idle && idle <= MAX_IDLE_BYTES);
                }
            }
        });
    }
}

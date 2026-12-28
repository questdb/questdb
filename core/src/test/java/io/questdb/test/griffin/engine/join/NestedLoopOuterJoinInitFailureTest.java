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

package io.questdb.test.griffin.engine.join;

import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.std.LongHashSet;
import io.questdb.std.RostiAllocFacadeImpl;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

// When filter.init() throws inside NestedLoopLeftJoinRecordCursorFactory.getCursor() or
// NestedLoopRightJoinRecordCursorFactory.getCursor(), the catch block frees masterCursor and
// slaveCursor. It must also clear cursor.masterCursor and cursor.slaveCursor; otherwise
// _close() frees the child factories (releasing native Rosti memory) and then closes the
// join cursor, invoking RostiRecordCursor.close() -> Rosti.reset0() on freed memory.
public class NestedLoopOuterJoinInitFailureTest extends AbstractCairoTest {
    private static final String FULL_DOWNGRADE_REGEX_SQL =
            "SELECT a.k, b.s FROM a FULL OUTER JOIN (SELECT k, sum(v) s FROM t GROUP BY k) b "
                    + "ON a.k < b.k AND a.str ~ $1 WHERE a.k IS NOT NULL ORDER BY a.k, b.s";
    private static final String FULL_DOWNGRADE_SPLIT_PART_SQL =
            "SELECT a.k, b.s FROM a FULL OUTER JOIN (SELECT k, sum(v) s FROM t GROUP BY k) b "
                    + "ON a.k < b.k AND split_part(a.str, ',', year(now()) - year(now())) = '1' "
                    + "WHERE a.k IS NOT NULL";
    private static final String FULL_DOWNGRADE_TZ_SQL =
            "SELECT a.k, b.s FROM a FULL OUTER JOIN (SELECT k, sum(v) s FROM t GROUP BY k) b "
                    + "ON a.k < b.k AND to_timezone(a.ts, $1) > 0 WHERE a.k IS NOT NULL";
    private static final String LEFT_REGEX_SQL =
            "SELECT a.k, b.s FROM a LEFT JOIN (SELECT k, sum(v) s FROM t GROUP BY k) b "
                    + "ON a.k < b.k AND a.str ~ $1 ORDER BY a.k, b.s";
    private static final String LEFT_SPLIT_PART_SQL =
            "SELECT a.k, b.s FROM a LEFT JOIN (SELECT k, sum(v) s FROM t GROUP BY k) b "
                    + "ON a.k < b.k AND split_part(a.str, ',', year(now()) - year(now())) = '1'";
    private static final String RIGHT_MASTER_GB_SPLIT_PART_SQL =
            "SELECT a.k, b.k FROM (SELECT k, sum(v) s FROM t GROUP BY k) a RIGHT JOIN b "
                    + "ON a.k < b.k AND split_part(b.str, ',', year(now()) - year(now())) = '1'";
    private static final String RIGHT_REGEX_SQL =
            "SELECT a.k, b.s FROM a RIGHT JOIN (SELECT k, sum(v) s FROM t GROUP BY k) b "
                    + "ON a.k < b.k AND a.str ~ $1 ORDER BY a.k, b.s";
    private static final String RIGHT_SLAVE_GB_SPLIT_PART_SQL =
            "SELECT a.k, b.s FROM a RIGHT JOIN (SELECT k, sum(v) s FROM t GROUP BY k) b "
                    + "ON a.k < b.k AND split_part(a.str, ',', year(now()) - year(now())) = '1'";

    @Test
    public void testDirectLeftAndRightJoinFilterInitFailureNoRostiUaf() throws Exception {
        final RostiUafTracker tracker = installRostiUafTracker();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, str STRING)");
            execute("CREATE TABLE b (k INT, str STRING)");
            execute("CREATE TABLE t (k INT, v LONG)");

            assertException(LEFT_SPLIT_PART_SQL, 126, "field position must not be zero");
            Assert.assertEquals("LEFT JOIN UAF on filter.init() failure", 0, tracker.uafCalls.get());

            assertException(RIGHT_SLAVE_GB_SPLIT_PART_SQL, 127, "field position must not be zero");
            Assert.assertEquals("RIGHT JOIN (slave GroupBy) UAF on filter.init() failure", 0, tracker.uafCalls.get());

            assertException(RIGHT_MASTER_GB_SPLIT_PART_SQL, 127, "field position must not be zero");
            Assert.assertEquals("RIGHT JOIN (master GroupBy) UAF on filter.init() failure", 0, tracker.uafCalls.get());
        });
    }

    @Test
    public void testDirectLeftAndRightJoinFilterInitFailureNativeRosti() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, str STRING)");
            execute("CREATE TABLE b (k INT, str STRING)");
            execute("CREATE TABLE t (k INT, v LONG)");

            assertException(LEFT_SPLIT_PART_SQL, 126, "field position must not be zero");
            assertException(RIGHT_SLAVE_GB_SPLIT_PART_SQL, 127, "field position must not be zero");
            assertException(RIGHT_MASTER_GB_SPLIT_PART_SQL, 127, "field position must not be zero");

            execute("INSERT INTO a VALUES (1, 'x')");
            execute("INSERT INTO t VALUES (2, 10)");
            assertQuery(
                    "SELECT a.k, b.s FROM a LEFT JOIN (SELECT k, sum(v) s FROM t GROUP BY k) b "
                            + "ON a.k < b.k"
            ).noRandomAccess().returns("""
                    k\ts
                    1\t10
                    """);
        });
    }

    @Test
    public void testFactoryReuseAfterFilterInitFailure() throws Exception {
        final RostiUafTracker tracker = installRostiUafTracker();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, str STRING)");
            execute("CREATE TABLE t (k INT, v LONG)");
            execute("INSERT INTO a VALUES (1, 'alpha'), (2, 'beta')");
            execute("INSERT INTO t VALUES (2, 10), (3, 20)");

            assertFactoryReuseAfterBindFailure(
                    FULL_DOWNGRADE_REGEX_SQL,
                    """
                            k\ts
                            1\t10
                            1\t20
                            2\tnull
                            """,
                    """
                            k\ts
                            1\tnull
                            2\t20
                            """
            );
            Assert.assertEquals("downgraded FULL OUTER JOIN reuse UAF", 0, tracker.uafCalls.get());

            assertFactoryReuseAfterBindFailure(
                    LEFT_REGEX_SQL,
                    """
                            k\ts
                            1\t10
                            1\t20
                            2\tnull
                            """,
                    """
                            k\ts
                            1\tnull
                            2\t20
                            """
            );
            Assert.assertEquals("LEFT JOIN reuse UAF", 0, tracker.uafCalls.get());

            assertFactoryReuseAfterBindFailure(
                    RIGHT_REGEX_SQL,
                    """
                            k\ts
                            1\t10
                            1\t20
                            """,
                    """
                            k\ts
                            null\t10
                            2\t20
                            """
            );
            Assert.assertEquals("RIGHT JOIN reuse UAF", 0, tracker.uafCalls.get());
        });
    }

    @Test
    public void testFullOuterJoinDowngradeFilterInitFailureNativeRosti() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, str STRING)");
            execute("CREATE TABLE t (k INT, v LONG)");

            // Empty tables: GroupByRecordCursorFactory allocates native Rosti in constructor.
            assertException(FULL_DOWNGRADE_SPLIT_PART_SQL, 132, "field position must not be zero");

            // Populated tables: verify both failure cleanup and subsequent valid execution.
            execute("INSERT INTO a VALUES (1, '1,2'), (2, '3,4'), (null, '1,2')");
            execute("INSERT INTO t VALUES (2, 10), (3, 20)");
            assertException(FULL_DOWNGRADE_SPLIT_PART_SQL, 132, "field position must not be zero");

            assertQuery(
                    "SELECT a.k, b.s FROM a FULL OUTER JOIN (SELECT k, sum(v) s FROM t GROUP BY k) b "
                            + "ON a.k < b.k AND split_part(a.str, ',', year(now()) - year(now()) + 1) = '1' "
                            + "WHERE a.k IS NOT NULL ORDER BY a.k, b.s"
            ).withPlanContaining("Nested Loop Left Join")
                    .withPlanContaining("GroupBy vectorized: true")
                    .withBatchPlanContaining("Nested Loop Left Join", "Group By")
                    .returns("""
                            k\ts
                            1\t10
                            1\t20
                            2\tnull
                            """);
        });
    }

    @Test
    public void testFullOuterJoinDowngradeFilterInitFailureNoRostiUaf() throws Exception {
        final RostiUafTracker tracker = installRostiUafTracker();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, str STRING, ts TIMESTAMP)");
            execute("CREATE TABLE t (k INT, v LONG)");

            // Verify the valid query downgrades FULL OUTER JOIN to Nested Loop Left Join over vectorized GroupBy.
            assertQuery(
                    "SELECT a.k, b.s FROM a FULL OUTER JOIN (SELECT k, sum(v) s FROM t GROUP BY k) b "
                            + "ON a.k < b.k AND split_part(a.str, ',', year(now()) - year(now()) + 1) = '1' "
                            + "WHERE a.k IS NOT NULL"
            ).noRandomAccess()
                    .withPlanContaining("Nested Loop Left Join")
                    .withPlanContaining("GroupBy vectorized: true")
                    .withBatchPlanContaining("Nested Loop Left Join", "Group By")
                    .returns("k\ts\n");

            assertException(FULL_DOWNGRADE_SPLIT_PART_SQL, 132, "field position must not be zero");
            Assert.assertEquals("split_part UAF", 0, tracker.uafCalls.get());

            bindVariableService.clear();
            bindVariableService.setStr(0, "[");
            assertException(FULL_DOWNGRADE_REGEX_SQL, 106, "Unclosed character class near index 0");
            Assert.assertEquals("invalid regex bind UAF", 0, tracker.uafCalls.get());

            bindVariableService.clear();
            bindVariableService.setStr(0, "Not/ATimezone");
            assertException(FULL_DOWNGRADE_TZ_SQL, 115, "invalid timezone: Not/ATimezone");
            Assert.assertEquals("invalid timezone bind UAF", 0, tracker.uafCalls.get());
        });
    }

    @Test
    public void testLateralFullOuterJoinDowngradeWithCoalescedTagsFilterInitFailureNoRostiUaf() throws Exception {
        final RostiUafTracker tracker = installRostiUafTracker();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT, sym SYMBOL)");
            execute("CREATE TABLE a (id INT, v LONG)");
            execute("CREATE TABLE b1 (k INT, sym SYMBOL, id INT, v LONG)");
            execute("CREATE TABLE b2 (k INT, sym SYMBOL, id INT, v LONG)");
            execute("INSERT INTO o VALUES (1, 'alpha')");
            execute("INSERT INTO a VALUES (2, 10)");
            execute("INSERT INTO b1 VALUES (1, 'alpha', 1, 10)");

            final String sql = """
                    SELECT o.k, o.sym, sub.aid, sub.bid
                    FROM o
                    JOIN LATERAL (
                        SELECT l.id AS aid, s.id AS bid
                        FROM (
                            SELECT id, v FROM b1 WHERE b1.k = o.k AND b1.sym = o.sym
                            EXCEPT
                            SELECT id, v FROM b2 WHERE b2.k = o.k AND b2.sym = o.sym
                        ) l
                        FULL JOIN (SELECT id, sum(v) sv FROM a GROUP BY id) s
                          ON l.id < s.id AND l.id + s.id > $1
                        WHERE l.id IS NOT NULL
                    ) sub ON true
                    """;

            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    sink.clear();
                    CursorPrinter.println(cursor, factory.getMetadata(), sink);
                    TestUtils.assertEquals("""
                            k\tsym\taid\tbid
                            1\talpha\t1\t2
                            """, sink);
                }

                // Clear bind variable so filter.init() throws inside NestedLoopLeftRecordCursor.of()
                // after initDynamicSymbolDicts() has registered coalesced-tag dictionaries.
                bindVariableService.clear();
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected SqlException for undefined bind variable");
                } catch (SqlException ex) {
                    TestUtils.assertContains(ex.getFlyweightMessage(), "undefined bind variable");
                }
            }
            Assert.assertEquals("LATERAL downgraded FULL JOIN UAF", 0, tracker.uafCalls.get());
        });
    }

    private static RostiUafTracker installRostiUafTracker() {
        final RostiUafTracker tracker = new RostiUafTracker();
        configOverrideRostiAllocFacade(tracker);
        return tracker;
    }

    private void assertFactoryReuseAfterBindFailure(String sql, String expectedFirst, String expectedSecond) throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "alpha");
        try (RecordCursorFactory factory = select(sql)) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                sink.clear();
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                TestUtils.assertEquals(expectedFirst, sink);
            }

            // Trigger filter.init() failure on the same compiled factory.
            bindVariableService.clear();
            bindVariableService.setStr(0, "[");
            try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                Assert.fail("expected SqlException on invalid regex bind");
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "Unclosed character class near index 0");
            }

            // Reuse the factory with a valid bind value.
            bindVariableService.clear();
            bindVariableService.setStr(0, "beta");
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                sink.clear();
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                TestUtils.assertEquals(expectedSecond, sink);
            }

            // Fail again right before try-with-resources closes the factory.
            bindVariableService.clear();
            bindVariableService.setStr(0, "[");
            try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                Assert.fail("expected SqlException on invalid regex bind");
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "Unclosed character class near index 0");
            }
        }
    }

    private static final class RostiUafTracker extends RostiAllocFacadeImpl {
        private final LongHashSet freed = new LongHashSet();
        private final LongHashSet live = new LongHashSet();
        private final AtomicInteger uafCalls = new AtomicInteger();

        @Override
        public synchronized long alloc(ColumnTypes types, long capacity) {
            final long ptr = super.alloc(types, capacity);
            if (ptr != 0) {
                freed.remove(ptr);
                live.add(ptr);
            }
            return ptr;
        }

        @Override
        public synchronized void clear(long pRosti) {
            if (freed.contains(pRosti) || !live.contains(pRosti)) {
                uafCalls.incrementAndGet();
                return;
            }
            super.clear(pRosti);
        }

        @Override
        public synchronized void free(long pRosti) {
            if (freed.contains(pRosti) || !live.contains(pRosti)) {
                uafCalls.incrementAndGet();
                return;
            }
            live.remove(pRosti);
            freed.add(pRosti);
            super.free(pRosti);
        }

        @Override
        public synchronized boolean reset(long pRosti, int toSize) {
            if (freed.contains(pRosti) || !live.contains(pRosti)) {
                uafCalls.incrementAndGet();
                return true;
            }
            return super.reset(pRosti, toSize);
        }
    }
}

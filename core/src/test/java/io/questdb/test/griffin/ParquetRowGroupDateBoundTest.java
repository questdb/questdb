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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class ParquetRowGroupDateBoundTest extends AbstractCairoTest {

    @Test
    public void testExtremeDateBoundsMatchNativeAndPruneInRange() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 25);
        assertMemoryLeak(() -> {
            final String ddl = "CREATE TABLE %s (id INT, d DATE, ts TIMESTAMP, ts_ns TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL";
            execute(ddl.formatted("t_native"));
            execute(ddl.formatted("t_parquet"));

            final String insert = """
                    INSERT INTO %s
                    SELECT
                        x::INT,
                        dateadd('d', (x - 1)::INT, '2024-01-01'::DATE),
                        timestamp_sequence('2024-01-01T00:00:00Z', 3_600_000_000L),
                        timestamp_sequence('2024-01-01T00:00:00Z', 3_600_000_000L)::TIMESTAMP_NS
                    FROM long_sequence(100)
                    """;
            execute(insert.formatted("t_native"));
            execute(insert.formatted("t_parquet"));
            execute("ALTER TABLE t_parquet CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04T00:00:00Z'");

            final String[] queries = {
                    "SELECT count() FROM %s WHERE d < 9_223_372_036_854_775_807::DATE",
                    "SELECT count() FROM %s WHERE d <= 9_223_372_036_854_775_807::DATE",
                    "SELECT count() FROM %s WHERE d > -9_223_372_036_854_775_807::DATE",
                    "SELECT count() FROM %s WHERE d >= -9_223_372_036_854_775_807::DATE",
                    "SELECT count() FROM %s WHERE d > 9_223_372_036_854_775_807::DATE",
                    "SELECT count() FROM %s WHERE d < -9_223_372_036_854_775_807::DATE",
                    "SELECT count() FROM %s WHERE d = 9_223_372_036_854_775_807::DATE",
                    "SELECT count() FROM %s WHERE d < 9_223_372_036_854_775_807::DATE AND d >= '2024-01-10'::DATE",
                    "SELECT count() FROM %s WHERE d BETWEEN 0::DATE AND 9_223_372_036_854_775_807::DATE",
                    "SELECT count() FROM %s WHERE ts < 9_223_372_036_854_775_807::DATE",
                    "SELECT count() FROM %s WHERE ts > 9_223_372_036_854_775_807::DATE",
                    "SELECT count() FROM %s WHERE ts < -9_223_372_036_854_775_807::DATE",
                    "SELECT count() FROM %s WHERE ts > -9_223_372_036_854_775_807::DATE",
                    "SELECT count() FROM %s WHERE ts_ns < '2024-01-03'::DATE",
                    "SELECT count() FROM %s WHERE ts_ns >= '2024-01-02'::DATE AND ts_ns < '2024-01-04'::DATE"
            };

            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(qe);

                    // Exact expected results on extreme DATE column bounds.
                    assertQuery("SELECT count() FROM t_parquet WHERE d < 9_223_372_036_854_775_807::DATE")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n100\n");
                    assertQuery("SELECT count() FROM t_parquet WHERE d > -9_223_372_036_854_775_807::DATE")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n100\n");
                    assertQuery("SELECT count() FROM t_parquet WHERE d > 9_223_372_036_854_775_807::DATE")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n0\n");

                    // Full parity between native and parquet tables on every bound expression.
                    for (String template : queries) {
                        assertSqlCursors(template.formatted("t_native"), template.formatted("t_parquet"));
                    }

                    // Normal in-range DATE predicates must continue pruning Parquet row groups.
                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    assertQuery("SELECT count() FROM t_parquet WHERE d < '2024-01-05'::DATE")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n4\n");
                    Assert.assertTrue(
                            "expected in-range DATE predicate to prune Parquet row groups on " + qe,
                            ParquetRowGroupFilter.getRowGroupsSkipped() > 0
                    );
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testOutOfRangeDateAgainstTimestampNsDeclinesPushdownCleanly() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_ns_pq (ts TIMESTAMP, ts_ns TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t_ns_pq VALUES ('2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z'::TIMESTAMP_NS), ('2024-01-02T00:00:00Z', '2024-01-02T00:00:00Z'::TIMESTAMP_NS)");
            execute("ALTER TABLE t_ns_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            try (
                    TableReader reader = engine.getReader("t_ns_pq");
                    DirectLongList filterList = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARWImpl filterValues = new MemoryCARWImpl(ParquetRowGroupFilter.FILTER_BUFFER_PAGE_SIZE, 16, MemoryTag.NATIVE_DEFAULT)
            ) {
                reader.openPartition(0);
                final ParquetMetaFileReader parquetMeta = reader.getAndInitParquetPartitionDecoder(0).metadata();
                final int tsNsWriterIdx = reader.getMetadata().getWriterIndex(1);

                final PushdownFilterCondition ltCond = new PushdownFilterCondition("ts_ns", tsNsWriterIdx, ColumnType.TIMESTAMP_NANO, PushdownFilterCondition.OP_LT);
                ltCond.addValueFunction(DateConstant.newInstance(Long.MAX_VALUE));
                final PushdownFilterCondition gtCond = new PushdownFilterCondition("ts_ns", tsNsWriterIdx, ColumnType.TIMESTAMP_NANO, PushdownFilterCondition.OP_GT);
                gtCond.addValueFunction(DateConstant.newInstance(Long.MIN_VALUE + 1));
                final PushdownFilterCondition eqCond = new PushdownFilterCondition("ts_ns", tsNsWriterIdx, ColumnType.TIMESTAMP_NANO, PushdownFilterCondition.OP_EQ);
                eqCond.addValueFunction(DateConstant.newInstance(Long.MAX_VALUE));

                final ObjList<PushdownFilterCondition> conditions = new ObjList<>();
                conditions.add(ltCond);
                conditions.add(gtCond);
                conditions.add(eqCond);

                final boolean prepared = ParquetRowGroupFilter.prepareFilterList(parquetMeta, conditions, filterList, filterValues, true);
                Assert.assertFalse("out-of-range DATE bounds for TIMESTAMP_NS must decline pushdown without throwing", prepared);
                Assert.assertEquals(0, filterList.size());
            }
        });
    }
}

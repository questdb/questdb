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

package io.questdb.test.griffin.engine.table;

import io.questdb.PropertyKey;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class KeyOrderedNullIndexParquetTest extends AbstractCairoTest {

    @Test
    public void testOrderByLateAddedIndexedSymbolOverParquetSmallCacheNoRowLoss() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT
                            x::INT id,
                            rpad('payload_' || x::VARCHAR, 256, 'p')::VARCHAR payload,
                            timestamp_sequence('2024-01-01T00:00:00Z', 10_000_000L) ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03T00:00:00Z'");

            // Late-added indexed SYMBOL column: Parquet partitions use IndexFwdNullReader / IndexBwdNullReader.
            execute("ALTER TABLE t ADD COLUMN s SYMBOL INDEX");
            execute("""
                    INSERT INTO t
                    SELECT
                        (12_000 + x)::INT,
                        rpad('late_' || x::VARCHAR, 256, 'q')::VARCHAR,
                        timestamp_sequence('2024-01-04T00:00:00Z', 10_000_000L),
                        CASE WHEN x % 3 = 0 THEN 'a' WHEN x % 3 = 1 THEN 'b' ELSE 'c' END::SYMBOL
                    FROM long_sequence(300)
                    """);

            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                for (long cacheBytes : new long[]{0L, 1L << 20, 4L << 20}) {
                    setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, cacheBytes);
                    // Also constrain query memory so gatherWindow must split into multiple windows.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);

                    assertQuery("SELECT count() FROM (SELECT id, s, payload FROM t ORDER BY s)")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n12300\n");

                    assertQuery("SELECT count() FROM (SELECT id, s, payload FROM t ORDER BY s DESC)")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n12300\n");

                    assertQuery("SELECT s, count() c FROM (SELECT id, s, payload FROM t ORDER BY s) ORDER BY s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    s\tc
                                    \t12000
                                    a\t100
                                    b\t100
                                    c\t100
                                    """);

                    // Verify exact row-by-row parity with plain sort (which does not use key-ordered index scan).
                    final String orderedAsc = "SELECT id, s FROM t ORDER BY s ASC";
                    final String referenceAsc = "SELECT id, s FROM (SELECT id, s, ts FROM t) ORDER BY s ASC, ts ASC";
                    assertExactCountAndOrder(orderedAsc, 12_300);
                    assertSqlCursors(referenceAsc, orderedAsc);

                    final String orderedDesc = "SELECT id, s FROM t ORDER BY s DESC";
                    final String referenceDesc = "SELECT id, s FROM (SELECT id, s, ts FROM t) ORDER BY s DESC, ts ASC";
                    assertExactCountAndOrder(orderedDesc, 12_300);
                    assertSqlCursors(referenceDesc, orderedDesc);

                    // Verify LIMIT offset, count across the NULL -> non-NULL boundary.
                    assertSqlCursors(
                            "SELECT id, s FROM (SELECT id, s, ts FROM t) ORDER BY s ASC, ts ASC LIMIT 11990, 12020",
                            "SELECT id, s FROM t ORDER BY s ASC LIMIT 11990, 12020"
                    );
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 32L << 20);
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testOrderByDenseScanWithNullIndexAndIndexedParquetPartitionsNoRowLoss() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_dense AS (
                        SELECT
                            x::INT id,
                            rpad('null_part_' || x::VARCHAR, 256, 'n')::VARCHAR payload,
                            timestamp_sequence('2024-01-01T00:00:00Z', 10_000_000L) ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("ALTER TABLE t_dense CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            // Late-added indexed SYMBOL: partition 2024-01-01 uses IndexFwdNullReader (pageAddress == 0).
            execute("ALTER TABLE t_dense ADD COLUMN s SYMBOL INDEX");
            // Populate enough distinct symbols in a second Parquet partition so gatherWindow takes the
            // dense-scan (gatherFrame) path across both the NULL-only and indexed Parquet partitions.
            execute("""
                    INSERT INTO t_dense
                    SELECT
                        (2_000 + x)::INT,
                        rpad('sym_part_' || x::VARCHAR, 256, 's')::VARCHAR,
                        timestamp_sequence('2024-01-02T00:00:00Z', 10_000_000L),
                        ('sym_' || lpad((x % 150)::VARCHAR, 3, '0'))::SYMBOL
                    FROM long_sequence(3_000)
                    """);
            execute("ALTER TABLE t_dense CONVERT PARTITION TO PARQUET LIST '2024-01-02'");

            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 0L);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);

                // Count and exact row-by-row parity in ASC and DESC order (must include all 2,000 NULL rows).
                assertQuery("SELECT count() FROM (SELECT id, s, payload FROM t_dense ORDER BY s)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n5000\n");
                assertQuery("SELECT count() FROM (SELECT id, s, payload FROM t_dense ORDER BY s DESC)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n5000\n");
                assertQuery("SELECT count() FROM (SELECT id, s, payload FROM t_dense ORDER BY s) WHERE s IS NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n2000\n");

                final String ascSql = "SELECT id, s FROM t_dense ORDER BY s ASC";
                final String ascRef = "SELECT id, s FROM (SELECT id, s, ts FROM t_dense) ORDER BY s ASC, ts ASC";
                assertExactCountAndOrder(ascSql, 5_000);
                assertSqlCursors(ascRef, ascSql);

                final String descSql = "SELECT id, s FROM t_dense ORDER BY s DESC";
                final String descRef = "SELECT id, s FROM (SELECT id, s, ts FROM t_dense) ORDER BY s DESC, ts ASC";
                assertExactCountAndOrder(descSql, 5_000);
                assertSqlCursors(descRef, descSql);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 32L << 20);
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    private void assertExactCountAndOrder(String sql, long expectedCount) throws Exception {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            long count = 0;
            while (cursor.hasNext()) {
                count++;
            }
            Assert.assertEquals("row count mismatch for: " + sql, expectedCount, count);
        }
    }
}

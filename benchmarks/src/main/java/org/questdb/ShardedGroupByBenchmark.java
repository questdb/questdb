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

package org.questdb;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.AsyncGroupByAtom;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByAtom;
import io.questdb.griffin.engine.table.AsyncHorizonJoinAtom;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Misc;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * Times one cached query including shard setup, merge and cursor close. The direct keys
 * exercise batched probes, while the joins and composite key use row-wise updates.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 80)
@Measurement(iterations = 120)
@Fork(3)
public class ShardedGroupByBenchmark {
    @Param
    public Shape shape;
    @Param({"16"})
    public int workers;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;
    private WorkerPool workerPool;

    @Benchmark
    public long aggregate() throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            long rows = 0;
            while (cursor.hasNext()) {
                rows++;
            }
            return rows;
        }
    }

    @Setup
    public void setUp() throws IOException, SqlException {
        root = Files.createTempDirectory("sharded-group-by-");
        final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(root.toString()) {
            @Override
            public int getGroupByShardingThreshold() {
                return 10_000;
            }

            @Override
            public int getSqlPageFrameMaxRows() {
                return 20_000;
            }

            @Override
            public int getSqlSmallMapKeyCapacity() {
                return 32;
            }

            @Override
            public long getSqlSmallMapPageSize() {
                return 32 * 1024L;
            }

            @Override
            public int getSqlSmallPageFrameMaxRows() {
                return 20_000;
            }

            @Override
            public int getSqlSmallPageFrameMinRows() {
                return 1000;
            }

            @Override
            public int getSqlUnorderedMapMaxEntrySize() {
                return 32;
            }
        };
        engine = new CairoEngine(configuration);
        workerPool = new WorkerPool(new WorkerPoolConfiguration() {
            @Override
            public int getWorkerCount() {
                return workers;
            }

            @Override
            public WorkerPoolMode getWorkerPoolMode() {
                return WorkerPoolMode.FIBER_HOST;
            }
        });
        WorkerPoolUtils.setupQueryJobs(workerPool, engine);
        workerPool.start();
        context = new SqlExecutionContextImpl(engine, workers) {
            @Override
            public boolean shouldLogSql() {
                return false;
            }
        };
        context.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext());
        switch (shape) {
            case HASH_JOIN -> {
                engine.execute("""
                        CREATE TABLE r AS (SELECT (x % 50_000)::INT id, (x % 100_000)::INT g,
                            (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("""
                        CREATE TABLE p AS (SELECT x::INT id, x * 0.5 d,
                            (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
            }
            case HORIZON_JOIN -> {
                engine.execute("""
                        CREATE TABLE trades AS (SELECT x id, (x % 8)::SYMBOL sym, x::DOUBLE qty,
                            (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("""
                        CREATE TABLE prices AS (SELECT (x % 8)::SYMBOL sym, x::DOUBLE price,
                            (x * 100_000)::TIMESTAMP ts FROM long_sequence(500_000)) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
            }
            default -> engine.execute("""
                    CREATE TABLE t AS (SELECT (x % 100_000)::INT k, (x % 3)::INT k2, x v, x * 0.5 d,
                        (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
        }
        factory = engine.select(shape.sql, context);
        // The first execution supplies the sharding hint for subsequent executions.
        final long rows = aggregate();
        if (rows != shape.expectedRows) {
            throw new IllegalStateException("unexpected group count for " + shape + ": " + rows);
        }
        try (RecordCursor cursor = factory.getCursor(context)) {
            if (!cursor.hasNext() || !shape.hasExpectedPlan(factory)) {
                throw new IllegalStateException("unexpected aggregation plan for " + shape);
            }
        }
    }

    @TearDown
    public void tearDown() throws IOException {
        workerPool.halt();
        factory = Misc.free(factory);
        context = Misc.free(context);
        engine = Misc.free(engine);
        try (var paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    public enum Shape {
        DIRECT(
                "SELECT k, count(), sum(v), min(v), max(v), avg(d), sum(d), min(d), max(d), first(v) FROM t GROUP BY k",
                100_000, Shape::isShardedGroupBy
        ),
        ZERO(
                "SELECT k, count_distinct(v) FROM t GROUP BY k",
                100_000, Shape::isShardedGroupBy
        ),
        MULTI(
                "SELECT k, k2, count(), sum(v), min(v), max(v), avg(d), sum(d) FROM t GROUP BY k, k2",
                300_000, Shape::isShardedGroupBy
        ),
        HASH_JOIN(
                "SELECT r.g, count(), sum(p.d), min(p.d), max(p.d), avg(p.d) FROM r JOIN p ON r.id = p.id GROUP BY r.g",
                99_998, atom -> atom instanceof AsyncHashJoinGroupByAtom join && join.isSharded()
        ),
        HORIZON_JOIN(
                """
                        SELECT t.id, count(), sum(p.price), min(p.price), max(p.price), avg(p.price)
                        FROM trades t HORIZON JOIN prices p ON (t.sym = p.sym) RANGE FROM -2s TO 2s STEP 1s AS h
                        """,
                50_000, atom -> atom instanceof AsyncHorizonJoinAtom join && join.isSharded()
        ),
        UNSHARDED(
                "SELECT k2, min(v + 0L) FROM t GROUP BY k2",
                3, atom -> atom instanceof AsyncGroupByAtom groupBy && !groupBy.isSharded()
        );

        private final Predicate<StatefulAtom> expectedAtom;
        private final long expectedRows;
        private final String sql;

        Shape(String sql, long expectedRows, Predicate<StatefulAtom> expectedAtom) {
            this.sql = sql;
            this.expectedRows = expectedRows;
            this.expectedAtom = expectedAtom;
        }

        private static boolean isShardedGroupBy(StatefulAtom atom) {
            return atom instanceof AsyncGroupByAtom groupBy && groupBy.isSharded();
        }

        private boolean hasExpectedPlan(RecordCursorFactory factory) {
            for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
                if (expectedAtom.test(f.getAtom())) {
                    return true;
                }
            }
            return false;
        }
    }
}

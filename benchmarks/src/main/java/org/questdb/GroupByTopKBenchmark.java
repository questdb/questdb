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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.MapValueMergeFunction;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.Utf8String;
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
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;

@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class GroupByTopKBenchmark {
    private static final int MERGE_MAPS = 16;
    private static final int MERGE_KEYS_PER_MAP = 16_384;
    private static final MapValueMergeFunction MERGE_FN = (destValue, srcValue) -> destValue.addLong(0, srcValue.getLong(0));

    @Param({"4"})
    public int workers;

    private SqlCompiler compiler;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory fusedCountFactory;
    private RecordCursorFactory fusedCountDistinctFactory;
    private RecordCursorFactory hysteresisFactory;
    private RecordCursorFactory limitOffsetFactory;
    private RecordCursorFactory limitOffsetMultiColFactory;
    private Path root;
    private OrderedMap varDestMap;
    private ObjList<OrderedMap> varSrcMaps;
    private WorkerPool workerPool;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(GroupByTopKBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public long fusedTopKShardedCount(Blackhole bh) throws Exception {
        return runFactory(fusedCountFactory, 1, bh);
    }

    @Benchmark
    public long fusedTopKShardedCountDistinct(Blackhole bh) throws Exception {
        return runFactory(fusedCountDistinctFactory, 1, bh);
    }

    @Benchmark
    public long limitOffsetTopK(Blackhole bh) throws Exception {
        return runFactory(limitOffsetFactory, 1, bh);
    }

    @Benchmark
    public long limitOffsetTopKMultiCol(Blackhole bh) throws Exception {
        return runFactory(limitOffsetMultiColFactory, 2, bh);
    }

    @Benchmark
    public long orderedMapMergeVarSizeIntoEmpty() {
        varDestMap.clear();
        for (int i = 0; i < MERGE_MAPS; i++) {
            varDestMap.merge(varSrcMaps.getQuick(i), MERGE_FN);
        }
        return varDestMap.size();
    }

    @Benchmark
    public long shardingHysteresisMidCard(Blackhole bh) throws Exception {
        return runFactory(hysteresisFactory, 1, bh);
    }

    @Setup
    public void setUp() throws Exception {
        root = Files.createTempDirectory("groupby-topk-bench-");
        final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(root.toString()) {
            @Override
            public int getGroupByShardingThreshold() {
                return 10_000;
            }
        };
        engine = new CairoEngine(configuration);
        workerPool = new WorkerPool(() -> workers);
        WorkerPoolUtils.setupQueryJobs(workerPool, engine);
        workerPool.start();
        context = new SqlExecutionContextImpl(engine, workers)
                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext());
        compiler = engine.getSqlCompiler();

        engine.execute(
                "CREATE TABLE t AS (" +
                        "SELECT " +
                        "  (x % 500_000)::LONG k, " +
                        "  (x % 500_000)::INT k2, " +
                        "  ('p_' || (x % 200_000))::VARCHAR vk, " +
                        "  (x % 10_000)::LONG u, " +
                        "  timestamp_sequence(0, 1_000L) ts " +
                        "FROM long_sequence(2_000_000)" +
                        ") TIMESTAMP(ts) PARTITION BY DAY",
                context
        );
        engine.execute(
                "CREATE TABLE tm AS (" +
                        "SELECT " +
                        "  (x / 7)::LONG mk, " +
                        "  timestamp_sequence(0, 1_000L) ts " +
                        "FROM long_sequence(100_000)" +
                        ") TIMESTAMP(ts) PARTITION BY DAY",
                context
        );

        fusedCountFactory = compiler.compile(
                "SELECT k, count(*) c FROM t GROUP BY k ORDER BY c DESC LIMIT 10",
                context
        ).getRecordCursorFactory();
        fusedCountDistinctFactory = compiler.compile(
                "SELECT vk, count_distinct(u) cd FROM t GROUP BY vk ORDER BY cd DESC LIMIT 10",
                context
        ).getRecordCursorFactory();
        limitOffsetFactory = compiler.compile(
                "SELECT k, count(*) c FROM t GROUP BY k ORDER BY c DESC LIMIT 1000, 1010",
                context
        ).getRecordCursorFactory();
        limitOffsetMultiColFactory = compiler.compile(
                "SELECT k, k2, count(*) c FROM t GROUP BY k, k2 ORDER BY c DESC LIMIT 1000, 1010",
                context
        ).getRecordCursorFactory();
        hysteresisFactory = compiler.compile(
                "SELECT mk, count(*) c FROM tm GROUP BY mk ORDER BY c DESC LIMIT 10",
                context
        ).getRecordCursorFactory();

        // Prepare var-size OrderedMap merge inputs (simulating merging 16 worker shards into empty dest).
        ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        keyTypes.add(ColumnType.LONG);
        keyTypes.add(ColumnType.VARCHAR);
        ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        valueTypes.add(ColumnType.LONG);
        varDestMap = new OrderedMap(1024 * 1024, keyTypes, valueTypes, 65_536, 0.7, Integer.MAX_VALUE);
        varSrcMaps = new ObjList<>(MERGE_MAPS);
        for (int m = 0; m < MERGE_MAPS; m++) {
            OrderedMap src = new OrderedMap(256 * 1024, keyTypes, valueTypes, 16_384, 0.7, Integer.MAX_VALUE);
            Rnd rnd = new Rnd(m + 1, m + 1);
            for (int j = 0; j < MERGE_KEYS_PER_MAP; j++) {
                MapKey key = src.withKey();
                if (j % 4 == 0) {
                    key.putLong(j);
                    key.putVarchar(new Utf8String("shared_prefix_url_path_" + j));
                } else {
                    long r = rnd.nextLong();
                    key.putLong(r);
                    key.putVarchar(new Utf8String("unique_url_path_" + m + "_" + j));
                }
                MapValue val = key.createValue();
                val.putLong(0, 1);
            }
            varSrcMaps.add(src);
        }
    }

    @TearDown
    public void tearDown() throws Exception {
        Misc.free(varDestMap);
        Misc.freeObjList(varSrcMaps);
        fusedCountFactory = Misc.free(fusedCountFactory);
        fusedCountDistinctFactory = Misc.free(fusedCountDistinctFactory);
        limitOffsetFactory = Misc.free(limitOffsetFactory);
        limitOffsetMultiColFactory = Misc.free(limitOffsetMultiColFactory);
        hysteresisFactory = Misc.free(hysteresisFactory);
        workerPool.halt();
        compiler = Misc.free(compiler);
        context = Misc.free(context);
        engine = Misc.free(engine);
        try (var paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (Exception ignored) {
                }
            });
        }
    }

    private long runFactory(RecordCursorFactory factory, int colIdx, Blackhole bh) throws Exception {
        long rows = 0;
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                bh.consume(rec.getLong(colIdx));
                rows++;
            }
        }
        return rows;
    }
}

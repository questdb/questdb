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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Misc;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;

/**
 * Cost of ORDER BY over columns that hold NULL, with and without a written NULL placement. The table and the
 * set-up use no clause, so the queries without one also run on a checkout that does not know it. The query is
 * selected with the {@code query} parameter: pick the ones that the checkout parses.
 * <p>
 * The table holds 1,000,000 rows, and 10% of the DOUBLE x, the LONG l and the VARCHAR v are NULL.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED")
public class OrderByNullsBenchmark {
    private static final int WORKERS = 4;
    @Param({
            "x_desc_nulls_last_limit", "x_is_null_desc_limit", "x_desc_limit", "x_nulls_last_limit", "x_limit", "x_full",
            "l_full", "l_limit", "l_nulls_last_full", "l_nulls_last_limit", "l_i_full", "l_i_limit",
            "v_full", "v_limit", "v_nulls_last_full", "v_nulls_last_limit",
            "i_limit", "i_nulls_last_limit", "l_desc_limit", "l_desc_nulls_first_limit", "x_desc_nulls_first_limit"
    })
    public String query;
    @Param({"1000000"})
    public int rowCount;
    private SqlCompiler compiler;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;
    private WorkerPool workerPool;

    @Benchmark
    public void run(Blackhole blackhole) throws Exception {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            final int tag = ColumnType.tagOf(factory.getMetadata().getColumnType(0));
            while (cursor.hasNext()) {
                switch (tag) {
                    case ColumnType.DOUBLE -> blackhole.consume(record.getDouble(0));
                    case ColumnType.LONG -> blackhole.consume(record.getLong(0));
                    case ColumnType.INT -> blackhole.consume(record.getInt(0));
                    default -> blackhole.consume(record.getVarcharA(0));
                }
            }
        }
    }

    @Setup(Level.Trial)
    public void setup() throws Exception {
        root = Files.createTempDirectory("order-by-nulls");
        final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(root.toString());
        engine = new CairoEngine(configuration);
        workerPool = new WorkerPool(() -> WORKERS);
        WorkerPoolUtils.setupQueryJobs(workerPool, engine);
        workerPool.start();
        context = new SqlExecutionContextImpl(engine, WORKERS)
                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext());
        compiler = engine.getSqlCompiler();
        engine.execute(
                "create table t as (select"
                        + " case when rnd_int(0, 9, 0) = 0 then null else rnd_double() end x,"
                        + " case when rnd_int(0, 9, 0) = 0 then null else rnd_long() end l,"
                        + " rnd_int() i,"
                        + " case when rnd_int(0, 9, 0) = 0 then null else rnd_str(5, 12, 0)::varchar end v"
                        + " from long_sequence(" + rowCount + "))",
                context
        );
        factory = compiler.compile(sql(), context).getRecordCursorFactory();
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
        factory = Misc.free(factory);
        workerPool.halt();
        compiler = Misc.free(compiler);
        context = Misc.free(context);
        engine = Misc.free(engine);
        try (var paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private String sql() {
        return switch (query) {
            case "x_desc_nulls_last_limit" -> "select x from t order by x desc nulls last limit 10";
            case "x_is_null_desc_limit" -> "select x from t order by x is null, x desc limit 10";
            case "x_desc_limit" -> "select x from t order by x desc limit 10";
            case "x_nulls_last_limit" -> "select x from t order by x nulls last limit 10";
            case "x_limit" -> "select x from t order by x limit 10";
            case "x_full" -> "select x from t order by x";
            case "l_full" -> "select l from t order by l";
            case "l_limit" -> "select l from t order by l limit 10";
            case "l_nulls_last_full" -> "select l from t order by l nulls last";
            case "l_nulls_last_limit" -> "select l from t order by l nulls last limit 10";
            case "l_i_full" -> "select l, i from t order by l, i";
            case "l_i_limit" -> "select l, i from t order by l, i limit 10";
            case "v_full" -> "select v from t order by v";
            case "v_limit" -> "select v from t order by v limit 10";
            case "v_nulls_last_full" -> "select v from t order by v nulls last";
            case "v_nulls_last_limit" -> "select v from t order by v nulls last limit 10";
            case "i_limit" -> "select i from t order by i limit 10";
            case "i_nulls_last_limit" -> "select i from t order by i nulls last limit 10";
            case "l_desc_limit" -> "select l from t order by l desc limit 10";
            case "l_desc_nulls_first_limit" -> "select l from t order by l desc nulls first limit 10";
            case "x_desc_nulls_first_limit" -> "select x from t order by x desc nulls first limit 10";
            default -> throw new IllegalArgumentException("unknown query: " + query);
        };
    }
}

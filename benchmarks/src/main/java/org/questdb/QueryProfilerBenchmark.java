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
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.std.Files;
import io.questdb.std.Misc;
import io.questdb.std.str.Path;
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

import java.util.concurrent.TimeUnit;

/**
 * Measures the cost of query attribution on a cached plan. Compare runs with
 * no agent, an idle agent and a JFR recording via JMH's -jvmArgsAppend.
 * The groupByOnCaller case uses a parallel group-by plan without a worker
 * pool. The calling thread executes every reduction task.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(3)
public class QueryProfilerBenchmark {
    @Param({"point", "indexed", "scan", "groupByOnCaller"})
    public String query;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private String root;

    @Benchmark
    public long execute() throws SqlException {
        try (var cursor = factory.getCursor(context)) {
            final var record = cursor.getRecord();
            long sum = 0;
            while (cursor.hasNext()) {
                sum += record.getLong(0);
            }
            return sum;
        }
    }

    @Setup
    public void setup() throws Exception {
        root = java.nio.file.Files.createTempDirectory("query-profiler-").toString();
        final var configuration = new DefaultCairoConfiguration(root) {
            @Override
            public int getSqlPageFrameMaxRows() {
                return 32_768;
            }
        };
        engine = new CairoEngine(configuration);
        context = new SqlExecutionContextImpl(engine, 2) {
            @Override
            public boolean shouldLogSql() {
                return false;
            }
        }.with(
                configuration.getFactoryProvider().getSecurityContextFactory().getRootContext()
        );
        context.setParallelGroupByEnabled(true);
        engine.execute("CREATE TABLE t (sym SYMBOL INDEX, v LONG)", context);
        engine.execute("INSERT INTO t SELECT (x % 1024)::STRING, x FROM long_sequence(1_048_576)", context);
        factory = engine.select(switch (query) {
            case "point" -> "SELECT v FROM t WHERE sym = '17' LIMIT 1";
            case "indexed" -> "SELECT sum(v) FROM t WHERE sym = '17'";
            case "scan" -> "SELECT v FROM t";
            case "groupByOnCaller" -> "SELECT sum(v + 1) FROM t";
            default -> throw new IllegalArgumentException(query);
        }, context);
        if (!(factory instanceof QueryProgress)) {
            throw new IllegalStateException("query tracking is off");
        }
    }

    @TearDown
    public void tearDown() {
        Misc.free(factory);
        Misc.free(context);
        Misc.free(engine);
        try (Path path = new Path()) {
            Files.rmdir(path.of(root).slash(), true);
        }
    }
}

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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.LogFactory;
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
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgsAppend = {"--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED", "--enable-native-access=ALL-UNNAMED"})
public class SqlJitConstantConditionBenchmark {
    private static final String TEN_CLIENTS = "('C0', 'C100', 'C200', 'C300', 'C400', 'C500', 'C600', 'C700', 'C800', 'C900')";
    private static final String TWO_CLIENTS = "('C0', 'C500')";
    private static final String WHERE_FOUR_PARAMETERS = " WHERE ('*' IN @clients OR client IN @clients)"
            + " AND ('*' IN @accounts OR account IN @accounts)"
            + " AND ('*' IN @exchanges OR exchange IN @exchanges)"
            + " AND ('*' IN @instruments OR instrument IN @instruments)";
    private static final String WHERE_ONE_PARAMETER = " WHERE '*' IN @clients OR client IN @clients";

    @Param({"PLAIN", "ONE_SET", "ONE_SET_THREE_NOT_SET", "TWO_SET_TWO_NOT_SET", "NOT_SET", "ONE_SET_TEN_VALUES"})
    public Filter filter;
    @Param({"ENABLED", "DISABLED"})
    public JitMode jitMode;
    private SqlCompilerImpl compiler;
    private RecordCursorFactory countFactory;
    private SqlExecutionContextImpl ctx;
    private CairoEngine engine;
    private RecordCursorFactory latestOnFactory;
    private RecordCursorFactory sumFactory;
    private Path tempRoot;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(SqlJitConstantConditionBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
        LogFactory.haltInstance();
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        try {
            configureQuietLogging();
            tempRoot = Files.createTempDirectory("sqljitconstantconditionbench-");
            final CairoConfiguration configuration = new DefaultCairoConfiguration(tempRoot.toString());
            engine = new CairoEngine(configuration);
            ctx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public boolean shouldLogSql() {
                    return false;
                }
            }.with(
                    configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                    null,
                    null,
                    -1,
                    null
            );
            compiler = new SqlCompilerImpl(engine);
            engine.execute("""
                    CREATE TABLE orders AS (
                      SELECT ('C' || (x % 1000))::SYMBOL client,
                             CASE WHEN x = 1 THEN 'A0' ELSE 'A' || (1 + (x % 2999)) END::SYMBOL account,
                             ('X' || ((x / 1000) % 5))::SYMBOL exchange,
                             ('I' || ((x / 5000) % 500))::SYMBOL instrument,
                             x qty,
                             timestamp_sequence('2024-01-01', 10_000) ts
                      FROM long_sequence(5_000_000)
                    ), INDEX(account) TIMESTAMP(ts) PARTITION BY DAY
                    """, ctx);
            ctx.setJitMode(jitMode == JitMode.ENABLED ? SqlJitMode.JIT_MODE_ENABLED : SqlJitMode.JIT_MODE_DISABLED);
            countFactory = compiler.compile(filter.declare + "SELECT count() FROM orders" + filter.where, ctx).getRecordCursorFactory();
            sumFactory = compiler.compile(filter.declare + "SELECT sum(qty) FROM orders" + filter.where, ctx).getRecordCursorFactory();
            latestOnFactory = compiler.compile(
                    filter.declare + "SELECT count() FROM (SELECT qty FROM orders" + filter.where + " LATEST ON ts PARTITION BY account)",
                    ctx
            ).getRecordCursorFactory();
            final RecordCursorFactory latestOnBase = latestOnFactory.getBaseFactory();
            System.out.println("filter=" + filter + " jitMode=" + jitMode
                    + " count usesCompiledFilter=" + countFactory.usesCompiledFilter()
                    + " sum usesCompiledFilter=" + sumFactory.usesCompiledFilter()
                    + " latestOn usesCompiledFilter=" + latestOnFactory.usesCompiledFilter()
                    + " latestOn usesIndex=" + (latestOnBase != null && latestOnBase.usesIndex())
                    + " count=" + testCount()
                    + " sum=" + testSum()
                    + " latestOn=" + testLatestOn());
        } catch (Throwable th) {
            try {
                tearDown();
            } catch (Throwable cleanup) {
                th.addSuppressed(cleanup);
            }
            throw th;
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
        countFactory = Misc.free(countFactory);
        sumFactory = Misc.free(sumFactory);
        latestOnFactory = Misc.free(latestOnFactory);
        compiler = Misc.free(compiler);
        ctx = Misc.free(ctx);
        engine = Misc.free(engine);
        if (tempRoot != null) {
            try (Stream<Path> paths = Files.walk(tempRoot)) {
                paths.sorted(Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
            }
            tempRoot = null;
        }
    }

    @Benchmark
    public long testCount() throws SqlException {
        return readLong(countFactory);
    }

    @Benchmark
    public long testLatestOn() throws SqlException {
        return readLong(latestOnFactory);
    }

    @Benchmark
    public long testSum() throws SqlException {
        return readLong(sumFactory);
    }

    private static void configureQuietLogging() throws IOException {
        if (System.getProperty(LogFactory.CONFIG_SYSTEM_PROPERTY) != null) {
            return;
        }
        final Path conf = Files.createTempFile("sqlJitConstCondBenchLog-", ".conf");
        conf.toFile().deleteOnExit();
        Files.writeString(conf, """
                writers=stdout
                w.stdout.class=io.questdb.log.LogConsoleWriter
                w.stdout.level=ERROR
                """);
        System.setProperty(LogFactory.CONFIG_SYSTEM_PROPERTY, conf.toString());
    }

    private long readLong(RecordCursorFactory factory) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            return cursor.hasNext() ? cursor.getRecord().getLong(0) : -1;
        }
    }

    public enum Filter {
        PLAIN("", " WHERE client IN " + TWO_CLIENTS),
        ONE_SET("DECLARE @clients := " + TWO_CLIENTS + " ", WHERE_ONE_PARAMETER),
        ONE_SET_THREE_NOT_SET(
                "DECLARE @clients := " + TWO_CLIENTS + ", @accounts := ('*',), @exchanges := ('*',), @instruments := ('*',) ",
                WHERE_FOUR_PARAMETERS
        ),
        TWO_SET_TWO_NOT_SET(
                "DECLARE @clients := " + TWO_CLIENTS + ", @accounts := ('*',), @exchanges := ('X0', 'X1'), @instruments := ('*',) ",
                WHERE_FOUR_PARAMETERS
        ),
        NOT_SET("DECLARE @clients := ('*',) ", WHERE_ONE_PARAMETER),
        ONE_SET_TEN_VALUES("DECLARE @clients := " + TEN_CLIENTS + " ", WHERE_ONE_PARAMETER);

        private final String declare;
        private final String where;

        Filter(String declare, String where) {
            this.declare = declare;
            this.where = where;
        }
    }

    public enum JitMode {
        ENABLED, DISABLED
    }
}

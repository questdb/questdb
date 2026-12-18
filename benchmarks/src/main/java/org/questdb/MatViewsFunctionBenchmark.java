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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.LogFactory;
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
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.concurrent.TimeUnit;

/**
 * Measures a full read of {@code SELECT * FROM materialized_views()} over {@link #VIEW_COUNT} valid views. For a view
 * with {@code REFRESH LIMIT}, the function computes {@code backfill_max_ts} from the base table's newest row, which it
 * reads through a base table reader from the reader pool; a view without a limit reads no base table. The difference
 * between the two {@code limit} cases is the cost of those base reads.
 * <ul>
 *     <li>{@code limit}: {@code none}, or {@code 1h}, which {@code ALTER MATERIALIZED VIEW ... SET REFRESH LIMIT 1 HOUR}
 *     sets on every view;</li>
 *     <li>{@code baseCount}: the views share one base table, or each view has a base table of its own, so that the
 *     reads take {@code VIEW_COUNT} pooled readers.</li>
 * </ul>
 * The {@code none} case runs on builds without {@code backfill_max_ts} as well. Run it with
 * {@code java -cp benchmarks/target/benchmarks.jar org.questdb.MatViewsFunctionBenchmark}.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 3, jvmArgsAppend = {"--add-opens=java.base/java.lang=ALL-UNNAMED", "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED"})
public class MatViewsFunctionBenchmark {
    private static final long HOUR_MICROS = 3_600_000_000L;
    // 2024-01-01T00:00:00Z
    private static final long START_MICROS = 1_704_067_200_000_000L;
    private static final int VIEW_COUNT = 100;
    @Param({"1", "100"})
    public int baseCount;
    @Param({"none", "1h"})
    public String limit;
    private SqlCompiler compiler;
    private SqlExecutionContext context;
    private Path dbRoot;
    private CairoEngine engine;
    private RecordCursorFactory factory;

    public static void main(String[] args) throws RunnerException {
        final Options opt = new OptionsBuilder()
                .include(MatViewsFunctionBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public long readMatViews() throws SqlException {
        long hash = 0;
        final RecordMetadata metadata = factory.getMetadata();
        final int columnCount = metadata.getColumnCount();
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                // reads every column, as a client of SELECT * does
                for (int i = 0; i < columnCount; i++) {
                    hash = hash * 31 + readColumn(record, metadata.getColumnType(i), i);
                }
            }
        }
        return hash;
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        dbRoot = Files.createTempDirectory("mvFunctionBench-");
        final CairoConfiguration configuration = new DefaultCairoConfiguration(dbRoot.toString());
        engine = new CairoEngine(configuration);
        // swaps the no-op mat view state store for the real one
        engine.load();
        context = new SqlExecutionContextImpl(engine, 1).with(
                configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                null,
                null,
                -1,
                null
        );
        compiler = engine.getSqlCompiler();
        for (int b = 0; b < baseCount; b++) {
            engine.execute("CREATE TABLE base" + b + " (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            // two days of rows, one per minute
            engine.execute(
                    "INSERT INTO base" + b + " SELECT 's' || (x % 8), 100.0 + x % 97, (" + START_MICROS + " + (x - 1) * 60_000_000L)::timestamp FROM long_sequence(2_880)",
                    context
            );
        }
        for (int v = 0; v < VIEW_COUNT; v++) {
            engine.execute(
                    "CREATE MATERIALIZED VIEW mv" + v + " AS (SELECT ts, sym, last(price) AS price FROM base" + (v % baseCount) + " SAMPLE BY 1h) PARTITION BY DAY",
                    context
            );
            if (!"none".equals(limit)) {
                engine.execute("ALTER MATERIALIZED VIEW mv" + v + " SET REFRESH LIMIT 1 HOUR", context);
            }
        }
        try (
                ApplyWal2TableJob walApplyJob = new ApplyWal2TableJob(engine, 0);
                MatViewRefreshJob refreshJob = new MatViewRefreshJob(0, engine, 1)
        ) {
            drainWal(walApplyJob);
            //noinspection StatementWithEmptyBody
            while (refreshJob.run()) ;
            drainWal(walApplyJob);
        }
        factory = compiler.compile("SELECT * FROM materialized_views()", context).getRecordCursorFactory();
        checkViews();
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        factory.close();
        compiler.close();
        context.close();
        engine.close();
        deleteRecursively(dbRoot);
        LogFactory.haltInstance();
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        Files.walkFileTree(dir, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult postVisitDirectory(Path d, IOException exc) throws IOException {
                Files.delete(d);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    private static long readColumn(Record record, int columnType, int column) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.STRING -> {
                final CharSequence value = record.getStrA(column);
                yield value != null ? value.length() : -1;
            }
            case ColumnType.INT -> record.getInt(column);
            case ColumnType.LONG -> record.getLong(column);
            case ColumnType.TIMESTAMP -> record.getTimestamp(column);
            default -> throw new IllegalStateException("unexpected column type: " + ColumnType.nameOf(columnType));
        };
    }

    // Every view is valid and refreshed, and, with a limit, reports a backfill_max_ts an hour below the base's newest
    // row, so the benchmark measures the read the views' state allows, not an error path.
    private void checkViews() throws SqlException {
        final String sql = "SELECT count() FROM materialized_views() WHERE view_status = 'valid' AND refresh_base_table_txn > 0";
        try (
                RecordCursorFactory countFactory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = countFactory.getCursor(context)
        ) {
            final long validCount = cursor.hasNext() ? cursor.getRecord().getLong(0) : -1;
            if (validCount != VIEW_COUNT) {
                throw new IllegalStateException("views are not valid and refreshed [count=" + validCount + ']');
            }
        }
        if (!"none".equals(limit)) {
            // the base's newest row is at START + 47h 59m, its bucket floor at START + 47h, one hour lower START + 46h
            final String limitSql = "SELECT count() FROM materialized_views() WHERE backfill_max_ts = " + (START_MICROS + 46 * HOUR_MICROS) + "::timestamp";
            try (
                    RecordCursorFactory countFactory = compiler.compile(limitSql, context).getRecordCursorFactory();
                    RecordCursor cursor = countFactory.getCursor(context)
            ) {
                final long limitedCount = cursor.hasNext() ? cursor.getRecord().getLong(0) : -1;
                if (limitedCount != VIEW_COUNT) {
                    throw new IllegalStateException("views report an unexpected backfill_max_ts [count=" + limitedCount + ']');
                }
            }
        }
    }

    private void drainWal(ApplyWal2TableJob walApplyJob) {
        //noinspection StatementWithEmptyBody
        while (walApplyJob.run()) ;
        if (new CheckWalTransactionsJob(engine).run()) {
            //noinspection StatementWithEmptyBody
            while (walApplyJob.run()) ;
        }
    }
}

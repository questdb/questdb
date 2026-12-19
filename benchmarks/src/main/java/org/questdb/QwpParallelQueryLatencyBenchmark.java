/*******************************************************************************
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

import io.questdb.ServerMain;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.std.Os;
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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Latency of a parallel query that a QWP client sends to an embedded server with four query workers, the consumer of
 * the query being the connection's fiber on the query runtime. {@code IDLE} lets the workers park between queries, as
 * on a lightly loaded server: their idle thresholds are low and each query follows a 20 ms pause, so they sleep in
 * 10 ms parks when it arrives. {@code BUSY} sends the queries back to back with the default thresholds.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgsAppend = {
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--enable-native-access=ALL-UNNAMED",
        "--sun-misc-unsafe-memory-access=allow"
})
public class QwpParallelQueryLatencyBenchmark {
    private final QwpColumnBatchHandler handler = new QwpColumnBatchHandler() {
        @Override
        public void onBatch(QwpColumnBatch batch) {
        }

        @Override
        public void onEnd(long totalRows) {
        }

        @Override
        public void onError(byte status, String message) {
            throw new IllegalStateException("query failed [status=" + status + ", message=" + message + ']');
        }
    };
    @Param({"BUSY", "IDLE"})
    public String arrival;
    @Param({"batch", "legacy"})
    public String engine;
    @Param({"4000000"})
    public int rows;
    @Param({"SCAN", "GROUP_BY", "HASH_JOIN"})
    public String shape;
    private QwpQueryClient client;
    private ServerMain server;
    private String sql;
    private Path tempRoot;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(QwpParallelQueryLatencyBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public void query() {
        client.execute(sql, handler);
    }

    @Setup(Level.Invocation)
    public void pause() {
        if (arrival.equals("IDLE")) {
            Os.sleep(20);
        }
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        tempRoot = Files.createTempDirectory("qwpparallelquerylatency-");
        final Map<String, String> env = new HashMap<>();
        env.put("QDB_HTTP_NET_BIND_TO", "127.0.0.1:0");
        env.put("QDB_HTTP_MIN_ENABLED", "false");
        env.put("QDB_PG_ENABLED", "false");
        env.put("QDB_LINE_TCP_ENABLED", "false");
        env.put("QDB_HTTP_WORKER_COUNT", "1");
        env.put("QDB_SHARED_QUERY_WORKER_COUNT", "4");
        env.put("QDB_CAIRO_SQL_QUERY_ENGINE", engine);
        env.put("QDB_TELEMETRY_ENABLED", "false");
        if (arrival.equals("IDLE")) {
            env.put("QDB_SHARED_WORKER_NAP_THRESHOLD", "10");
            env.put("QDB_SHARED_WORKER_SLEEP_THRESHOLD", "100");
        }
        server = ServerMain.create(tempRoot.toString(), env);
        server.start();
        server.getEngine().execute("CREATE TABLE t AS (SELECT x, x % 1_000 k, x::DOUBLE v, timestamp_sequence(0, 100_000) ts "
                + "FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
        server.getEngine().execute("CREATE TABLE d AS (SELECT x k, x % 10 g FROM long_sequence(1_000))");
        sql = switch (shape) {
            case "SCAN" -> "SELECT x, v FROM t WHERE x % 10_000 = 0";
            case "GROUP_BY" -> "SELECT k, sum(v) s FROM t GROUP BY k";
            case "HASH_JOIN" -> "SELECT t.x, d.g FROM t JOIN d ON t.k = d.k WHERE t.x % 10_000 = 7";
            default -> throw new IllegalArgumentException(shape);
        };
        client = QwpQueryClient.newPlainText("127.0.0.1", server.getHttpServerPort());
        client.connect();
        client.execute(sql, handler);
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
        if (client != null) {
            client.close();
            client = null;
        }
        if (server != null) {
            server.close();
            server = null;
        }
        if (tempRoot != null && Files.exists(tempRoot)) {
            try (Stream<Path> stream = Files.walk(tempRoot)) {
                stream.sorted(Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (Exception ignore) {
                        // best effort
                    }
                });
            }
        }
    }
}

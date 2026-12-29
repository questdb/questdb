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
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableWriter;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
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
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;

/**
 * Append one existing symbol per commit, then resolve names through an open
 * table reader. Keep the dictionary size fixed and leave partition indexes
 * out of the workload to isolate the symbol map's own index.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Thread)
@Threads(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = {
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
        "--sun-misc-unsafe-memory-access=allow",
        "--enable-native-access=ALL-UNNAMED"
})
public class SymbolMapReloadBenchmark {
    private final ObjList<String> probes = new ObjList<>();
    @Param({"1", "256"})
    public int lookups;
    @Param({"8", "262144"})
    public int symbolCount;
    private CairoEngine engine;
    private TableReader reader;
    private String root;
    private long timestamp;
    private TableWriter writer;

    @Benchmark
    public long commitAndResolve() {
        append("0");
        writer.commit();
        reader.reload();
        final SymbolMapReader symbols = reader.getSymbolMapReader(0);
        long sum = reader.size();
        for (int i = 0; i < lookups; i++) {
            sum += symbols.keyOf(probes.getQuick(i));
        }
        return sum;
    }

    @Setup
    public void setUp() throws Exception {
        root = Files.createTempDirectory("symbol-reload").toString();
        final CairoConfiguration configuration = new DefaultCairoConfiguration(root);
        engine = new CairoEngine(configuration);
        try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(
                configuration.getFactoryProvider().getSecurityContextFactory().getRootContext()
        )) {
            engine.execute("CREATE TABLE x (s SYMBOL CAPACITY " + symbolCount + " NOCACHE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
        }
        writer = engine.getWriter(engine.verifyTableName("x"), "benchmark");
        final StringSink sink = new StringSink();
        for (int i = 0; i < symbolCount; i++) {
            sink.clear();
            sink.put(i);
            append(sink);
        }
        writer.commit();
        reader = engine.getReader("x");
        for (int i = 0; i < lookups; i++) {
            final int key = lookups <= symbolCount ? (i + 1) * symbolCount / lookups - 1 : i % symbolCount;
            probes.add(Integer.toString(key));
        }
    }

    @TearDown
    public void tearDown() throws IOException {
        reader.close();
        writer.close();
        engine.close();
        try (Path path = new Path().of(root)) {
            if (!FilesFacadeImpl.INSTANCE.rmdir(path)) {
                throw new IOException("could not delete " + path);
            }
        }
    }

    private void append(CharSequence symbol) {
        final TableWriter.Row row = writer.newRow(++timestamp);
        row.putSym(0, symbol);
        row.append();
    }
}

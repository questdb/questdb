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

package io.questdb.test.griffin.fuzz;

import io.questdb.cairo.CairoEngine;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.ObjList;
import org.junit.Assert;

import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.ObjectInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

final class ReleasedReference {
    private static final String CONTROL = "select 1 + 1 as value";
    private static final Log LOG = LogFactory.getLog(ReleasedReference.class);

    static void verify(
            Path jar,
            Path work,
            CairoEngine engine,
            SqlExecutionContext context,
            ObjList<FuzzTable> tables,
            ObjList<GeneratedQuery> queries
    ) throws Exception {
        Assert.assertTrue("release oracle requires generated SQL", queries.size() > 0);
        Assert.assertTrue("missing release jar: " + jar, Files.isRegularFile(jar));
        Map<String, Difference> differences = readDifferences();
        Difference[] cases = new Difference[queries.size()];
        Path db = Path.of(engine.getConfiguration().getDbRoot());
        try (var entries = Files.walk(db)) {
            for (var entry : (Iterable<Path>) entries::iterator) {
                Files.copy(entry, work.resolve("db").resolve(db.relativize(entry)));
            }
        }
        try (var writer = Files.newBufferedWriter(work.resolve("queries"))) {
            for (int i = 0; i < tables.size(); i++) {
                writeSql(writer, "select * from " + tables.getQuick(i).getName());
            }
            writeSql(writer, CONTROL);
            for (int i = 0; i < queries.size(); i++) {
                GeneratedQuery query = queries.getQuick(i);
                cases[i] = differences.get(digest(query.sql()));
                writeSql(writer, query.sql());
                String alternate = alternate(query, cases[i]);
                if (alternate != null) {
                    writeSql(writer, alternate);
                }
            }
        }
        runRelease(jar, work, engine.getConfiguration().isColumnAliasExpressionEnabled());
        QueryEngine previous = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        int matchedErrors = 0;
        int corrections = 0;
        try (var results = new ObjectInputStream(new BufferedInputStream(Files.newInputStream(work.resolve("results"))))) {
            for (int i = 0; i < tables.size(); i++) {
                String sql = "select * from " + tables.getQuick(i).getName();
                var actual = FuzzQueryProbe.run(engine, context, sql);
                var released = readResult(results);
                Assert.assertNull(sql, actual.error());
                Assert.assertEquals("release input schema: " + sql, actual.schema(), released.schema());
                Assert.assertEquals("release input rows: " + sql, actual.rows(), released.rows());
            }
            var control = readResult(results);
            assertMatches(CONTROL, FuzzQueryProbe.run(engine, context, CONTROL), control, true);
            String changedSql = "select 1 - 1 as value";
            var changed = FuzzQueryProbe.run(engine, context, changedSql);
            context.setQueryEngine(QueryEngine.LEGACY);
            assertMatches(changedSql, changed, FuzzQueryProbe.run(engine, context, changedSql), true);
            context.setQueryEngine(QueryEngine.BATCH);
            Assert.assertThrows(AssertionError.class, () -> assertMatches(CONTROL, changed, control, true));
            for (int i = 0; i < queries.size(); i++) {
                GeneratedQuery query = queries.getQuick(i);
                var released = readResult(results);
                Difference difference = cases[i];
                var reference = alternate(query, difference) == null ? null : readResult(results);
                var actual = FuzzQueryProbe.run(engine, context, query.sql());
                try {
                    assertMatches(query.sql(), actual, released, query.deterministic());
                } catch (AssertionError mismatch) {
                    if (difference != null) {
                        Assert.assertEquals(query.sql(), difference.released, signature(released, query.deterministic()));
                    }
                    if (reference != null && actual.error() == null && reference.error() == null) {
                        assertMatches(query.sql(), actual, reference, query.deterministic());
                    } else if (difference != null && difference.isDiagnostic() && actual.error() != null) {
                        Assert.assertEquals(query.sql(), difference.expected, signature(actual, query.deterministic()));
                    } else {
                        throw mismatch;
                    }
                    LOG.info().$("released difference [q=").$(i).$(", reason=")
                            .$(difference != null ? difference.reason : query.batchReferenceSql() != null ? "keyed SPLICE" : "set filter pushdown").I$();
                    corrections++;
                }
                if (actual.error() != null) {
                    matchedErrors++;
                }
            }
            Assert.assertNull("unexpected extra release result", results.readObject());
        } finally {
            context.setQueryEngine(previous);
        }
        LOG.info().$("released reference [tables=").$(tables.size()).$(", queries=").$(queries.size())
                .$(", expected diagnostics=").$(matchedErrors).$(", verified differences=").$(corrections).I$();
    }

    private static String alternate(GeneratedQuery query, Difference difference) {
        if (difference != null) {
            return difference.isDiagnostic() ? null : difference.expected;
        }
        if (query.batchReferenceSql() != null) {
            return query.batchReferenceSql();
        }
        return query.shape() == QueryShape.SET_OPERATION ? query.fencedSql() : null;
    }

    private static void assertMatches(String sql, FuzzQueryProbe.Result actual, FuzzQueryProbe.Result released, boolean deterministic) {
        Assert.assertEquals(sql, released.error(), actual.error());
        if (actual.error() == null) {
            Assert.assertEquals(sql, released.schema(), actual.schema());
            Assert.assertEquals(sql, released.count(), actual.count());
            if (deterministic && !actual.rows().equals(released.rows())
                    && !QueryRunner.rowsetEqualsWithFpTolerance(actual.rows(), released.rows(), actual.fp())) {
                Assert.assertEquals(sql, released.rows(), actual.rows());
            }
        }
    }

    private static Map<String, Difference> readDifferences() throws IOException {
        Map<String, Difference> differences = new HashMap<>();
        try (var reader = new BufferedReader(new InputStreamReader(
                Objects.requireNonNull(ReleasedReference.class.getResourceAsStream("release-10.2.0.tsv")), StandardCharsets.UTF_8
        ))) {
            for (String line; (line = reader.readLine()) != null; ) {
                if (!line.startsWith("#")) {
                    String[] fields = line.split("\t", -1);
                    Assert.assertEquals(line, 4, fields.length);
                    Assert.assertNull(line, differences.put(fields[0], new Difference(fields[1], fields[2], fields[3])));
                }
            }
        }
        return differences;
    }

    private static void runRelease(Path jar, Path work, boolean expressionAliases) throws Exception {
        Path classes = work.resolve("classes");
        for (Class<?> type : new Class<?>[]{FuzzQueryProbe.class, FuzzQueryProbe.Result.class, FuzzQueryProbe.TestConfiguration.class}) {
            String resource = type.getName().replace('.', '/') + ".class";
            Path file = classes.resolve(resource);
            Files.createDirectories(file.getParent());
            try (var data = type.getResourceAsStream("/" + resource)) {
                Files.copy(Objects.requireNonNull(data), file);
            }
        }
        Process process = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-XX:ActiveProcessorCount=2", "-Xmx1g", "--enable-native-access=ALL-UNNAMED",
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
                "-cp", jar.toAbsolutePath() + File.pathSeparator + classes,
                FuzzQueryProbe.class.getName(), work.toString(), Boolean.toString(expressionAliases)
        ).redirectErrorStream(true).redirectOutput(work.resolve("release.log").toFile()).start();
        try {
            Assert.assertTrue("released engine timed out", process.waitFor(10, TimeUnit.MINUTES));
            if (process.exitValue() != 0) {
                throw new AssertionError("released engine exited " + process.exitValue() + "\n" + Files.readString(work.resolve("release.log")));
            }
        } finally {
            process.destroyForcibly();
        }
    }

    private static String digest(String value) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
    }

    private static String signature(FuzzQueryProbe.Result result, boolean deterministic) throws Exception {
        if (result.error() != null) {
            return digest(result.error());
        }
        String[] rows = deterministic ? result.rows().split("\n", -1) : new String[0];
        Arrays.sort(rows);
        return digest(result.schema() + "\n" + result.count() + "\n" + String.join("\n", rows));
    }

    private static FuzzQueryProbe.Result readResult(ObjectInputStream results) throws Exception {
        return (FuzzQueryProbe.Result) Objects.requireNonNull(results.readObject(), "missing release result");
    }

    private static void writeSql(BufferedWriter writer, String sql) throws IOException {
        writer.write(Base64.getEncoder().encodeToString(sql.getBytes(StandardCharsets.UTF_8)));
        writer.newLine();
    }

    private record Difference(String released, String expected, String reason) {
        boolean isDiagnostic() {
            return expected.matches("[0-9a-f]{64}");
        }
    }
}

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

package io.questdb.test.griffin.engine.functions.catalogue;

import io.questdb.PropertyKey;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;

/**
 * Reads the VARCHAR {@code path} column of files(), import_files() and export_files(), which all
 * serve their rows through {@code FilesRecordCursor.FileRecord}. Empty-string comparisons, NULL
 * checks, {@code count(path)} and {@code length_bytes(path)} read the path through
 * {@code getVarcharSize()}.
 * <p>
 * The tests leave out {@code diskSizeHuman}: {@code FileRecord.getStrLen()} reports it as NULL, a
 * separate bug (bug-files-disksizehuman-strlen.md).
 */
public class FilesRecordCursorTest extends AbstractCairoTest {
    private static final int FILE_SIZE = 10;
    private static final String LONG_NAME = "x".repeat(100) + ".txt";
    // The files every root holds, in ORDER BY path order, which UTF-8 byte order and UTF-16 order
    // agree on. The names cover ASCII, a subdirectory, a 104-byte name and 2-, 3- and 4-byte UTF-8
    // characters, none of which has a Unicode decomposition that a file system could apply.
    private static final String[] PATHS = {
            "a.txt",
            "sub" + File.separator + "b.parquet",
            LONG_NAME,
            "\u0436.csv",
            "\u65E5\u672C.json",
            "\uD83D\uDE00.bin"
    };
    private static String exportRoot;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        inputRoot = TestUtils.unchecked(() -> temp.newFolder("import").getAbsolutePath());
        exportRoot = TestUtils.unchecked(() -> temp.newFolder("export").getAbsolutePath());
        staticOverrides.setProperty(PropertyKey.CAIRO_SQL_COPY_ROOT, inputRoot);
        staticOverrides.setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, exportRoot);
        AbstractCairoTest.setUpStatic();
    }

    @Before
    @Override
    public void setUp() {
        super.setUp();
        node1.setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, exportRoot);
        createFileSet(inputRoot);
        createFileSet(exportRoot);
    }

    @Test
    public void testPathEmptyComparison() throws Exception {
        assertMemoryLeak(() -> {
            final String allPaths = paths(PATHS);
            final StringSink comparisons = new StringSink();
            comparisons.put("path\te\tne\n");
            for (String path : PATHS) {
                comparisons.put(path).put("\tfalse\ttrue\n");
            }
            for (String source : sources()) {
                // EqVarcharStrFunctionFactory compares with '', EqVarcharFunctionFactory with ''::VARCHAR
                assertQuery("SELECT path FROM " + source + " WHERE path = '' ORDER BY path")
                        .noLeakCheck()
                        .returns("path\n");
                assertQuery("SELECT path FROM " + source + " WHERE path <> '' ORDER BY path")
                        .noLeakCheck()
                        .returns(allPaths);
                assertQuery("SELECT path FROM " + source + " WHERE path != '' ORDER BY path")
                        .noLeakCheck()
                        .returns(allPaths);
                assertQuery("SELECT path FROM " + source + " WHERE path = ''::VARCHAR ORDER BY path")
                        .noLeakCheck()
                        .returns("path\n");
                assertQuery("SELECT path FROM " + source + " WHERE path <> ''::VARCHAR ORDER BY path")
                        .noLeakCheck()
                        .returns(allPaths);
                assertQuery("SELECT path, path = '' e, path <> '' ne FROM " + source + " ORDER BY path")
                        .noLeakCheck()
                        .returns(comparisons);
                // no listed file has an empty name, so the filter keeps every row
                assertSqlCursors(
                        "SELECT path FROM " + source + " ORDER BY path",
                        "SELECT path FROM " + source + " WHERE path <> '' ORDER BY path"
                );

                // a bind variable compares the value rather than the size, and must agree
                bindVariableService.clear();
                bindVariableService.setStr(0, "");
                assertQuery("SELECT path FROM " + source + " WHERE path = $1 ORDER BY path")
                        .noLeakCheck()
                        .returns("path\n");
                assertQuery("SELECT path FROM " + source + " WHERE path <> $1 ORDER BY path")
                        .noLeakCheck()
                        .returns(allPaths);
                bindVariableService.clear();
                bindVariableService.setVarchar(0, new Utf8String(""));
                assertQuery("SELECT path FROM " + source + " WHERE path = $1 ORDER BY path")
                        .noLeakCheck()
                        .returns("path\n");
                assertQuery("SELECT path FROM " + source + " WHERE path <> $1 ORDER BY path")
                        .noLeakCheck()
                        .returns(allPaths);
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testPathEmptyComparisonAfterNewFile() throws Exception {
        assertMemoryLeak(() -> {
            try (RecordCursorFactory factory = select("SELECT path FROM import_files() WHERE path <> '' ORDER BY path")) {
                assertFactory(factory).withContext(sqlExecutionContext).returns(paths(PATHS));

                // the same factory lists the file created after it compiled
                createFile(inputRoot, "c.txt");
                assertFactory(factory).withContext(sqlExecutionContext).returns(paths(
                        "a.txt",
                        "c.txt",
                        "sub" + File.separator + "b.parquet",
                        LONG_NAME,
                        "\u0436.csv",
                        "\u65E5\u672C.json",
                        "\uD83D\uDE00.bin"
                ));

                // and nothing once the root is gone
                final FilesFacade ff = configuration.getFilesFacade();
                try (Path path = new Path()) {
                    path.of(inputRoot).$();
                    Assert.assertTrue(ff.rmdir(path));
                }
                assertFactory(factory).withContext(sqlExecutionContext).returns("path\n");
            }
        });
    }

    @Test
    public void testPathEmptyComparisonContexts() throws Exception {
        assertMemoryLeak(() -> {
            final String allPaths = paths(PATHS);
            final int n = PATHS.length;

            assertQuery("SELECT path = '' e, count() c FROM import_files() GROUP BY e ORDER BY e")
                    .noLeakCheck()
                    .expectSize()
                    .returns("e\tc\nfalse\t" + n + '\n');
            assertQuery("SELECT path FROM import_files() ORDER BY path = '', path")
                    .noLeakCheck()
                    .returns(allPaths);
            assertQuery("SELECT path FROM import_files() WHERE path <> '' ORDER BY path LIMIT 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns(paths(PATHS[0], PATHS[1]));
            assertQuery("SELECT path FROM import_files() WHERE path <> '' ORDER BY path LIMIT -2")
                    .noLeakCheck()
                    .expectSize()
                    .returns(paths(PATHS[n - 2], PATHS[n - 1]));
            assertQuery("SELECT path FROM (SELECT path FROM import_files()) WHERE path <> '' ORDER BY path")
                    .noLeakCheck()
                    .returns(allPaths);
            assertQuery("WITH f AS (SELECT path FROM import_files()) SELECT path FROM f WHERE path <> '' ORDER BY path")
                    .noLeakCheck()
                    .returns(allPaths);
            assertQuery("SELECT path FROM import_files() WHERE NOT (path = '') ORDER BY path")
                    .noLeakCheck()
                    .returns(allPaths);
            assertQuery("SELECT path FROM import_files() WHERE path <> '' AND diskSize > 0 ORDER BY path")
                    .noLeakCheck()
                    .returns(allPaths);

            // joins: the filter on the master, on either side of a CROSS JOIN, and on a LEFT JOIN slave
            assertQuery("SELECT a.path FROM import_files() a JOIN import_files() b ON a.path = b.path WHERE a.path <> '' ORDER BY a.path")
                    .noLeakCheck()
                    .expectSize()
                    .returns(allPaths);
            assertQuery("SELECT count() c FROM long_sequence(2) CROSS JOIN import_files() f WHERE f.path <> ''")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n" + 2 * n + '\n');
            assertQuery("SELECT count() c FROM import_files() f CROSS JOIN long_sequence(2) WHERE f.path <> ''")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n" + 2 * n + '\n');
            assertQuery("SELECT a.path FROM import_files() a LEFT JOIN import_files() b ON a.path = b.path WHERE b.path <> '' ORDER BY a.path")
                    .noLeakCheck()
                    .returns(allPaths);

            // set operations
            assertQuery("SELECT path FROM (SELECT path FROM import_files() WHERE path <> '' UNION ALL SELECT path FROM import_files() WHERE path = '') ORDER BY path")
                    .noLeakCheck()
                    .returns(allPaths);
            assertQuery("SELECT path FROM (SELECT path FROM import_files() WHERE path <> '' EXCEPT SELECT path FROM import_files() WHERE path = 'a.txt') ORDER BY path")
                    .noLeakCheck()
                    .returns(paths(PATHS[1], PATHS[2], PATHS[3], PATHS[4], PATHS[5]));
            assertQuery("SELECT path FROM import_files() WHERE path = '' INTERSECT SELECT path FROM import_files()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("path\n");

            // window function
            final StringSink rowNumbers = new StringSink();
            rowNumbers.put("path\trn\n");
            for (int i = 0; i < n; i++) {
                rowNumbers.put(PATHS[i]).put('\t').put(i + 1).put('\n');
            }
            assertQuery("SELECT path, row_number() OVER (ORDER BY path) rn FROM import_files() WHERE path <> '' ORDER BY path")
                    .noLeakCheck()
                    .expectSize()
                    .returns(rowNumbers);
        });
    }

    @Test
    public void testPathEmptyComparisonEmptyAndSingleFileDirectory() throws Exception {
        assertMemoryLeak(() -> {
            createEmptyDirectory(inputRoot);
            createEmptyDirectory(exportRoot);
            for (String source : sources()) {
                assertQuery("SELECT path FROM " + source + " WHERE path <> ''")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("path\n");
                assertQuery("SELECT count() c, count(path) cp FROM " + source)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("c\tcp\n0\t0\n");
            }

            // a single file
            createFile(inputRoot, "a.txt");
            createFile(exportRoot, "a.txt");
            for (String source : sources()) {
                assertQuery("SELECT path FROM " + source + " WHERE path <> ''")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("path\na.txt\n");
                assertQuery("SELECT count() c, count(path) cp FROM " + source)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("c\tcp\n1\t1\n");
            }
        });
    }

    @Test
    public void testPathEmptyComparisonInMatView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.000000Z', 1),
                        ('2024-01-01T01:00:00.000000Z', 2),
                        ('2024-01-02T00:00:00.000000Z', 3)
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv WITH BASE t AS (SELECT t.ts, count() c FROM t CROSS JOIN files('" + inputRoot
                    + "') f WHERE f.path <> '' SAMPLE BY 1d) PARTITION BY DAY");
            drainWalAndMatViewQueues();

            assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_status\tinvalidation_reason\nvalid\t\n");
            // every row of t meets every file
            final int n = PATHS.length;
            assertQuery("SELECT ts, c FROM mv")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\tc\n"
                            + "2024-01-01T00:00:00.000000Z\t" + 2 * n + '\n'
                            + "2024-01-02T00:00:00.000000Z\t" + n + '\n');
        });
    }

    @Test
    public void testPathLengthBytes() throws Exception {
        assertMemoryLeak(() -> {
            final StringSink expected = new StringSink();
            expected.put("path\tl\n");
            for (String path : PATHS) {
                expected.put(path).put('\t').put(path.getBytes(StandardCharsets.UTF_8).length).put('\n');
            }
            for (String source : sources()) {
                assertQuery("SELECT path, length_bytes(path) l FROM " + source + " ORDER BY path")
                        .noLeakCheck()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testPathNullChecks() throws Exception {
        assertMemoryLeak(() -> {
            final String allPaths = paths(PATHS);
            for (String source : sources()) {
                assertQuery("SELECT path FROM " + source + " WHERE path IS NULL ORDER BY path")
                        .noLeakCheck()
                        .returns("path\n");
                assertQuery("SELECT path FROM " + source + " WHERE path IS NOT NULL ORDER BY path")
                        .noLeakCheck()
                        .returns(allPaths);
                // = NULL means IS NULL
                assertQuery("SELECT path FROM " + source + " WHERE path = NULL ORDER BY path")
                        .noLeakCheck()
                        .returns("path\n");
                // LIKE '%' matches every value that is not NULL
                assertQuery("SELECT path FROM " + source + " WHERE path LIKE '%' ORDER BY path")
                        .noLeakCheck()
                        .returns(allPaths);
                assertQuery("SELECT count() c, count(path) cp FROM " + source)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("c\tcp\n" + PATHS.length + '\t' + PATHS.length + '\n');
                // no listed file has a NULL name
                assertSqlCursors(
                        "SELECT path FROM " + source + " ORDER BY path",
                        "SELECT path FROM " + source + " WHERE path IS NOT NULL ORDER BY path"
                );
            }
        });
    }

    private static void createFile(String root, String relativePath) {
        try (Path path = new Path()) {
            path.of(root).concat(relativePath);
            final long fd = Files.openRW(path.$());
            Assert.assertTrue(fd > -1);
            try {
                final long mem = Unsafe.malloc(FILE_SIZE, MemoryTag.NATIVE_DEFAULT);
                try {
                    for (int i = 0; i < FILE_SIZE; i++) {
                        Unsafe.putByte(mem + i, (byte) ('A' + i));
                    }
                    Assert.assertEquals(FILE_SIZE, Files.write(fd, mem, FILE_SIZE, 0));
                } finally {
                    Unsafe.free(mem, FILE_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                Files.close(fd);
            }
        }
    }

    private static String paths(String... paths) {
        final StringSink sink = new StringSink();
        sink.put("path\n");
        for (String path : paths) {
            sink.put(path).put('\n');
        }
        return sink.toString();
    }

    private static String[] sources() {
        return new String[]{"import_files()", "export_files()", "files('" + inputRoot + "')"};
    }

    private void createEmptyDirectory(String root) {
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path()) {
            path.of(root).$();
            if (ff.exists(path.$())) {
                Assert.assertTrue(ff.rmdir(path));
            }
            Assert.assertEquals(0, ff.mkdir(path.$(), 493));
        }
    }

    private void createFileSet(String root) {
        createEmptyDirectory(root);
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path()) {
            Assert.assertEquals(0, ff.mkdir(path.of(root).concat("sub").$(), 493));
        }
        for (String relativePath : PATHS) {
            createFile(root, relativePath);
        }
    }
}

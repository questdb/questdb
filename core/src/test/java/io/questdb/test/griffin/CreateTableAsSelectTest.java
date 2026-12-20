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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.TableUtils;
import io.questdb.griffin.SqlException;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongHashSet;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.atomic.AtomicBoolean;

public class CreateTableAsSelectTest extends AbstractCairoTest {

    @Test
    public void testCreateAsSelectAndLikeIsInvalid() throws Exception {
        assertMemoryLeak(() -> {
            createSrcTable();

            assertQuery("create table dest as (select * from src) like src")
                    .fails(41, "unexpected token [like]");
        });
    }

    @Test
    public void testCreateAsSelectCastRejectsPairNoCopierConverts() throws Exception {
        assertMemoryLeak(() -> {
            final String ctas = "CREATE TABLE dest AS (SELECT x::int i, x l, rnd_float() f, x::double d, x::date dt, "
                    + "x::timestamp t, x::long256 h, '11111111-1111-1111-1111-111111111111'::uuid u, ##101 g "
                    + "FROM long_sequence(1)), CAST(";
            assertQuery(ctas + "i AS CHAR)").fails(ctas.length(), "unsupported cast [column=i, from=INT, to=CHAR]");
            assertQuery(ctas + "l AS CHAR)").fails(ctas.length(), "unsupported cast [column=l, from=LONG, to=CHAR]");
            assertQuery(ctas + "f AS CHAR)").fails(ctas.length(), "unsupported cast [column=f, from=FLOAT, to=CHAR]");
            assertQuery(ctas + "d AS CHAR)").fails(ctas.length(), "unsupported cast [column=d, from=DOUBLE, to=CHAR]");
            assertQuery(ctas + "dt AS CHAR)").fails(ctas.length(), "unsupported cast [column=dt, from=DATE, to=CHAR]");
            assertQuery(ctas + "t AS CHAR)")
                    .fails(ctas.length(), "unsupported cast [column=t, from=TIMESTAMP, to=CHAR]");
            assertQuery(ctas + "h AS UUID)").fails(ctas.length(), "unsupported cast [column=h, from=LONG256, to=UUID]");
            assertQuery(ctas + "u AS IPV4)").fails(ctas.length(), "unsupported cast [column=u, from=UUID, to=IPv4]");
            assertQuery(ctas + "g AS GEOHASH(1c))")
                    .fails(ctas.length(), "unsupported cast [column=g, from=GEOHASH(3b), to=GEOHASH(1c)]");
        });
    }

    @Test
    public void testCreateAsSelectCastStoresByteAndShortAsCharCodePoint() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dest AS (SELECT 65::byte b, 66::short s FROM long_sequence(1)), "
                    + "CAST(b AS CHAR), CAST(s AS CHAR)");
            assertQuery("SELECT b, typeOf(b), s, typeOf(s) FROM dest")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            b\ttypeOf\ts\ttypeOf1
                            A\tCHAR\tB\tCHAR
                            """);
        });
    }

    @Test
    public void testCreateAsSelectDoesNotPropagateParquetConfig() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (ts TIMESTAMP, v LONG PARQUET(delta_binary_packed, zstd(3))) "
                    + "TIMESTAMP(ts) PARTITION BY DAY;");
            execute("INSERT INTO src VALUES('2024-01-01', 42);");
            execute("CREATE TABLE dest AS (SELECT * FROM src) TIMESTAMP(ts) PARTITION BY DAY;");

            // CREATE TABLE AS SELECT starts every column from the default Parquet
            // settings, though the SELECT metadata carries those of the source columns.
            assertQuery("SHOW CREATE TABLE dest")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE TABLE 'dest' (\s
                            \tts TIMESTAMP,
                            \tv LONG
                            ) timestamp(ts) PARTITION BY DAY BYPASS WAL;
                            """);
        });
    }

    @Test
    public void testCreateAsSelectFromViewDoesNotPropagateParquetConfig() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (ts TIMESTAMP, v LONG PARQUET(delta_binary_packed, zstd(3))) "
                    + "TIMESTAMP(ts) PARTITION BY DAY;");
            execute("INSERT INTO src VALUES('2024-01-01', 42);");
            execute("CREATE VIEW src_v AS (SELECT * FROM src)");
            drainWalAndViewQueues();
            execute("CREATE TABLE dest AS (SELECT * FROM src_v) TIMESTAMP(ts) PARTITION BY DAY;");

            // Only the temp table of a Parquet export keeps the settings of the SELECT columns.
            assertQuery("SHOW CREATE TABLE dest")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE TABLE 'dest' (\s
                            \tts TIMESTAMP,
                            \tv LONG
                            ) timestamp(ts) PARTITION BY DAY BYPASS WAL;
                            """);
            assertQuery("dest")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv
                            2024-01-01T00:00:00.000000Z\t42
                            """);
        });
    }

    @Test
    public void testCreateAsSelectRejectsAnInvalidColumnNameAtItsColumn() throws Exception {
        // The table takes the names of the SELECT's columns, so a name no column may take fails the statement at the
        // column of the SELECT that gives it, and leaves no table behind.
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
        assertMemoryLeak(() -> {
            final String longName = "c".repeat(256);
            final String[][] cases = {
                    {
                            "CREATE TABLE dest AS (SELECT x, x " + longName + " FROM long_sequence(1))",
                            "x " + longName,
                            longName + ", position=1"
                    },
                    {
                            "CREATE TABLE dest AS (SELECT x, 2 \"a.b\" FROM long_sequence(1))",
                            "2 \"a.b\"",
                            "a.b, position=1"
                    },
                    {
                            "CREATE TABLE dest AS (SELECT x * 10 FROM long_sequence(1))",
                            "* 10",
                            "x * 10, position=0"
                    },
                    {
                            "CREATE TABLE dest AS (  SELECT 'a' \"a(b\" FROM long_sequence(1))",
                            "'a'",
                            "a(b, position=0"
                    },
                    {
                            "CREATE TABLE dest AS (WITH q AS (SELECT 3 \"a/b\", x FROM long_sequence(1)) "
                                    + "SELECT * FROM q)",
                            "*",
                            "a/b, position=0"
                    },
                    {
                            "CREATE TABLE dest AS (SELECT max(x) \"a:b\" FROM long_sequence(1))",
                            "max(x)",
                            "a:b, position=0"
                    },
                    {
                            "CREATE TABLE dest AS (SELECT x::timestamp ts, x \"a-b\" FROM long_sequence(1)) "
                                    + "TIMESTAMP(ts) PARTITION BY DAY",
                            "x \"a-b\"",
                            "a-b, position=1"
                    }
            };
            for (String[] c : cases) {
                final String sql = c[0];
                assertExceptionNoLeakCheck(sql, sql.indexOf(c[1]), "invalid column name [name=" + c[2] + ']');
                Assert.assertNull(sql, engine.getTableTokenIfExists("dest"));
            }

            final String name = "c".repeat(127);
            execute("CREATE TABLE dest AS (SELECT x " + name + " FROM long_sequence(2))");
            assertQuery("SELECT * FROM dest")
                    .noLeakCheck()
                    .expectSize()
                    .returns(name + "\n1\n2\n");
        });
    }

    @Test
    public void testCreateAsSelectColumnNameFitsMaxFileNameLength() throws Exception {
        // Each column of the table is a file named after it, so CREATE TABLE AS SELECT takes the column name limit of
        // CREATE TABLE, cairo.max.file.name.length, while a view, which stores no column files, keeps
        // TableUtils.MAX_SELECT_COLUMN_NAME_LENGTH characters.
        assertMemoryLeak(() -> {
            final int maxViewLen = TableUtils.MAX_SELECT_COLUMN_NAME_LENGTH;
            for (int length : new int[]{128, maxViewLen - 1, maxViewLen}) {
                final String name = "c".repeat(length);
                final String sql = "CREATE TABLE dest AS (SELECT x, x " + name + " FROM long_sequence(1))";
                assertExceptionNoLeakCheck(
                        sql,
                        sql.indexOf("x " + name),
                        "invalid column name [name=" + name + ", position=1]"
                );
                Assert.assertNull(sql, engine.getTableTokenIfExists("dest"));
            }
            final String viewColumn = "v".repeat(maxViewLen);
            execute("CREATE VIEW long_names AS (SELECT x " + viewColumn + " FROM long_sequence(1))");
            assertQuery("SELECT * FROM long_names")
                    .noLeakCheck()
                    .expectSize()
                    .returns(viewColumn + "\n1\n");

            // Stay under Windows MAX_PATH (259) after junit's temp dbRoot prefix while still exceeding the 127 default.
            final int raisedLimit = Os.isWindows() ? 140 : 200;
            setProperty(PropertyKey.CAIRO_MAX_FILE_NAME_LENGTH, raisedLimit);
            final String tooLong = "c".repeat(raisedLimit + 1);
            final String sql = "CREATE TABLE dest AS (SELECT x " + tooLong + " FROM long_sequence(1))";
            assertExceptionNoLeakCheck(
                    sql,
                    sql.indexOf("x " + tooLong),
                    "invalid column name [name=" + tooLong + ", position=0]"
            );
            final String longest = "c".repeat(raisedLimit);
            execute("CREATE TABLE dest AS (SELECT x " + longest + " FROM long_sequence(2))");
            assertQuery("SELECT * FROM dest")
                    .noLeakCheck()
                    .expectSize()
                    .returns(longest + "\n1\n2\n");
        });
    }

    @Test
    public void testMatViewAndLiveViewAndCopyEnforceMaxFileNameLength() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, "true");
            setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, root);
            execute("CREATE TABLE base (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String tooLong = "c".repeat(128);
            final String maxLen = "m".repeat(127);

            // A view allows names up to TableUtils.MAX_SELECT_COLUMN_NAME_LENGTH characters because it creates no column files on disk.
            execute("CREATE VIEW v_too_long AS (SELECT ts, v " + tooLong + " FROM base)");
            execute("CREATE VIEW v_max_len AS (SELECT ts, v " + maxLen + " FROM base)");
            drainWalAndViewQueues();

            // A materialized view reading SELECT * from a view over base rejects >127-char names.
            final String mvBaseFail = "CREATE MATERIALIZED VIEW mv_fail WITH BASE base AS (SELECT * FROM v_too_long) "
                    + "PARTITION BY DAY";
            assertExceptionNoLeakCheck(
                    mvBaseFail,
                    "SELECT ts, v ".length(),
                    "column alias '" + tooLong + "' contains unsupported characters"
            );
            Assert.assertNull(engine.getTableTokenIfExists("mv_fail"));

            // SELECT * from a table whose column exceeds the active cairo.max.file.name.length bypasses
            // the parser's alias walk and reaches CreateTableOperationImpl.validateAndUpdateMetadataFromSelect.
            setProperty(PropertyKey.CAIRO_MAX_FILE_NAME_LENGTH, 200);
            execute("CREATE TABLE base_wide (ts TIMESTAMP, " + tooLong + " LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setProperty(PropertyKey.CAIRO_MAX_FILE_NAME_LENGTH, 127);
            final String mvWideFail = "CREATE MATERIALIZED VIEW mv_wide_fail WITH BASE base_wide AS "
                    + "(SELECT * FROM base_wide) PARTITION BY DAY";
            assertExceptionNoLeakCheck(
                    mvWideFail,
                    mvWideFail.indexOf("mv_wide_fail"),
                    "invalid column name [name=" + tooLong + ", position=1]"
            );
            Assert.assertNull(engine.getTableTokenIfExists("mv_wide_fail"));

            execute("CREATE MATERIALIZED VIEW mv_ok WITH BASE base AS (SELECT * FROM v_max_len) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            Assert.assertNotNull(engine.getTableTokenIfExists("mv_ok"));

            // A live view stores a physical table too, so it must reject >127-char output column names.
            final String lvFail = "CREATE LIVE VIEW lv_fail FLUSH EVERY 1s START FROM BEGINNING AS "
                    + "SELECT ts, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) "
                    + tooLong + " FROM base";
            assertExceptionNoLeakCheck(
                    lvFail,
                    lvFail.indexOf("sum(v)"),
                    "invalid column name [name=" + tooLong + ", position=1]"
            );
            Assert.assertNull(engine.getTableTokenIfExists("lv_fail"));

            execute("CREATE LIVE VIEW lv_ok FLUSH EVERY 1s START FROM BEGINNING AS "
                    + "SELECT ts, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) "
                    + maxLen + " FROM base");
            Assert.assertNotNull(engine.getTableTokenIfExists("lv_ok"));

            // COPY re-partitioning creates a temporary table, so it must enforce cairo.max.file.name.length too.
            final String copyFail = "COPY (SELECT ts, v " + tooLong
                    + " FROM base) TO 'out_fail' WITH FORMAT PARQUET PARTITION_BY DAY";
            assertExceptionNoLeakCheck(
                    copyFail,
                    copyFail.indexOf("SELECT"),
                    "invalid column name [name=" + tooLong + ", position=1]"
            );
        });
    }

    @Test
    public void testCreateAsSelectFromShowStatement() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (k SYMBOL, v LONG)");
            execute("CREATE TABLE src_columns AS (SHOW COLUMNS FROM src)");
            assertQuery("SELECT \"column\", type FROM src_columns")
                    .expectSize()
                    .returns("""
                            column\ttype
                            k\tSYMBOL
                            v\tLONG
                            """);
        });
    }

    @Test
    public void testCreateAsSelectNonCairoExceptionCleansUpTable() throws Exception {
        final LongHashSet destTableColumnFds = new LongHashSet();
        final AtomicBoolean failed = new AtomicBoolean(false);

        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                destTableColumnFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (destTableColumnFds.contains(fd) && failed.compareAndSet(false, true)) {
                    throw new CairoError("simulated mmap error");
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                long fd = super.openRW(name, opts);
                if (Utf8s.containsAscii(name, File.separator + "dest") && Utf8s.endsWithAscii(name, ".d")) {
                    destTableColumnFds.add(fd);
                }
                return fd;
            }
        };

        assertMemoryLeak(ff, () -> {
            createSrcTable();
            try {
                execute("create table dest as (select * from src)");
            } catch (CairoError e) {
                Assert.assertTrue(e.getMessage().contains("simulated mmap error"));
            }

            Assert.assertNull("dest table should have been cleaned up", engine.getTableTokenIfExists("dest"));
        });
    }

    @Test
    public void testCreateAsSelectParquetConfig() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table src (ts timestamp, v long PARQUET(DELTA_BINARY_PACKED, zstd(3))) "
                    + "timestamp(ts) partition by day;");
            execute("create table dest (like src)");

            assertQuery("SHOW CREATE TABLE dest")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE TABLE 'dest' (\s
                            \tts TIMESTAMP,
                            \tv LONG PARQUET(delta_binary_packed, zstd(3))
                            ) timestamp(ts) PARTITION BY DAY BYPASS WAL;
                            """);
        });
    }

    @Test
    public void testCreateNonPartitionedTableAsSelectTimestampDescOrder() throws Exception {
        assertMemoryLeak(() -> {
            createSrcTable();

            assertQuery("create table dest as (select * from src where v % 2 = 0 order by ts desc) timestamp(ts);")
                    .fails(13, "cannot insert rows out of order to non-partitioned table.");
        });
    }

    @Test
    public void testCreatePartitionedTableAsSelectTimestampAscOrder() throws Exception {
        createPartitionedTableAsSelectWithOrderBy("order by ts asc");
    }

    @Test
    public void testCreatePartitionedTableAsSelectTimestampAscOrderBatched() throws Exception {
        createPartitionedTableAsSelectWithOrderBy("order by ts asc", 54, "");
    }

    @Test
    public void testCreatePartitionedTableAsSelectTimestampAscOrderBatchedAndLagged() throws Exception {
        createPartitionedTableAsSelectWithOrderBy("order by ts asc", 26, "1000ms");
    }

    @Test
    public void testCreatePartitionedTableAsSelectTimestampDescOrder() throws Exception {
        createPartitionedTableAsSelectWithOrderBy("order by ts desc");
    }

    @Test
    public void testCreatePartitionedTableAsSelectTimestampDescOrderBatched() throws Exception {
        createPartitionedTableAsSelectWithOrderBy("order by ts desc", 54, "");
    }

    @Test
    public void testCreatePartitionedTableAsSelectTimestampDescOrderBatchedAndLagged() throws Exception {
        createPartitionedTableAsSelectWithOrderBy("order by ts desc", 26, "1000ms");
    }

    @Test
    public void testCreatePartitionedTableAsSelectTimestampNoOrder() throws Exception {
        createPartitionedTableAsSelectWithOrderBy("");
    }

    @Test
    public void testCreatePartitionedTableAsSelectTimestampNoOrderBatched() throws Exception {
        createPartitionedTableAsSelectWithOrderBy("", 54, "");
    }

    @Test
    public void testCreatePartitionedTableAsSelectTimestampNoOrderBatchedAndLagged() throws Exception {
        createPartitionedTableAsSelectWithOrderBy("", 26, "1000ms");
    }

    @Test
    public void testCreatePartitionedTableAtomicAsSelectTimestampAscOrder() throws Exception {
        createPartitionedTableAtomicAsSelectWithOrderBy("order by ts asc");
    }

    @Test
    public void testCreatePartitionedTableAtomicAsSelectTimestampDescOrder() throws Exception {
        createPartitionedTableAtomicAsSelectWithOrderBy("order by ts desc");
    }

    @Test
    public void testCreatePartitionedTableAtomicAsSelectTimestampNoOrder() throws Exception {
        createPartitionedTableAtomicAsSelectWithOrderBy("");
    }

    @Test
    public void testNonPersistedColumnsRejectedInCreateTableViewAndMatView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_mv (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_mv VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();

            assertQuery("CREATE TABLE bad_t AS (SELECT x, count(), tables() FROM long_sequence(2) GROUP BY x)")
                    .noLeakCheck()
                    .fails(42, "cursor function cannot be used as a column [column=tables]");
            Assert.assertNull(engine.getTableTokenIfExists("bad_t"));

            assertQuery("CREATE TABLE bad_rec AS (SELECT x, pg_catalog.pg_class() r FROM long_sequence(2))")
                    .noLeakCheck()
                    .fails(0, "cannot create RECORD-type column [column=r]");
            Assert.assertNull(engine.getTableTokenIfExists("bad_rec"));

            assertQuery("CREATE TABLE bad_iv AS (SELECT x, interval('2024-01-01', '2024-01-02') iv FROM long_sequence(2))")
                    .noLeakCheck()
                    .fails(0, "cannot create INTERVAL-type column [column=iv]");
            Assert.assertNull(engine.getTableTokenIfExists("bad_iv"));

            assertQuery("CREATE VIEW bad_v AS (SELECT x, count(), tables() FROM long_sequence(2) GROUP BY x)")
                    .noLeakCheck()
                    .fails(41, "cursor function cannot be used as a column [column=tables]");
            Assert.assertNull(engine.getTableTokenIfExists("bad_v"));

            assertQuery("CREATE VIEW bad_v_rec AS (SELECT x, pg_catalog.pg_class() r FROM long_sequence(2))")
                    .noLeakCheck()
                    .fails(0, "cannot create RECORD-type column [column=r]");
            Assert.assertNull(engine.getTableTokenIfExists("bad_v_rec"));

            // a materialized view requires an alias of every computed column first
            final String badMv = "CREATE MATERIALIZED VIEW bad_mv AS (SELECT ts, count() c, tables() t FROM base_mv SAMPLE BY 1h) PARTITION BY DAY";
            assertQuery(badMv)
                    .noLeakCheck()
                    .fails(badMv.indexOf("tables()"), "cursor function cannot be used as a column [column=t]");
            Assert.assertNull(engine.getTableTokenIfExists("bad_mv"));

            assertQuery("CREATE MATERIALIZED VIEW bad_mv_iv AS (SELECT ts, count() c, interval('2024-01-01', '2024-01-02') iv FROM base_mv SAMPLE BY 1h) PARTITION BY DAY")
                    .noLeakCheck()
                    .fails(0, "cannot create INTERVAL-type column [column=iv]");
            Assert.assertNull(engine.getTableTokenIfExists("bad_mv_iv"));

            execute("CREATE VIEW v_null AS (SELECT NULL n, x FROM long_sequence(2))");
            Assert.assertNotNull(engine.getTableTokenIfExists("v_null"));
            assertQuery("SELECT * FROM v_null ORDER BY x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            n\tx
                            null\t1
                            null\t2
                            """);
        });
    }

    private void createPartitionedTableAsSelectWithOrderBy(String orderByClause) throws Exception {
        assertMemoryLeak(() -> {
            createSrcTable();

            execute("create table dest as (select * from src where v % 2 = 0 " + orderByClause
                    + ") timestamp(ts) partition by day;");

            String expected = """
                    ts\tv
                    1970-01-01T00:00:00.000000Z\t0
                    1970-01-01T00:00:00.020000Z\t2
                    1970-01-01T00:00:00.040000Z\t4
                    """;

            assertQuery("dest")
                    .timestamp("ts")
                    .expectSize()
                    .returns(expected);
        });
    }

    private void createPartitionedTableAsSelectWithOrderBy(
            String orderByClause,
            int batchSize,
            String o3MaxLag
    ) throws Exception {
        assertMemoryLeak(() -> {
            createSrcTable();

            String sql = "create ";

            if (batchSize != -1) {
                sql += "batch " + batchSize;
            }

            if (!o3MaxLag.isEmpty()) {
                sql += " o3MaxLag " + o3MaxLag;
            }

            sql += " table dest as ";

            sql += "(select * from src where v % 2 = 0 " + orderByClause + ") timestamp(ts) partition by day;";
            execute(sql);

            String expected = """
                    ts\tv
                    1970-01-01T00:00:00.000000Z\t0
                    1970-01-01T00:00:00.020000Z\t2
                    1970-01-01T00:00:00.040000Z\t4
                    """;

            assertQuery("dest")
                    .timestamp("ts")
                    .expectSize()
                    .returns(expected);
        });
    }

    private void createPartitionedTableAtomicAsSelectWithOrderBy(String orderByClause) throws Exception {
        assertMemoryLeak(() -> {
            createSrcTable();

            String sql = "create atomic table dest as ";


            sql += "(select * from src where v % 2 = 0 " + orderByClause + ") timestamp(ts) partition by day;";
            execute(sql);

            String expected = """
                    ts\tv
                    1970-01-01T00:00:00.000000Z\t0
                    1970-01-01T00:00:00.020000Z\t2
                    1970-01-01T00:00:00.040000Z\t4
                    """;

            assertQuery("dest")
                    .timestamp("ts")
                    .expectSize()
                    .returns(expected);
        });
    }

    private void createSrcTable() throws SqlException {
        execute("create table src (ts timestamp, v long) timestamp(ts) partition by day;");
        execute("insert into src values (0, 0);");
        execute("insert into src values (10000, 1);");
        execute("insert into src values (20000, 2);");
        execute("insert into src values (30000, 3);");
        execute("insert into src values (40000, 4);");
    }
}

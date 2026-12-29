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

package io.questdb.test.griffin.engine;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.pool.ResourcePoolSupervisor;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.BatchCallback;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.ExpiryPolicyVersionChangedException;
import io.questdb.griffin.ExpiryReadPolicy;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.rnd.SharedRandom;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.griffin.engine.ops.CreateLiveViewOperationBuilder;
import io.questdb.griffin.engine.ops.CreateLiveViewOperationBuilderImpl;
import io.questdb.griffin.engine.ops.CreateMatViewOperationBuilder;
import io.questdb.griffin.engine.ops.CreateTableOperationBuilder;
import io.questdb.griffin.engine.ops.CreateViewOperationBuilder;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.GenericLexer;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;

import java.io.File;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import static io.questdb.griffin.CompiledQuery.*;

public class SqlCompilerImplTest extends AbstractCairoTest {
    private static final String FIRST_LAST_TIMESTAMP_MAX = "2022-02-24T00:00:09.000000Z";
    private static final String FIRST_LAST_TIMESTAMP_MIN = "2022-02-24T00:00:00.000000Z";
    private static final Log LOG = LogFactory.getLog(SqlCompilerImplTest.class);
    private static Path path;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        path = new Path();
        AbstractCairoTest.setUpStatic();
    }

    @AfterClass
    public static void tearDownStatic() {
        path = Misc.free(path);
        AbstractCairoTest.tearDownStatic();
    }

    @Override
    @Before
    public void setUp() {
        node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_MAX_RECURSION, 512);
        super.setUp();
    }

    @Test
    public void tesFailOnNonBooleanJoinCondition() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table a ( ts timestamp, i int) timestamp(ts) ");
            execute("create table b ( ts timestamp, i int) timestamp(ts) ");

            String booleanError = "boolean expression expected";

            assertQuery("select * from a " +
                    "join b on a.i - b.i")
                    .noLeakCheck()
                    .fails(30, booleanError);

            assertQuery("select * from a " +
                    "left join b on a.i - b.i")
                    .noLeakCheck()
                    .fails(35, booleanError);

            assertQuery("select * from a " +
                    "join b on a.ts = b.ts and a.i - b.i")
                    .noLeakCheck()
                    .fails(46, booleanError);

            assertQuery("select * from a " +
                    "left join b on a.ts = b.ts and a.i - b.i")
                    .noLeakCheck()
                    .fails(51, booleanError);

            for (String join : Arrays.asList("ASOF  ", "LT    ", "SPLICE")) {
                assertQuery("select * " +
                        "from a " +
                        "#JOIN# join b on a.i ^ a.i".replace("#JOIN#", join))
                        .noLeakCheck()
                        .fails(37, "unsupported " + join.trim() + " join expression");
            }

            String unexpectedError = "expression type mismatch, expected: BOOLEAN, actual: INT";
            // position of the first + operator
            assertQuery("select * from a join b on a.i + b.i and a.i - b.i")
                    .noLeakCheck()
                    .fails(30, unexpectedError);

            // position of the first + operator
            assertQuery("select * from a left join b on a.i + b.i and a.i - b.i")
                    .noLeakCheck()
                    .fails(35, unexpectedError);

            assertQuery("select * from a join b on a.ts = b.ts and a.i - b.i and b.i - a.i")
                    .noLeakCheck()
                    .fails(46, unexpectedError);
        });
    }

    @Test
    public void testACBadOffsetParsing() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trips (a double, b int, ts timestamp ) timestamp(ts)");

            String prefix = "select avg(a) over(partition by b order by ts ";

            for (String frameType : Arrays.asList("rows ", "range")) {
                String queryPrefix = prefix + frameType;

                assertQuery(queryPrefix + " between preceding and current row)  from trips")
                        .noLeakCheck()
                        .fails(60, "frame bound value expected before 'preceding'");

                assertQuery(queryPrefix + " between 10 preceding and preceding)  from trips")
                        .noLeakCheck()
                        .fails(77, "frame bound value expected before 'preceding'");

                assertQuery(queryPrefix + " between 10 preceding and following)  from trips")
                        .noLeakCheck()
                        .fails(77, "frame bound value expected before 'following'");

                assertQuery(queryPrefix + " preceding)  from trips")
                        .noLeakCheck()
                        .fails(52, "frame bound value expected before 'preceding'");

                assertQuery(queryPrefix + " following)  from trips")
                        .noLeakCheck()
                        .fails(52, "frame bound value expected before 'following'");

                assertQuery(queryPrefix + " between)  from trips")
                        .noLeakCheck()
                        .fails(59, "'preceding' or 'following' expected");

                assertQuery(queryPrefix + " between '' preceding and current row)  from trips")
                        .noLeakCheck()
                        .fails(60, "integer expression expected");

                assertQuery(queryPrefix + " between null preceding and current row)  from trips")
                        .noLeakCheck()
                        .fails(60, "integer expression expected");

                assertQuery(queryPrefix + " between #012 preceding and current row)  from trips")
                        .noLeakCheck()
                        .fails(60, "integer expression expected");

                assertQuery(queryPrefix + " between 30d preceding and current row)  from trips")
                        .noLeakCheck()
                        .fails(60, "integer expression expected");

                assertQuery(queryPrefix + " between 30 preceding and 10f preceding)  from trips")
                        .noLeakCheck()
                        .fails(77, "integer expression expected");

                assertQuery(queryPrefix + " between 30 preceding and 10.1f preceding)  from trips")
                        .noLeakCheck()
                        .fails(77, "integer expression expected");

                assertQuery(queryPrefix + " between 30 preceding and 10g preceding)  from trips")
                        .noLeakCheck()
                        .fails(77, "invalid constant");

                assertQuery(queryPrefix + " 10.2f preceding)  from trips")
                        .noLeakCheck()
                        .fails(52, "integer expression expected");
            }
        });
    }

    @Test
    public void testAddColumnTypeInterval() throws Exception {
        execute("create table x (a varchar)");
        assertQuery("alter table x add column b interval")
                .fails(27, "non-persisted type: interval");
    }

    @Test
    public void testAlterColumnTypeToInterval() throws Exception {
        execute("create table x (a varchar)");
        assertQuery("alter table x alter column a type interval")
                .fails(34, "non-persisted type: interval");
    }

    @Test
    public void testAlterTableAddIndexBitmapIncludeFails() throws Exception {
        execute("create table t_idx (ts TIMESTAMP, sym SYMBOL, p DOUBLE) timestamp(ts) PARTITION BY DAY BYPASS WAL");
        assertQuery("alter table t_idx alter column sym add index type bitmap include (p)")
                .fails(57, "INCLUDE is only supported for POSTING index type");
    }

    @Test
    public void testAlterTableAddIndexCapacityInfersBitmap() throws Exception {
        addIndexAndAssertType("alter table t_idx alter column sym add index capacity 256", "BITMAP");
    }

    @Test
    public void testAlterTableAddIndexDefault() throws Exception {
        addIndexAndAssertType("alter table t_idx alter column sym add index", "BITMAP");
    }

    @Test
    public void testAlterTableAddIndexIncludeInfersPosting() throws Exception {
        addIndexAndAssertType("alter table t_idx alter column sym add index include (p)", "POSTING");
    }

    @Test
    public void testAlterTableAddIndexPosting() throws Exception {
        addIndexAndAssertType("alter table t_idx alter column sym add index type posting", "POSTING");
    }

    @Test
    public void testAlterTableAddColumnIndexBitmapCapacity() throws Exception {
        addColumnAndAssertType("alter table t_idx add column sym SYMBOL INDEX TYPE BITMAP CAPACITY 256", "BITMAP");
    }

    @Test
    public void testAlterTableAddColumnIndexCapacityInfersBitmap() throws Exception {
        addColumnAndAssertType("alter table t_idx add column sym SYMBOL INDEX CAPACITY 256", "BITMAP");
    }

    @Test
    public void testAlterTableAddColumnIndexDefault() throws Exception {
        addColumnAndAssertType("alter table t_idx add column sym SYMBOL INDEX", "BITMAP");
    }

    @Test
    public void testAlterTableAddColumnIndexPosting() throws Exception {
        addColumnAndAssertType("alter table t_idx add column sym SYMBOL INDEX TYPE POSTING", "POSTING");
    }

    @Test
    public void testAlterTableAddColumnIndexPostingDelta() throws Exception {
        addColumnAndAssertType("alter table t_idx add column sym SYMBOL INDEX TYPE POSTING DELTA", "POSTING DELTA");
    }

    @Test
    public void testAlterTableAddColumnIndexPostingEf() throws Exception {
        addColumnAndAssertType("alter table t_idx add column sym SYMBOL INDEX TYPE POSTING EF", "POSTING EF");
    }

    @Test
    public void testAlterTableAddColumnPostingCapacityFails() throws Exception {
        execute("create table t_idx (ts TIMESTAMP) timestamp(ts) PARTITION BY DAY BYPASS WAL");
        assertQuery("alter table t_idx add column sym SYMBOL INDEX TYPE POSTING CAPACITY 256")
                .fails(59, "CAPACITY is only supported for BITMAP index type");
    }

    @Test
    public void testAlterTableAddColumnPostingDeltaCapacityFails() throws Exception {
        execute("create table t_idx (ts TIMESTAMP) timestamp(ts) PARTITION BY DAY BYPASS WAL");
        assertQuery("alter table t_idx add column sym SYMBOL INDEX TYPE POSTING DELTA CAPACITY 256")
                .fails(65, "CAPACITY is only supported for BITMAP index type");
    }

    @Test
    public void testAlterTableAddColumnPostingEfCapacityFails() throws Exception {
        execute("create table t_idx (ts TIMESTAMP) timestamp(ts) PARTITION BY DAY BYPASS WAL");
        assertQuery("alter table t_idx add column sym SYMBOL INDEX TYPE POSTING EF CAPACITY 256")
                .fails(62, "CAPACITY is only supported for BITMAP index type");
    }

    @Test
    public void testCastLongString() throws Exception {
        assertQuery("select typeOf(1L::string), 1L::string")
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns("""
                        typeOf\tcast
                        STRING\t1
                        """);
    }

    @Test
    public void testAlterTableAddIndexPostingCapacityFails() throws Exception {
        execute("create table t_idx (ts TIMESTAMP, sym SYMBOL, p DOUBLE) timestamp(ts) PARTITION BY DAY BYPASS WAL");
        assertQuery("alter table t_idx alter column sym add index type posting capacity 256")
                .fails(58, "CAPACITY is only supported for BITMAP index type");
    }

    @Test
    public void testAlterTableAddIndexPostingDelta() throws Exception {
        addIndexAndAssertType("alter table t_idx alter column sym add index type posting delta", "POSTING DELTA");
    }

    @Test
    public void testAlterTableAddIndexPostingEf() throws Exception {
        addIndexAndAssertType("alter table t_idx alter column sym add index type posting ef", "POSTING EF");
    }

    @Test
    public void testAlterTableAddIndexPostingEfInclude() throws Exception {
        addIndexAndAssertType("alter table t_idx alter column sym add index type posting ef include (p)", "POSTING EF");
    }

    @Test
    public void testAlterTableAddIndexPostingInclude() throws Exception {
        addIndexAndAssertType("alter table t_idx alter column sym add index type posting include (p)", "POSTING");
    }

    @Test
    public void testCastLongVarchar() throws Exception {
        assertQuery("select typeOf(1L::varchar), 1L::varchar")
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns("""
                        typeOf\tcast
                        VARCHAR\t1
                        """);
    }

    @Test
    public void testCannotCreateTable() throws Exception {
        assertException(
                new TestFilesFacadeImpl() {
                    @Override
                    public int mkdirs(Path path, int mode) {
                        return -1;
                    }
                },
                "create table x (a int)",
                "Could not create table"
        );
    }

    @Test
    public void testCastArrayFails() throws Exception {
        assertMemoryLeak(() -> {
            // an array shares its tag with every other array, so dimensionality has to be
            // checked outside the cast-group table
            String prefix = "create table y as (select ARRAY[1.0, 2.0] a from long_sequence(2)), cast(";
            assertQuery(prefix + "a as double[][])")
                    .noLeakCheck()
                    .fails(prefix.length(), "unsupported cast [column=a, from=DOUBLE[], to=DOUBLE[][]]");
            assertQuery(prefix + "a as uuid)")
                    .noLeakCheck()
                    .fails(prefix.length(), "unsupported cast [column=a, from=DOUBLE[], to=UUID]");
            assertQuery(prefix + "a as long256)")
                    .noLeakCheck()
                    .fails(prefix.length(), "unsupported cast [column=a, from=DOUBLE[], to=LONG256]");
        });
    }

    @Test
    public void testCastByteDate() throws Exception {
        assertCastByte(
                """
                        a
                        1970-01-01T00:00:00.119Z
                        1970-01-01T00:00:00.052Z
                        1970-01-01T00:00:00.091Z
                        1970-01-01T00:00:00.097Z
                        1970-01-01T00:00:00.119Z
                        1970-01-01T00:00:00.107Z
                        1970-01-01T00:00:00.039Z
                        1970-01-01T00:00:00.081Z
                        1970-01-01T00:00:00.046Z
                        1970-01-01T00:00:00.041Z
                        1970-01-01T00:00:00.061Z
                        1970-01-01T00:00:00.082Z
                        1970-01-01T00:00:00.075Z
                        1970-01-01T00:00:00.095Z
                        1970-01-01T00:00:00.087Z
                        1970-01-01T00:00:00.116Z
                        1970-01-01T00:00:00.087Z
                        1970-01-01T00:00:00.040Z
                        1970-01-01T00:00:00.116Z
                        1970-01-01T00:00:00.117Z
                        """,
                ColumnType.DATE
        );
    }

    @Test
    public void testCastByteDouble() throws Exception {
        assertCastByte(
                """
                        a
                        119.0
                        52.0
                        91.0
                        97.0
                        119.0
                        107.0
                        39.0
                        81.0
                        46.0
                        41.0
                        61.0
                        82.0
                        75.0
                        95.0
                        87.0
                        116.0
                        87.0
                        40.0
                        116.0
                        117.0
                        """,
                ColumnType.DOUBLE
        );
    }

    @Test
    public void testCastByteFloat() throws Exception {
        assertCastByte(
                """
                        a
                        119.0
                        52.0
                        91.0
                        97.0
                        119.0
                        107.0
                        39.0
                        81.0
                        46.0
                        41.0
                        61.0
                        82.0
                        75.0
                        95.0
                        87.0
                        116.0
                        87.0
                        40.0
                        116.0
                        117.0
                        """,
                ColumnType.FLOAT
        );
    }

    @Test
    public void testCastByteInt() throws Exception {
        assertCastByte(
                """
                        a
                        119
                        52
                        91
                        97
                        119
                        107
                        39
                        81
                        46
                        41
                        61
                        82
                        75
                        95
                        87
                        116
                        87
                        40
                        116
                        117
                        """,
                ColumnType.INT
        );
    }

    @Test
    public void testCastByteLong() throws Exception {
        assertCastByte(
                """
                        a
                        119
                        52
                        91
                        97
                        119
                        107
                        39
                        81
                        46
                        41
                        61
                        82
                        75
                        95
                        87
                        116
                        87
                        40
                        116
                        117
                        """,
                ColumnType.LONG
        );
    }

    @Test
    public void testCastByteShort() throws Exception {
        assertCastByte(
                """
                        a
                        119
                        52
                        91
                        97
                        119
                        107
                        39
                        81
                        46
                        41
                        61
                        82
                        75
                        95
                        87
                        116
                        87
                        40
                        116
                        117
                        """,
                ColumnType.SHORT
        );
    }

    @Test
    public void testCastByteTimestamp() throws Exception {
        assertCastByte(
                """
                        a
                        1970-01-01T00:00:00.000119Z
                        1970-01-01T00:00:00.000052Z
                        1970-01-01T00:00:00.000091Z
                        1970-01-01T00:00:00.000097Z
                        1970-01-01T00:00:00.000119Z
                        1970-01-01T00:00:00.000107Z
                        1970-01-01T00:00:00.000039Z
                        1970-01-01T00:00:00.000081Z
                        1970-01-01T00:00:00.000046Z
                        1970-01-01T00:00:00.000041Z
                        1970-01-01T00:00:00.000061Z
                        1970-01-01T00:00:00.000082Z
                        1970-01-01T00:00:00.000075Z
                        1970-01-01T00:00:00.000095Z
                        1970-01-01T00:00:00.000087Z
                        1970-01-01T00:00:00.000116Z
                        1970-01-01T00:00:00.000087Z
                        1970-01-01T00:00:00.000040Z
                        1970-01-01T00:00:00.000116Z
                        1970-01-01T00:00:00.000117Z
                        """,
                ColumnType.TIMESTAMP
        );
    }

    @Test
    public void testCastDateByte() throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(ColumnType.BYTE) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select cast(rnd_byte() as date) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(ColumnType.BYTE) + ")";

        assertCast(
                """
                        a
                        76
                        102
                        27
                        87
                        79
                        79
                        122
                        83
                        90
                        76
                        84
                        84
                        74
                        55
                        83
                        88
                        32
                        21
                        91
                        74
                        """,
                expectedMeta,
                sql
        );
    }

    @Test
    public void testCastDateDouble() throws Exception {
        assertCastDate(
                """
                        a
                        1.426297242379E12
                        null
                        1.446081058169E12
                        1.434834113022E12
                        null
                        1.439739868373E12
                        1.443957889668E12
                        1.440280260964E12
                        null
                        1.44318380966E12
                        null
                        1.435298544851E12
                        null
                        1.447181628184E12
                        1.4423615004E12
                        1.428165287226E12
                        null
                        1.434999533562E12
                        1.423736755529E12
                        1.426566352765E12
                        """,
                ColumnType.DOUBLE
        );
    }

    @Test
    public void testCastDateFloat() throws Exception {
        assertCastDate(
                """
                        a
                        1.4262972E12
                        null
                        1.4460811E12
                        1.4348342E12
                        null
                        1.4397398E12
                        1.4439578E12
                        1.4402802E12
                        null
                        1.4431839E12
                        null
                        1.4352986E12
                        null
                        1.4471817E12
                        1.4423615E12
                        1.4281652E12
                        null
                        1.4349996E12
                        1.4237367E12
                        1.4265664E12
                        """,
                ColumnType.FLOAT
        );
    }

    @Test
    public void testCastDateInt() throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(ColumnType.INT) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select cast(rnd_int() as date) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(ColumnType.INT) + ")";

        assertCast(
                """
                        a
                        -1148479920
                        315515118
                        1548800833
                        -727724771
                        73575701
                        -948263339
                        1326447242
                        592859671
                        1868723706
                        -847531048
                        -1191262516
                        -2041844972
                        -1436881714
                        -1575378703
                        806715481
                        1545253512
                        1569490116
                        1573662097
                        -409854405
                        339631474
                        """,
                expectedMeta,
                sql
        );
    }

    @Test
    public void testCastDateLong() throws Exception {
        assertCastDate(
                """
                        a
                        1426297242379
                        null
                        1446081058169
                        1434834113022
                        null
                        1439739868373
                        1443957889668
                        1440280260964
                        null
                        1443183809660
                        null
                        1435298544851
                        null
                        1447181628184
                        1442361500400
                        1428165287226
                        null
                        1434999533562
                        1423736755529
                        1426566352765
                        """,
                ColumnType.LONG
        );
    }

    @Test
    public void testCastDateShort() throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(ColumnType.SHORT) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select cast(rnd_short() as date) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(ColumnType.SHORT) + ")";

        assertCast(
                """
                        a
                        -27056
                        24814
                        -11455
                        -13027
                        -21227
                        -22955
                        -1398
                        21015
                        30202
                        -19496
                        -14644
                        -5356
                        -4914
                        -24335
                        -32679
                        -19832
                        -31548
                        11665
                        7739
                        23922
                        """,
                expectedMeta,
                sql
        );
    }

    @Test
    public void testCastDateTimestamp() throws Exception {
        assertCastDate(
                """
                        a
                        2015-03-14T01:40:42.379000Z
                        
                        2015-10-29T01:10:58.169000Z
                        2015-06-20T21:01:53.022000Z
                        
                        2015-08-16T15:44:28.373000Z
                        2015-10-04T11:24:49.668000Z
                        2015-08-22T21:51:00.964000Z
                        
                        2015-09-25T12:23:29.660000Z
                        
                        2015-06-26T06:02:24.851000Z
                        
                        2015-11-10T18:53:48.184000Z
                        2015-09-15T23:58:20.400000Z
                        2015-04-04T16:34:47.226000Z
                        
                        2015-06-22T18:58:53.562000Z
                        2015-02-12T10:25:55.529000Z
                        2015-03-17T04:25:52.765000Z
                        """,
                ColumnType.TIMESTAMP
        );
    }

    @Test
    public void testCastDecimalToDecimal() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT 1.5::DECIMAL(10,2) a, 2.25::DECIMAL(30,4) b FROM long_sequence(1))");
            execute("CREATE TABLE y AS (SELECT * FROM x), CAST(a AS DECIMAL(20,4)), CAST(b AS DECIMAL(9,4))");
            assertQuery("y")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb
                            1.5000\t2.2500
                            """);
            assertQuery("SELECT typeOf(a) ta, typeOf(b) tb FROM y")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ta\ttb
                            DECIMAL(20,4)\tDECIMAL(9,4)
                            """);
        });
    }

    @Test
    public void testCastDecimalToNonDecimalFails() throws Exception {
        assertCastDecimalFail(ColumnType.UUID);
        assertCastDecimalFail(ColumnType.DOUBLE);
        assertCastDecimalFail(ColumnType.LONG);
        assertCastDecimalFail(ColumnType.STRING);
        assertCastDecimalFail(ColumnType.VARCHAR);
        assertCastDecimalFail(ColumnType.LONG256);
        assertCastDecimalFail(ColumnType.BOOLEAN);
        assertCastDecimalFail(ColumnType.IPv4);
    }

    @Test
    public void testCastDoubleByte() throws Exception {
        assertCastDouble(
                """
                        a
                        80
                        8
                        8
                        65
                        79
                        22
                        34
                        76
                        42
                        0
                        72
                        42
                        70
                        38
                        0
                        32
                        0
                        97
                        24
                        63
                        """,
                ColumnType.BYTE
        );
    }

    @Test
    public void testCastDoubleDate() throws Exception {
        assertCastDouble(
                """
                        a
                        1970-01-01T00:00:00.080Z
                        1970-01-01T00:00:00.008Z
                        1970-01-01T00:00:00.008Z
                        1970-01-01T00:00:00.065Z
                        1970-01-01T00:00:00.079Z
                        1970-01-01T00:00:00.022Z
                        1970-01-01T00:00:00.034Z
                        1970-01-01T00:00:00.076Z
                        1970-01-01T00:00:00.042Z
                        
                        1970-01-01T00:00:00.072Z
                        1970-01-01T00:00:00.042Z
                        1970-01-01T00:00:00.070Z
                        1970-01-01T00:00:00.038Z
                        1970-01-01T00:00:00.000Z
                        1970-01-01T00:00:00.032Z
                        
                        1970-01-01T00:00:00.097Z
                        1970-01-01T00:00:00.024Z
                        1970-01-01T00:00:00.063Z
                        """,
                ColumnType.DATE
        );
    }

    @Test
    public void testCastDoubleFloat() throws Exception {
        assertCastDouble(
                """
                        a
                        80.43224
                        8.486964
                        8.438321
                        65.08594
                        79.056755
                        22.452341
                        34.9107
                        76.1103
                        42.17769
                        null
                        72.61136
                        42.24357
                        70.9436
                        38.539948
                        0.35983673
                        32.881767
                        null
                        97.71103
                        24.808813
                        63.816074
                        """,
                ColumnType.FLOAT
        );
    }

    @Test
    public void testCastDoubleInt() throws Exception {
        assertCastDouble(
                """
                        a
                        80
                        8
                        8
                        65
                        79
                        22
                        34
                        76
                        42
                        null
                        72
                        42
                        70
                        38
                        0
                        32
                        null
                        97
                        24
                        63
                        """,
                ColumnType.INT
        );
    }

    @Test
    public void testCastDoubleLong() throws Exception {
        assertCastDouble(
                """
                        a
                        80
                        8
                        8
                        65
                        79
                        22
                        34
                        76
                        42
                        null
                        72
                        42
                        70
                        38
                        0
                        32
                        null
                        97
                        24
                        63
                        """,
                ColumnType.LONG
        );
    }

    @Test
    public void testCastDoubleShort() throws Exception {
        assertCastDouble(
                """
                        a
                        80
                        8
                        8
                        65
                        79
                        22
                        34
                        76
                        42
                        0
                        72
                        42
                        70
                        38
                        0
                        32
                        0
                        97
                        24
                        63
                        """,
                ColumnType.SHORT
        );
    }

    @Test
    public void testCastDoubleTimestamp() throws Exception {
        assertCastDouble(
                """
                        a
                        1970-01-01T00:00:00.000080Z
                        1970-01-01T00:00:00.000008Z
                        1970-01-01T00:00:00.000008Z
                        1970-01-01T00:00:00.000065Z
                        1970-01-01T00:00:00.000079Z
                        1970-01-01T00:00:00.000022Z
                        1970-01-01T00:00:00.000034Z
                        1970-01-01T00:00:00.000076Z
                        1970-01-01T00:00:00.000042Z
                        
                        1970-01-01T00:00:00.000072Z
                        1970-01-01T00:00:00.000042Z
                        1970-01-01T00:00:00.000070Z
                        1970-01-01T00:00:00.000038Z
                        1970-01-01T00:00:00.000000Z
                        1970-01-01T00:00:00.000032Z
                        
                        1970-01-01T00:00:00.000097Z
                        1970-01-01T00:00:00.000024Z
                        1970-01-01T00:00:00.000063Z
                        """,
                ColumnType.TIMESTAMP
        );
    }

    @Test
    public void testCastFloatByte() throws Exception {
        assertCastFloat(
                """
                        a
                        80
                        0
                        8
                        29
                        0
                        93
                        13
                        79
                        0
                        22
                        0
                        34
                        0
                        76
                        52
                        55
                        0
                        72
                        62
                        66
                        """,
                ColumnType.BYTE
        );
    }

    @Test
    public void testCastFloatDate() throws Exception {
        assertCastFloat(
                """
                        a
                        1970-01-01T00:00:00.080Z
                        
                        1970-01-01T00:00:00.008Z
                        1970-01-01T00:00:00.029Z
                        
                        1970-01-01T00:00:00.093Z
                        1970-01-01T00:00:00.013Z
                        1970-01-01T00:00:00.079Z
                        
                        1970-01-01T00:00:00.022Z
                        
                        1970-01-01T00:00:00.034Z
                        
                        1970-01-01T00:00:00.076Z
                        1970-01-01T00:00:00.052Z
                        1970-01-01T00:00:00.055Z
                        
                        1970-01-01T00:00:00.072Z
                        1970-01-01T00:00:00.062Z
                        1970-01-01T00:00:00.066Z
                        """,
                ColumnType.DATE
        );
    }

    @Test
    public void testCastFloatDouble() throws Exception {
        assertCastFloat(
                """
                        a
                        80.43223571777344
                        null
                        8.48696231842041
                        29.919904708862305
                        null
                        93.446044921875
                        13.123357772827148
                        79.05675506591797
                        null
                        22.45233726501465
                        null
                        34.910701751708984
                        null
                        76.11029052734375
                        52.43722915649414
                        55.991615295410156
                        null
                        72.61135864257812
                        62.76953887939453
                        66.93836975097656
                        """,
                ColumnType.DOUBLE
        );
    }

    @Test
    public void testCastFloatInt() throws Exception {
        assertCastFloat(
                """
                        a
                        80
                        null
                        8
                        29
                        null
                        93
                        13
                        79
                        null
                        22
                        null
                        34
                        null
                        76
                        52
                        55
                        null
                        72
                        62
                        66
                        """,
                ColumnType.INT
        );
    }

    @Test
    public void testCastFloatLong() throws Exception {
        assertCastFloat(
                """
                        a
                        80
                        null
                        8
                        29
                        null
                        93
                        13
                        79
                        null
                        22
                        null
                        34
                        null
                        76
                        52
                        55
                        null
                        72
                        62
                        66
                        """,
                ColumnType.LONG
        );
    }

    @Test
    public void testCastFloatShort() throws Exception {
        assertCastFloat(
                """
                        a
                        80
                        0
                        8
                        29
                        0
                        93
                        13
                        79
                        0
                        22
                        0
                        34
                        0
                        76
                        52
                        55
                        0
                        72
                        62
                        66
                        """,
                ColumnType.SHORT
        );
    }

    @Test
    public void testCastFloatTimestamp() throws Exception {
        assertCastFloat(
                """
                        a
                        1970-01-01T00:00:00.000080Z
                        
                        1970-01-01T00:00:00.000008Z
                        1970-01-01T00:00:00.000029Z
                        
                        1970-01-01T00:00:00.000093Z
                        1970-01-01T00:00:00.000013Z
                        1970-01-01T00:00:00.000079Z
                        
                        1970-01-01T00:00:00.000022Z
                        
                        1970-01-01T00:00:00.000034Z
                        
                        1970-01-01T00:00:00.000076Z
                        1970-01-01T00:00:00.000052Z
                        1970-01-01T00:00:00.000055Z
                        
                        1970-01-01T00:00:00.000072Z
                        1970-01-01T00:00:00.000062Z
                        1970-01-01T00:00:00.000066Z
                        """,
                ColumnType.TIMESTAMP
        );
    }

    @Test
    public void testCastIntByte() throws Exception {
        assertCastInt(
                """
                        a
                        1
                        19
                        30
                        16
                        7
                        26
                        26
                        15
                        14
                        0
                        21
                        15
                        3
                        4
                        6
                        19
                        7
                        13
                        17
                        25
                        """,
                ColumnType.BYTE,
                0
        );
    }

    @Test
    public void testCastIntDate() throws Exception {
        assertCastInt(
                """
                        a
                        1970-01-01T00:00:00.001Z
                        
                        1970-01-01T00:00:00.022Z
                        1970-01-01T00:00:00.022Z
                        
                        1970-01-01T00:00:00.007Z
                        1970-01-01T00:00:00.026Z
                        1970-01-01T00:00:00.026Z
                        
                        1970-01-01T00:00:00.013Z
                        
                        1970-01-01T00:00:00.000Z
                        
                        1970-01-01T00:00:00.025Z
                        1970-01-01T00:00:00.021Z
                        1970-01-01T00:00:00.023Z
                        
                        1970-01-01T00:00:00.006Z
                        1970-01-01T00:00:00.019Z
                        1970-01-01T00:00:00.007Z
                        """,
                ColumnType.DATE
        );
    }

    @Test
    public void testCastIntDouble() throws Exception {
        assertCastInt(
                """
                        a
                        1.0
                        null
                        22.0
                        22.0
                        null
                        7.0
                        26.0
                        26.0
                        null
                        13.0
                        null
                        0.0
                        null
                        25.0
                        21.0
                        23.0
                        null
                        6.0
                        19.0
                        7.0
                        """,
                ColumnType.DOUBLE
        );
    }

    @Test
    public void testCastIntFloat() throws Exception {
        assertCastInt(
                """
                        a
                        1.0
                        null
                        22.0
                        22.0
                        null
                        7.0
                        26.0
                        26.0
                        null
                        13.0
                        null
                        0.0
                        null
                        25.0
                        21.0
                        23.0
                        null
                        6.0
                        19.0
                        7.0
                        """,
                ColumnType.FLOAT
        );
    }

    @Test
    public void testCastIntLong() throws Exception {
        assertCastInt(
                """
                        a
                        1
                        null
                        22
                        22
                        null
                        7
                        26
                        26
                        null
                        13
                        null
                        0
                        null
                        25
                        21
                        23
                        null
                        6
                        19
                        7
                        """,
                ColumnType.LONG
        );
    }

    @Test
    public void testCastIntShort() throws Exception {
        assertCastInt(
                """
                        a
                        1
                        19
                        30
                        16
                        7
                        26
                        26
                        15
                        14
                        0
                        21
                        15
                        3
                        4
                        6
                        19
                        7
                        13
                        17
                        25
                        """,
                ColumnType.SHORT,
                0
        );
    }

    @Test
    public void testCastIntTimestamp() throws Exception {
        String expectedData = """
                a
                1970-01-01T00:00:00.000001Z
                
                1970-01-01T00:00:00.000022Z
                1970-01-01T00:00:00.000022Z
                
                1970-01-01T00:00:00.000007Z
                1970-01-01T00:00:00.000026Z
                1970-01-01T00:00:00.000026Z
                
                1970-01-01T00:00:00.000013Z
                
                1970-01-01T00:00:00.000000Z
                
                1970-01-01T00:00:00.000025Z
                1970-01-01T00:00:00.000021Z
                1970-01-01T00:00:00.000023Z
                
                1970-01-01T00:00:00.000006Z
                1970-01-01T00:00:00.000019Z
                1970-01-01T00:00:00.000007Z
                """;
        assertCastInt(expectedData, ColumnType.TIMESTAMP);
    }

    @Test
    public void testCastLongByte() throws Exception {
        assertCastLong(
                """
                        a
                        22
                        11
                        6
                        26
                        21
                        1
                        20
                        15
                        9
                        26
                        30
                        8
                        0
                        4
                        16
                        10
                        6
                        3
                        8
                        12
                        """,
                ColumnType.BYTE,
                0
        );
    }

    @Test
    public void testCastLongDate() throws Exception {
        assertCastLong(
                """
                        a
                        1970-01-01T00:00:00.022Z
                        
                        1970-01-01T00:00:00.017Z
                        1970-01-01T00:00:00.002Z
                        
                        1970-01-01T00:00:00.021Z
                        1970-01-01T00:00:00.001Z
                        1970-01-01T00:00:00.020Z
                        
                        1970-01-01T00:00:00.014Z
                        
                        1970-01-01T00:00:00.026Z
                        
                        1970-01-01T00:00:00.023Z
                        1970-01-01T00:00:00.002Z
                        1970-01-01T00:00:00.024Z
                        
                        1970-01-01T00:00:00.016Z
                        1970-01-01T00:00:00.010Z
                        1970-01-01T00:00:00.006Z
                        """,
                ColumnType.DATE
        );
    }

    @Test
    public void testCastLongDouble() throws Exception {
        assertCastLong(
                """
                        a
                        22.0
                        null
                        17.0
                        2.0
                        null
                        21.0
                        1.0
                        20.0
                        null
                        14.0
                        null
                        26.0
                        null
                        23.0
                        2.0
                        24.0
                        null
                        16.0
                        10.0
                        6.0
                        """,
                ColumnType.DOUBLE
        );
    }

    @Test
    public void testCastLongFloat() throws Exception {
        assertCastLong(
                """
                        a
                        22.0
                        null
                        17.0
                        2.0
                        null
                        21.0
                        1.0
                        20.0
                        null
                        14.0
                        null
                        26.0
                        null
                        23.0
                        2.0
                        24.0
                        null
                        16.0
                        10.0
                        6.0
                        """,
                ColumnType.FLOAT
        );
    }

    @Test
    public void testCastLongInt() throws Exception {
        assertCastLong(
                """
                        a
                        22
                        11
                        6
                        26
                        21
                        1
                        20
                        15
                        9
                        26
                        30
                        8
                        0
                        4
                        16
                        10
                        6
                        3
                        8
                        12
                        """,
                ColumnType.INT, 0
        );
    }

    @Test
    public void testCastLongShort() throws Exception {
        assertCastLong(
                """
                        a
                        22
                        11
                        6
                        26
                        21
                        1
                        20
                        15
                        9
                        26
                        30
                        8
                        0
                        4
                        16
                        10
                        6
                        3
                        8
                        12
                        """,
                ColumnType.SHORT, 0
        );
    }

    @Test
    public void testComentOnlyQuery() throws Exception {
        assertQuery("/* comment */")
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns("\n");
    }

    @Test
    public void testCastLongTimestamp() throws Exception {
        assertCastLong(
                """
                        a
                        1970-01-01T00:00:00.000022Z
                        
                        1970-01-01T00:00:00.000017Z
                        1970-01-01T00:00:00.000002Z
                        
                        1970-01-01T00:00:00.000021Z
                        1970-01-01T00:00:00.000001Z
                        1970-01-01T00:00:00.000020Z
                        
                        1970-01-01T00:00:00.000014Z
                        
                        1970-01-01T00:00:00.000026Z
                        
                        1970-01-01T00:00:00.000023Z
                        1970-01-01T00:00:00.000002Z
                        1970-01-01T00:00:00.000024Z
                        
                        1970-01-01T00:00:00.000016Z
                        1970-01-01T00:00:00.000010Z
                        1970-01-01T00:00:00.000006Z
                        """,
                ColumnType.TIMESTAMP
        );
    }

    @Test
    public void testCompareStringAndChar() throws Exception {
        assertMemoryLeak(() -> {
            // constant
            assertQuery("select 'ab' > 'a'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select 'ab' = 'a'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select 'ab' != 'a'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select 'ab' < 'a'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");

            // non-constant
            assertQuery("select x < 'd' from (select 'a' x union all select 'cd')")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\ntrue\n");
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_str('be', 'cd') < 'd' ")
                    .noLeakCheck()
                    .returnsOnce("column\ntrue\n");
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_str('ac', 'be', 'cd') != 'd'")
                    .noLeakCheck()
                    .returnsOnce("column\ntrue\n");
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_str('d', 'cd') != 'd' from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            true
                            true
                            true
                            true
                            false
                            """);

            assertQuery("select cast('ab' as char) <= 'a'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast('ab' as string) <= 'a'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('a' as string) <= 'a'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast('a' as char) <= 'a'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast('a' as char) <= 'a'::string")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast('' as char) = null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast('' as char) < null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('' as char) > null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('' as char) <= null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('' as char) >= null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('' as string) = null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('' as string) <= null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast(null as string) = null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast(null as string) <= null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast(null as string) >= null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select datediff('ma', 0::timestamp, 1::timestamp) ")
                    .noLeakCheck()
                    .fails(16, "argument type mismatch for function `datediff` at #1 expected: CHAR, actual: STRING");
        });
    }

    @Test
    public void testCastNonNumericToDecimalFails() throws Exception {
        // the record copier has no arm for these sources, so the cast clause has to refuse them
        assertCastToDecimalFail("rnd_double()", ColumnType.DOUBLE);
        assertCastToDecimalFail("rnd_float()", ColumnType.FLOAT);
        assertCastToDecimalFail("rnd_date(0, 1000, 0)", ColumnType.DATE);
        assertCastToDecimalFail("rnd_boolean()", ColumnType.BOOLEAN);
        assertCastToDecimalFail("rnd_uuid4()", ColumnType.UUID);
    }

    @Test
    public void testCastNullSourceToFixed() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE y AS (SELECT NULL a FROM long_sequence(1)), CAST(a AS INT)");
            assertQuery("y")
                    .noLeakCheck()
                    .expectSize()
                    .returns("a\nnull\n");
        });
    }

    @Test
    public void testCastNumberFail() throws Exception {
        assertCastIntFail(ColumnType.BOOLEAN);
        assertCastLongFail(ColumnType.BOOLEAN);
        assertCastByteFail(ColumnType.BOOLEAN);
        assertCastShortFail(ColumnType.BOOLEAN);
        assertCastFloatFail(ColumnType.BOOLEAN);
        assertCastDoubleFail(ColumnType.BOOLEAN);

        assertCastIntFail(ColumnType.STRING);
        assertCastLongFail(ColumnType.STRING);
        assertCastByteFail(ColumnType.STRING);
        assertCastShortFail(ColumnType.STRING);
        assertCastFloatFail(ColumnType.STRING);
        assertCastDoubleFail(ColumnType.STRING);

        assertCastIntFail(ColumnType.SYMBOL);
        assertCastLongFail(ColumnType.SYMBOL);
        assertCastByteFail(ColumnType.SYMBOL);
        assertCastShortFail(ColumnType.SYMBOL);
        assertCastFloatFail(ColumnType.SYMBOL);
        assertCastDoubleFail(ColumnType.SYMBOL);

        assertCastIntFail(ColumnType.BINARY);
        assertCastLongFail(ColumnType.BINARY);
        assertCastByteFail(ColumnType.BINARY);
        assertCastShortFail(ColumnType.BINARY);
        assertCastFloatFail(ColumnType.BINARY);
        assertCastDoubleFail(ColumnType.BINARY);

        assertCastStringFail(ColumnType.BYTE);
        assertCastStringFail(ColumnType.SHORT);
        assertCastStringFail(ColumnType.INT);
        assertCastStringFail(ColumnType.LONG);
        assertCastStringFail(ColumnType.FLOAT);
        assertCastStringFail(ColumnType.DOUBLE);
        assertCastStringFail(ColumnType.DATE);
        assertCastStringFail(ColumnType.TIMESTAMP);

        assertCastSymbolFail(ColumnType.BYTE);
        assertCastSymbolFail(ColumnType.SHORT);
        assertCastSymbolFail(ColumnType.INT);
        assertCastSymbolFail(ColumnType.LONG);
        assertCastSymbolFail(ColumnType.FLOAT);
        assertCastSymbolFail(ColumnType.DOUBLE);
        assertCastSymbolFail(ColumnType.DATE);
        assertCastSymbolFail(ColumnType.TIMESTAMP);
    }

    @Test
    public void testCastNumericToDecimal() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT 42::BYTE b, 4200::SHORT s, 420000 i, 42000000000L l, '7'::CHAR c FROM long_sequence(1))");
            execute("CREATE TABLE y AS (SELECT * FROM x)" +
                    ", CAST(b AS DECIMAL(10,2)), CAST(s AS DECIMAL(10,2)), CAST(i AS DECIMAL(10,2))" +
                    ", CAST(l AS DECIMAL(20,2)), CAST(c AS DECIMAL(10,2))");
            assertQuery("y")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            b\ts\ti\tl\tc
                            42.00\t4200.00\t420000.00\t42000000000.00\t7.00
                            """);
        });
    }

    @Test
    public void testCastShortByte() throws Exception {
        assertCastShort(
                """
                        a
                        48
                        110
                        63
                        99
                        107
                        43
                        -10
                        -105
                        122
                        -88
                        -76
                        108
                        -78
                        -113
                        39
                        -8
                        -68
                        17
                        -69
                        -14
                        """,
                ColumnType.BYTE,
                -128,
                127
        );
    }

    @Test
    public void testCastShortDate() throws Exception {
        assertCastShort(
                """
                        a
                        1970-01-01T00:00:01.430Z
                        1970-01-01T00:00:01.238Z
                        1970-01-01T00:00:01.204Z
                        1970-01-01T00:00:01.751Z
                        1970-01-01T00:00:01.751Z
                        1970-01-01T00:00:01.429Z
                        1970-01-01T00:00:01.397Z
                        1970-01-01T00:00:01.539Z
                        1970-01-01T00:00:01.501Z
                        1970-01-01T00:00:01.045Z
                        1970-01-01T00:00:01.318Z
                        1970-01-01T00:00:01.255Z
                        1970-01-01T00:00:01.838Z
                        1970-01-01T00:00:01.784Z
                        1970-01-01T00:00:01.928Z
                        1970-01-01T00:00:01.381Z
                        1970-01-01T00:00:01.822Z
                        1970-01-01T00:00:01.414Z
                        1970-01-01T00:00:01.588Z
                        1970-01-01T00:00:01.371Z
                        """,
                ColumnType.DATE
        );
    }

    @Test
    public void testCastShortDouble() throws Exception {
        assertCastShort(
                """
                        a
                        1430.0
                        1238.0
                        1204.0
                        1751.0
                        1751.0
                        1429.0
                        1397.0
                        1539.0
                        1501.0
                        1045.0
                        1318.0
                        1255.0
                        1838.0
                        1784.0
                        1928.0
                        1381.0
                        1822.0
                        1414.0
                        1588.0
                        1371.0
                        """,
                ColumnType.DOUBLE
        );
    }

    @Test
    public void testCastShortFloat() throws Exception {
        assertCastShort(
                """
                        a
                        1430.0
                        1238.0
                        1204.0
                        1751.0
                        1751.0
                        1429.0
                        1397.0
                        1539.0
                        1501.0
                        1045.0
                        1318.0
                        1255.0
                        1838.0
                        1784.0
                        1928.0
                        1381.0
                        1822.0
                        1414.0
                        1588.0
                        1371.0
                        """,
                ColumnType.FLOAT
        );
    }

    @Test
    public void testCastShortInt() throws Exception {
        assertCastShort(
                """
                        a
                        1430
                        1238
                        1204
                        1751
                        1751
                        1429
                        1397
                        1539
                        1501
                        1045
                        1318
                        1255
                        1838
                        1784
                        1928
                        1381
                        1822
                        1414
                        1588
                        1371
                        """,
                ColumnType.INT
        );
    }

    @Test
    public void testCastShortLong() throws Exception {
        assertCastShort(
                """
                        a
                        1430
                        1238
                        1204
                        1751
                        1751
                        1429
                        1397
                        1539
                        1501
                        1045
                        1318
                        1255
                        1838
                        1784
                        1928
                        1381
                        1822
                        1414
                        1588
                        1371
                        """,
                ColumnType.LONG
        );
    }

    @Test
    public void testCastShortTimestamp() throws Exception {
        assertCastShort(
                """
                        a
                        1970-01-01T00:00:00.001430Z
                        1970-01-01T00:00:00.001238Z
                        1970-01-01T00:00:00.001204Z
                        1970-01-01T00:00:00.001751Z
                        1970-01-01T00:00:00.001751Z
                        1970-01-01T00:00:00.001429Z
                        1970-01-01T00:00:00.001397Z
                        1970-01-01T00:00:00.001539Z
                        1970-01-01T00:00:00.001501Z
                        1970-01-01T00:00:00.001045Z
                        1970-01-01T00:00:00.001318Z
                        1970-01-01T00:00:00.001255Z
                        1970-01-01T00:00:00.001838Z
                        1970-01-01T00:00:00.001784Z
                        1970-01-01T00:00:00.001928Z
                        1970-01-01T00:00:00.001381Z
                        1970-01-01T00:00:00.001822Z
                        1970-01-01T00:00:00.001414Z
                        1970-01-01T00:00:00.001588Z
                        1970-01-01T00:00:00.001371Z
                        """,
                ColumnType.TIMESTAMP
        );
    }

    @Test
    public void testCastString() throws Exception {
        final String expectedData = """
                a
                JWCPS
                
                RXPEHNRXG
                
                
                XIBBT
                GWFFY
                EYYQEHBHFO
                PDXYSBEOUO
                HRUEDRQQUL
                JGETJRSZS
                RFBVTMHGO
                ZVDZJMY
                CXZOUICWEK
                VUVSDOTS
                YYCTG
                LYXWCKYLSU
                SWUGSHOLNV
                
                BZXIOVI
                """;

        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"SYMBOL\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select rnd_str(5,10,2) a from long_sequence(20))" +
                "), cast(a as SYMBOL)";

        assertCast(expectedData, expectedMeta, sql);
    }

    @Test
    public void testCastTimestampByte() throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(ColumnType.BYTE) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select rnd_byte()::timestamp a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(ColumnType.BYTE) + ")";

        assertCast(
                """
                        a
                        76
                        102
                        27
                        87
                        79
                        79
                        122
                        83
                        90
                        76
                        84
                        84
                        74
                        55
                        83
                        88
                        32
                        21
                        91
                        74
                        """,
                expectedMeta,
                sql
        );
    }

    @Test
    public void testCastTimestampDate() throws Exception {
        assertCastTimestamp(
                """
                        a
                        2015-12-27T07:50:58.992Z
                        
                        2015-11-11T04:53:52.325Z
                        2015-12-23T09:55:40.841Z
                        
                        2015-03-01T17:21:30.549Z
                        2015-08-11T04:44:49.997Z
                        2015-11-04T22:21:35.124Z
                        
                        2015-05-27T06:28:53.379Z
                        
                        2015-11-06T07:59:51.480Z
                        
                        2015-07-14T11:54:20.781Z
                        2015-08-29T01:32:49.345Z
                        2015-08-29T23:55:43.664Z
                        
                        2015-08-26T10:11:44.609Z
                        2015-10-03T23:38:25.356Z
                        2015-11-24T20:19:13.843Z
                        """,
                ColumnType.DATE
        );
    }

    @Test
    public void testCastTimestampDouble() throws Exception {
        assertCastTimestamp(
                """
                        a
                        1.451202658992217E15
                        null
                        1.447217632325101E15
                        1.450864540841629E15
                        null
                        1.425230490549402E15
                        1.439268289997654E15
                        1.446675695124307E15
                        null
                        1.43270813337987E15
                        null
                        1.446796791480192E15
                        null
                        1.436874860781965E15
                        1.440811969345686E15
                        1.44089254366482E15
                        null
                        1.440583904609561E15
                        1.443915505356062E15
                        1.448396353843643E15
                        """,
                ColumnType.DOUBLE
        );
    }

    @Test
    public void testCastTimestampFloat() throws Exception {
        assertCastTimestamp(
                """
                        a
                        1.4512026E15
                        null
                        1.4472177E15
                        1.4508645E15
                        null
                        1.4252305E15
                        1.4392682E15
                        1.4466757E15
                        null
                        1.4327081E15
                        null
                        1.4467968E15
                        null
                        1.4368749E15
                        1.440812E15
                        1.4408925E15
                        null
                        1.4405838E15
                        1.4439155E15
                        1.4483964E15
                        """,
                ColumnType.FLOAT
        );
    }

    @Test
    public void testCastTimestampInt() throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(ColumnType.INT) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select rnd_int()::timestamp a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(ColumnType.INT) + ")";

        assertCast(
                """
                        a
                        -1148479920
                        315515118
                        1548800833
                        -727724771
                        73575701
                        -948263339
                        1326447242
                        592859671
                        1868723706
                        -847531048
                        -1191262516
                        -2041844972
                        -1436881714
                        -1575378703
                        806715481
                        1545253512
                        1569490116
                        1573662097
                        -409854405
                        339631474
                        """,
                expectedMeta,
                sql
        );
    }

    @Test
    public void testCastTimestampLong() throws Exception {
        assertCastTimestamp(
                """
                        a
                        1451202658992217
                        null
                        1447217632325101
                        1450864540841629
                        null
                        1425230490549402
                        1439268289997654
                        1446675695124307
                        null
                        1432708133379870
                        null
                        1446796791480192
                        null
                        1436874860781965
                        1440811969345686
                        1440892543664820
                        null
                        1440583904609561
                        1443915505356062
                        1448396353843643
                        """,
                ColumnType.LONG
        );
    }

    @Test
    public void testCastTimestampShort() throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(ColumnType.SHORT) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select rnd_short()::timestamp a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(ColumnType.SHORT) + ")";

        assertCast(
                """
                        a
                        -27056
                        24814
                        -11455
                        -13027
                        -21227
                        -22955
                        -1398
                        21015
                        30202
                        -19496
                        -14644
                        -5356
                        -4914
                        -24335
                        -32679
                        -19832
                        -31548
                        11665
                        7739
                        23922
                        """,
                expectedMeta,
                sql
        );
    }

    @Test
    public void testCloseFactoryWithoutUsingCursor() throws Exception {
        String query = "select * from y where j > :lim";
        assertMemoryLeak(() -> {
            try {
                execute(
                        "create table y as (" +
                                "select" +
                                " cast(x as int) i," +
                                " rnd_symbol('msft','ibm', 'googl') sym2," +
                                " round(rnd_double(0), 3) price," +
                                " to_timestamp('2018-01', 'yyyy-MM') + x * 120000000 timestamp," +
                                " rnd_boolean() b," +
                                " rnd_str(1,1,2) c," +
                                " rnd_double(2) d," +
                                " rnd_float(2) e," +
                                " rnd_short(10,1024) f," +
                                " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                                " rnd_symbol(4,4,4,2) ik," +
                                " rnd_long() j," +
                                " timestamp_sequence(0, 1000000000) k," +
                                " rnd_byte(2,50) l," +
                                " rnd_bin(10, 20, 2) m," +
                                " rnd_str(5,16,2) n" +
                                " from long_sequence(30)" +
                                ") timestamp(timestamp)"
                );

                bindVariableService.setLong("lim", 4);
                final RecordCursorFactory factory = select(query);
                factory.close();
            } finally {
                engine.clear();
            }
        });
    }

    @Test
    public void testCloseMissingArgRejected() throws Exception {
        assertQuery("CLOSE")
                .fails(5, "argument expected");
    }

    @Test
    public void testCloseSemicolonNotAcceptedAsArg() throws Exception {
        assertQuery("CLOSE;")
                .fails(5, "argument expected");
    }

    @Test
    public void testColumnNameWithDot() throws Exception {
        assertMemoryLeak(() -> assertQuery("create table x (" +
                "t TIMESTAMP, " +
                "`bool.flag` BOOLEAN) " +
                "timestamp(t) " +
                "partition by MONTH")
                .noLeakCheck()
                .fails(29, "new column name contains invalid characters"));
    }

    @Test
    public void testCompareVarcharAndStr() throws Exception {
        assertMemoryLeak(() -> {
            // constant
            assertQuery("select cast('ab' as varchar) > 'a'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast('ab' as varchar) = 'a'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('ab' as varchar) != 'a'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast('ab' as varchar) < 'a'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");

            // non-constant
            assertQuery("select x < 'd' from (select cast('a' as varchar) x union all select cast('cd' as varchar))")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\ntrue\n");
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_varchar('be', 'cd') < 'd' ")
                    .noLeakCheck()
                    .returnsOnce("column\ntrue\n");
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_varchar('ac', 'be', 'cd') != 'd'")
                    .noLeakCheck()
                    .returnsOnce("column\ntrue\n");

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_varchar('d', 'cd', null) != 'd' from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            true
                            true
                            true
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_str('d', 'cd', null) != 'd'::varchar from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            true
                            true
                            true
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_varchar('d', 'cd', null) < 'd' from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            true
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_str('d', 'cd', null) < 'd'::varchar from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            true
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_varchar('d', null, null) <= 'd' from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            true
                            true
                            false
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_str('d', null, null) <= 'd'::varchar from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            true
                            true
                            false
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_varchar('d', 'cd', null) > 'd' from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            false
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_str('d', 'cd', null) > 'd'::varchar from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            false
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_varchar('d', 'cd', null) >= 'd' from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            true
                            true
                            false
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_str('d', 'cd', null) >= 'd'::varchar from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            true
                            true
                            false
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_str('d', 'cd', null) >= rnd_str('d', 'cd', null) from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            true
                            false
                            true
                            false
                            true
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_varchar('d', 'cd', null) >= rnd_varchar('d', 'cd', null) from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            true
                            false
                            true
                            false
                            true
                            """);

            SharedRandom.RANDOM.set(new Rnd());

            execute("create table x as (select rnd_str('d', 'cd', null) rnd_str, rnd_varchar('d', 'cd', null) rnd_varchar from long_sequence(5))");
            assertQuery("x")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            rnd_str\trnd_varchar
                            d\td
                            cd\t
                            \t
                            \tcd
                            d\tcd
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select \"rnd_str\" > \"rnd_varchar\" from x")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            false
                            false
                            true
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select \"rnd_str\" < \"rnd_varchar\" from x")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            false
                            false
                            false
                            """);


            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_str('d', 'cd', null) < rnd_varchar('d', 'cd', null) from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            false
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_varchar('d', 'cd', null) < null from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            false
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_varchar('d', 'cd', null) > null from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            false
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_str('d', 'cd', null) > cast(null as varchar) from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            false
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_str('d', 'cd', null) < cast(null as varchar) from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            false
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_varchar('d', 'cd', null) > cast(null as varchar) from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            false
                            false
                            false
                            """);

            SharedRandom.RANDOM.set(new Rnd());
            // returnsOnce(): the query evaluates rnd_*() inline, so its values differ across the
            // re-reads returns() performs; the single cursor pass keeps the result stable.
            assertQuery("select rnd_varchar('d', 'cd', null) < cast(null as varchar) from long_sequence(5)")
                    .noLeakCheck()
                    .returnsOnce("""
                            column
                            false
                            false
                            false
                            false
                            false
                            """);

            assertQuery("select cast('ab' as char) <= cast('a' as varchar)")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast('ab' as string) <= cast('a' as varchar)")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('a' as string) <= cast('a' as varchar)")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast('a' as char) <= cast('a' as varchar)")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast('a' as char) <= 'a'::varchar")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast('' as char) = null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast('' as char) < null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('' as char) > null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('' as char) <= null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('' as char) >= null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('' as string) = null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast('' as string) <= null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nfalse\n");
            assertQuery("select cast(null as string) = null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast(null as string) <= null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select cast(null as string) >= null")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\ntrue\n");
            assertQuery("select datediff('ma', 0::timestamp, 1::timestamp) ")
                    .noLeakCheck()
                    .fails(16, "argument type mismatch for function `datediff` at #1 expected: CHAR, actual: STRING");
        });
    }

    @Test
    public void testCreateAsSelectGeoHashBitsPrecision() throws Exception {
        final String expected = """
                a\tb
                01001110110\t00100001101
                10001101001\t11111011101
                10000101010\t11100100000
                11000000101\t00001010111
                10011100111\t00111000010
                01110110001\t10110001001
                11010111111\t10001100010
                10010110001\t01010110101
                """;

        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    " select" +
                    " rnd_geohash(11) a," +
                    " rnd_geohash(11) b" +
                    " from long_sequence(8)" +
                    ")");
            assertQuery("x")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns(expected);
        });
    }

    @Test
    public void testCreateAsSelectGeoHashCharsLiteralTruncating() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select geohash from geohash")
                    .ddl("create table geohash (geohash geohash(6c))")
                    .expectSize()
                    .noLeakCheck()
                    .returns("geohash\n");
            execute("insert into geohash values(#sp052w92p18)");
            assertQuery("geohash")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            geohash
                            sp052w
                            """);
        });
    }

    @Test
    public void testCompareVarcharAndStrPlan() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select 'd' < rnd_varchar('d', 'cd', null) from long_sequence(5)")
                    .noLeakCheck()
                    .assertsPlan("""
                            VirtualRecord
                              functions: ['d'<rnd_varchar([d,cd,null])]
                                long_sequence count: 5
                            """);

            assertQuery("select 'd' <= rnd_varchar('d', 'cd', null) from long_sequence(5)")
                    .noLeakCheck()
                    .assertsPlan("""
                            VirtualRecord
                              functions: [rnd_varchar([d,cd,null])>='d']
                                long_sequence count: 5
                            """);

            assertQuery("select 'd' > rnd_varchar('d', 'cd', null) from long_sequence(5)")
                    .noLeakCheck()
                    .assertsPlan("""
                            VirtualRecord
                              functions: [rnd_varchar([d,cd,null])<'d']
                                long_sequence count: 5
                            """);

            assertQuery("select 'd' >= rnd_varchar('d', 'cd', null) from long_sequence(5)")
                    .noLeakCheck()
                    .assertsPlan("""
                            VirtualRecord
                              functions: ['d'>=rnd_varchar([d,cd,null])]
                                long_sequence count: 5
                            """);

            assertQuery("select rnd_varchar('d', 'cd', null) > 'd'::varchar from long_sequence(5)")
                    .noLeakCheck()
                    .assertsPlan("""
                            VirtualRecord
                              functions: ['d'<rnd_varchar([d,cd,null])]
                                long_sequence count: 5
                            """);

            assertQuery("select rnd_varchar('d', 'cd', null) >= 'd'::varchar  from long_sequence(5)")
                    .noLeakCheck()
                    .assertsPlan("""
                            VirtualRecord
                              functions: [rnd_varchar([d,cd,null])>='d']
                                long_sequence count: 5
                            """);

            assertQuery("select rnd_varchar('d', 'cd', null) > rnd_varchar('d', 'cd', null) from long_sequence(5)")
                    .noLeakCheck()
                    .assertsPlan("""
                            VirtualRecord
                              functions: [rnd_varchar([d,cd,null])<rnd_varchar([d,cd,null])]
                                long_sequence count: 5
                            """);

            assertQuery("select rnd_varchar('d', 'cd', null) >= rnd_varchar('d', 'cd', null)  from long_sequence(5)")
                    .noLeakCheck()
                    .assertsPlan("""
                            VirtualRecord
                              functions: [rnd_varchar([d,cd,null])>=rnd_varchar([d,cd,null])]
                                long_sequence count: 5
                            """);
        });
    }

    @Test
    public void testCompileBatchGenerationRetryAfterDdl() throws Exception {
        // The batch's first statement is DDL. A retry that re-parsed it on behalf of the SELECT
        // would hand the SELECT's code generation a CREATE TABLE model.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (42)");
            try (SchemaChangingCompiler compiler = new SchemaChangingCompiler(engine, 1, "ALTER TABLE t ADD COLUMN y INT")) {
                final RecordingBatchCallback callback = new RecordingBatchCallback(sqlExecutionContext, -1, null);
                compiler.compileBatch("""
                        CREATE TABLE u (z INT);
                        SELECT * FROM t;
                        """, sqlExecutionContext, callback);
                TestUtils.assertEquals("""
                        [CREATE TABLE u (z INT);]
                        [SELECT * FROM t;]
                        x\ty
                        42\tnull
                        """, callback.log);
                // the first generation lost the race, the second one is the retry
                Assert.assertEquals(2, compiler.generationCount);
            }
            Assert.assertNotNull(engine.getTableTokenIfExists("u"));
        });
    }

    @Test
    public void testCompileBatchGenerationRetryInsertAsSelect() throws Exception {
        // A retry that re-parsed the batch's first statement on behalf of the INSERT would give
        // the INSERT that statement's SELECT, and write its rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (x INT)");
            execute("INSERT INTO src VALUES (42)");
            execute("CREATE TABLE dst (x INT)");
            try (SchemaChangingCompiler compiler = new SchemaChangingCompiler(engine, 2, "ALTER TABLE src ADD COLUMN y INT")) {
                final RecordingBatchCallback callback = new RecordingBatchCallback(sqlExecutionContext, -1, null);
                compiler.compileBatch("""
                        SELECT 7 x FROM long_sequence(1);
                        INSERT INTO dst SELECT x FROM src;
                        """, sqlExecutionContext, callback);
                TestUtils.assertEquals("""
                        [SELECT 7 x FROM long_sequence(1);]
                        x
                        7
                        [INSERT INTO dst SELECT x FROM src;]
                        """, callback.log);
                Assert.assertEquals(3, compiler.generationCount);
            }
            assertQuery("SELECT * FROM dst")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x
                            42
                            """);
        });
    }

    @Test
    public void testCompileBatchGenerationRetryReparsesSameStatement() throws Exception {
        // The third statement's first code generation finds t out of date. Its retry must
        // re-parse the third statement, so that the callback sees each statement's plan once,
        // under its own text.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (42)");
            try (SchemaChangingCompiler compiler = new SchemaChangingCompiler(engine, 3, "ALTER TABLE t ADD COLUMN y INT")) {
                final RecordingBatchCallback callback = new RecordingBatchCallback(sqlExecutionContext, -1, null);
                compiler.compileBatch("""
                        SELECT 'first' a FROM long_sequence(1);
                        SELECT 'second' b FROM long_sequence(1);
                        SELECT * FROM t;
                        """, sqlExecutionContext, callback);
                TestUtils.assertEquals("""
                        [SELECT 'first' a FROM long_sequence(1);]
                        a
                        first
                        [SELECT 'second' b FROM long_sequence(1);]
                        b
                        second
                        [SELECT * FROM t;]
                        x\ty
                        42\tnull
                        """, callback.log);
                Assert.assertEquals(4, compiler.generationCount);
            }
        });
    }

    @Test
    public void testCreateMatViewRetriesOutOfDateTableFromScratch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('a', 1, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();

            // Passthrough wildcard view: a concurrent ALTER TABLE between bind and codegen
            // must propagate to executeCreateMatView() so wildcard capture and plan metadata
            // validation re-run against the updated base schema.
            final AtomicInteger passAttempts = new AtomicInteger();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine) {
                @Override
                protected RecordCursorFactory generateSelectOneShot(
                        QueryModel selectQueryModel,
                        @Nullable Subquery subquery,
                        SqlExecutionContext executionContext,
                        boolean generateProgressLogger
                ) throws SqlException {
                    if (subquery == null && passAttempts.incrementAndGet() == 1) {
                        engine.execute("ALTER TABLE base ADD COLUMN extra INT", executionContext);
                        drainWalQueue();
                    }
                    return super.generateSelectOneShot(selectQueryModel, subquery, executionContext, generateProgressLogger);
                }
            }) {
                final CompiledQuery cq = compiler.compile("CREATE MATERIALIZED VIEW mv_pass AS (SELECT * FROM base)", sqlExecutionContext);
                Assert.assertEquals(CREATE_MAT_VIEW, cq.getType());
                try (Operation op = cq.getOperation()) {
                    Assert.assertTrue(compiler.execute(op, sqlExecutionContext));
                }
                Assert.assertEquals(2, passAttempts.get());
            }

            // Aggregating view with PERIOD (SAMPLE BY INTERVAL): resetDerivedMetadata() restores
            // declared period and timestamp state before the retry re-validates the plan.
            final AtomicInteger periodAttempts = new AtomicInteger();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine) {
                @Override
                protected RecordCursorFactory generateSelectOneShot(
                        QueryModel selectQueryModel,
                        @Nullable Subquery subquery,
                        SqlExecutionContext executionContext,
                        boolean generateProgressLogger
                ) throws SqlException {
                    if (subquery == null && periodAttempts.incrementAndGet() == 1) {
                        engine.execute("ALTER TABLE base ADD COLUMN extra2 INT", executionContext);
                        drainWalQueue();
                    }
                    return super.generateSelectOneShot(selectQueryModel, subquery, executionContext, generateProgressLogger);
                }
            }) {
                final CompiledQuery cq = compiler.compile(
                        "CREATE MATERIALIZED VIEW mv_period REFRESH PERIOD (SAMPLE BY INTERVAL) AS (SELECT ts, count() c FROM base SAMPLE BY 1h) PARTITION BY DAY",
                        sqlExecutionContext
                );
                Assert.assertEquals(CREATE_MAT_VIEW, cq.getType());
                try (Operation op = cq.getOperation()) {
                    Assert.assertTrue(compiler.execute(op, sqlExecutionContext));
                }
                Assert.assertEquals(2, periodAttempts.get());
            }

            drainWalAndMatViewQueues();
            assertQuery("SELECT * FROM mv_pass")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            k\tv\tts\textra
                            a\t1\t2024-01-01T00:00:00.000000Z\tnull
                            """);
            assertQuery("SELECT * FROM mv_period")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tc
                            2024-01-01T00:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testExplainAndUpdateRetryOutOfDateTableDuringCodegen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE u (k SYMBOL, w LONG)");
            execute("INSERT INTO t VALUES ('a', 1, '2024-01-01T00:00:00.000000Z'), ('b', 2, '2024-01-01T00:00:01.000000Z')");
            execute("INSERT INTO u VALUES ('a', 10)");

            // EXPLAIN SELECT retries when a referenced table changes before codegen.
            try (SchemaChangingCompiler compiler = new SchemaChangingCompiler(engine, 1, "ALTER TABLE t ADD COLUMN extra1 INT")) {
                final CompiledQuery cq = compiler.compile("EXPLAIN SELECT * FROM t", sqlExecutionContext);
                Assert.assertEquals(EXPLAIN, cq.getType());
                try (RecordCursorFactory factory = cq.getRecordCursorFactory(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                Assert.assertEquals(2, compiler.generationCount);
            }

            // EXPLAIN UPDATE retries when the target table changes before codegen.
            try (SchemaChangingCompiler compiler = new SchemaChangingCompiler(engine, 1, "ALTER TABLE t ADD COLUMN extra2 INT")) {
                final CompiledQuery cq = compiler.compile("EXPLAIN UPDATE t SET v = v + 1", sqlExecutionContext);
                Assert.assertEquals(EXPLAIN, cq.getType());
                try (RecordCursorFactory factory = cq.getRecordCursorFactory(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                Assert.assertEquals(2, compiler.generationCount);
            }

            // Non-WAL UPDATE retries when a joined/referenced table changes before codegen.
            try (SchemaChangingCompiler compiler = new SchemaChangingCompiler(engine, 1, "ALTER TABLE u ADD COLUMN extra INT")) {
                final CompiledQuery cq = compiler.compile("UPDATE t SET v = v + 10 WHERE k IN (SELECT k FROM u)", sqlExecutionContext);
                Assert.assertEquals(UPDATE, cq.getType());
                try (OperationFuture future = cq.execute(null)) {
                    future.await();
                }
                Assert.assertEquals(2, compiler.generationCount);
            }
            assertQuery("SELECT k, v FROM t ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tv
                            a\t11
                            b\t2
                            """);

            // WAL UPDATE retries when the target table changes before codegen.
            execute("CREATE TABLE tw (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO tw VALUES ('a', 5, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();
            final AtomicInteger walAttempts = new AtomicInteger();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine) {
                @Override
                protected RecordCursorFactory generateSelectOneShot(
                        QueryModel selectQueryModel,
                        @Nullable Subquery subquery,
                        SqlExecutionContext executionContext,
                        boolean generateProgressLogger
                ) throws SqlException {
                    if (subquery == null && walAttempts.incrementAndGet() == 1) {
                        engine.execute("ALTER TABLE tw ADD COLUMN extra INT", executionContext);
                        drainWalQueue();
                    }
                    return super.generateSelectOneShot(selectQueryModel, subquery, executionContext, generateProgressLogger);
                }
            }) {
                final CompiledQuery cq = compiler.compile("UPDATE tw SET v = v + 7", sqlExecutionContext);
                Assert.assertEquals(UPDATE, cq.getType());
                try (OperationFuture future = cq.execute(null)) {
                    future.await();
                }
                Assert.assertEquals(2, walAttempts.get());
            }
            drainWalQueue();
            assertQuery("SELECT k, v FROM tw")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tv
                            a\t12
                            """);

            // Exhausting recompile attempts fails cleanly with too many retries for both EXPLAIN and UPDATE.
            final AtomicInteger colCounter = new AtomicInteger();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine) {
                @Override
                protected RecordCursorFactory generateSelectOneShot(
                        QueryModel selectQueryModel,
                        @Nullable Subquery subquery,
                        SqlExecutionContext executionContext,
                        boolean generateProgressLogger
                ) throws SqlException {
                    if (subquery == null) {
                        engine.execute("ALTER TABLE u ADD COLUMN c" + colCounter.incrementAndGet() + " INT", executionContext);
                    }
                    return super.generateSelectOneShot(selectQueryModel, subquery, executionContext, generateProgressLogger);
                }
            }) {
                try {
                    compiler.compile("EXPLAIN SELECT * FROM u", sqlExecutionContext);
                    Assert.fail("expected retry exhaustion for EXPLAIN");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "too many ");
                }
                try {
                    compiler.compile("UPDATE t SET v = v + 1 WHERE k IN (SELECT k FROM u)", sqlExecutionContext);
                    Assert.fail("expected retry exhaustion for UPDATE");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "too many ");
                }
            }
        });
    }

    @Test
    public void testSelectCacheableReflectsFinalModelAfterRetry() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat SYMBOL, val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE names (cat SYMBOL)");
            execute("INSERT INTO data VALUES ('a', 1, '2024-01-01T00:00:00.000000Z'), ('b', 2, '2024-01-01T00:00:01.000000Z')");
            execute("INSERT INTO names VALUES ('a'), ('b')");
            execute("CREATE VIEW v AS (SELECT cat, val FROM data)");

            // Cacheable -> non-cacheable: view changes to a dynamic PIVOT IN (subquery) during retry.
            final AtomicInteger toNonCacheableAttempts = new AtomicInteger();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine) {
                @Override
                protected RecordCursorFactory generateSelectOneShot(
                        QueryModel selectQueryModel,
                        @Nullable Subquery subquery,
                        SqlExecutionContext executionContext,
                        boolean generateProgressLogger
                ) throws SqlException {
                    if (subquery == null && toNonCacheableAttempts.incrementAndGet() == 1) {
                        engine.execute("ALTER VIEW v AS (SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM names ORDER BY cat)))", executionContext);
                        engine.execute("ALTER TABLE data ADD COLUMN extra1 INT", executionContext);
                    }
                    return super.generateSelectOneShot(selectQueryModel, subquery, executionContext, generateProgressLogger);
                }
            }) {
                final CompiledQuery cq = compiler.compile("SELECT * FROM v", sqlExecutionContext);
                Assert.assertEquals(SELECT, cq.getType());
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    Assert.assertFalse("retried dynamic PIVOT view query must not be marked cacheable", cq.isCacheable());
                    Assert.assertEquals(2, toNonCacheableAttempts.get());
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    a\tb
                                    1\t2
                                    """);
                }
            }

            // Non-cacheable -> cacheable: dynamic PIVOT view changes back to a plain SELECT during retry.
            final AtomicInteger toCacheableAttempts = new AtomicInteger();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine) {
                @Override
                protected RecordCursorFactory generateSelectOneShot(
                        QueryModel selectQueryModel,
                        @Nullable Subquery subquery,
                        SqlExecutionContext executionContext,
                        boolean generateProgressLogger
                ) throws SqlException {
                    if (subquery == null && toCacheableAttempts.incrementAndGet() == 1) {
                        engine.execute("ALTER VIEW v AS (SELECT cat, val FROM data)", executionContext);
                        engine.execute("ALTER TABLE data ADD COLUMN extra2 INT", executionContext);
                    }
                    return super.generateSelectOneShot(selectQueryModel, subquery, executionContext, generateProgressLogger);
                }
            }) {
                final CompiledQuery cq = compiler.compile("SELECT * FROM v", sqlExecutionContext);
                Assert.assertEquals(SELECT, cq.getType());
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    Assert.assertTrue("retried plain view query must be marked cacheable", cq.isCacheable());
                    Assert.assertEquals(2, toCacheableAttempts.get());
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .expectSize()
                            .returns("""
                                    cat\tval
                                    a\t1
                                    b\t2
                                    """);
                }
            }
        });
    }

    @Test
    public void testCompileBatchPostCompileRetryReparsesSameStatement() throws Exception {
        // t changes after the third statement compiled and before it runs, so the callback's
        // cursor open throws TableReferenceOutOfDateException. compileBatch() must recompile the
        // third statement and pass its own text to both callbacks again.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (42)");
            try (SchemaChangingCompiler compiler = new SchemaChangingCompiler(engine, -1, null)) {
                final RecordingBatchCallback callback = new RecordingBatchCallback(sqlExecutionContext, 3, "ALTER TABLE t ADD COLUMN y INT");
                compiler.compileBatch("""
                        SELECT 'first' a FROM long_sequence(1);
                        SELECT 'second' b FROM long_sequence(1);
                        SELECT * FROM t;
                        """, sqlExecutionContext, callback);
                TestUtils.assertEquals("""
                        [SELECT 'first' a FROM long_sequence(1);]
                        a
                        first
                        [SELECT 'second' b FROM long_sequence(1);]
                        b
                        second
                        [SELECT * FROM t;]
                        out of date
                        [SELECT * FROM t;]
                        x\ty
                        42\tnull
                        """, callback.log);
                TestUtils.assertEquals("""
                        SELECT 'first' a FROM long_sequence(1);
                        SELECT 'second' b FROM long_sequence(1);
                        SELECT * FROM t;
                        SELECT * FROM t;
                        """, callback.preCompileLog);
                Assert.assertEquals(4, compiler.generationCount);
            }
        });
    }

    @Test
    public void testCompileBatchRetriesStaleTableFromStatementStart() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (42)");
            final ObjList<String> results = new ObjList<>();
            try (
                    StaleOnceContext context = new StaleOnceContext();
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                compiler.compileBatch("SELECT 1 a; SELECT * FROM t", context, new BatchCallback() {
                    @Override
                    public void postCompile(SqlCompiler compiler, CompiledQuery cq, CharSequence queryText) throws Exception {
                        final StringSink rows = new StringSink();
                        rows.put(queryText).put(" -> ");
                        try (
                                RecordCursorFactory factory = cq.getRecordCursorFactory();
                                RecordCursor cursor = factory.getCursor(context)
                        ) {
                            final RecordMetadata metadata = factory.getMetadata();
                            CursorPrinter.println(metadata, rows);
                            final Record record = cursor.getRecord();
                            while (cursor.hasNext()) {
                                TestUtils.println(record, metadata, rows);
                            }
                        }
                        results.add(rows.toString());
                    }

                    @Override
                    public boolean preCompile(SqlCompiler compiler, CharSequence sqlText) {
                        return true;
                    }
                });
                Assert.assertTrue("must inject a stale table reference while binding", context.hasInjected);
            }
            Assert.assertEquals(2, results.size());
            TestUtils.assertEquals("SELECT 1 a; -> a\n1\n", results.getQuick(0));
            TestUtils.assertEquals("SELECT * FROM t -> x\n42\n", results.getQuick(1));
        });
    }

    @Test
    public void testCompileBeginTransaction() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(BEGIN, compiler.compile("BEGIN TRANSACTION", sqlExecutionContext).getType());
            }
        });
    }

    // close command is a no-op in qdb
    @Test
    public void testCompileCloseDoesNothing() throws Exception {
        String query = "CLOSE ALL;";
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(SET, compiler.compile(query, sqlExecutionContext).getType());
            }
        });
    }

    @Test
    public void testCompileCommitTransaction() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(COMMIT, compiler.compile("COMMIT TRANSACTION", sqlExecutionContext).getType());
            }
        });
    }

    // reset command is a no-op in qdb
    @Test
    public void testCompileResetDoesNothing() throws Exception {
        String query = "RESET ALL;";
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(SET, compiler.compile(query, sqlExecutionContext).getType());
            }
        });
    }

    @Test
    public void testCompileRollbackTransaction() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(ROLLBACK, compiler.compile("ROLLBACK TRANSACTION", sqlExecutionContext).getType());
            }
        });
    }

    @Test
    public void testCompileSet() throws Exception {
        String query = "SET x = y";
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(SET, compiler.compile(query, sqlExecutionContext).getType());
            }
        });
    }

    @Test
    public void testCompileSetDanglingComma() throws Exception {
        assertQuery("SET x = y,")
                .fails(10, "value expected");
    }

    @Test
    public void testCompileSetMissingName() throws Exception {
        assertQuery("SET")
                .fails(3, "parameter name expected");
    }

    @Test
    public void testCompileSetMissingNameSemicolon() throws Exception {
        assertQuery("SET;")
                .fails(3, "parameter name expected");
    }

    @Test
    public void testCompileSetMissingOperator() throws Exception {
        assertQuery("SET x")
                .fails(5, "'=' or 'TO' expected");
    }

    @Test
    public void testCompileSetMissingValue() throws Exception {
        assertQuery("SET x =")
                .fails(7, "value expected");
    }

    @Test
    public void testCompileSetMultipleValues() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(SET, compiler.compile("SET x TO y, z", sqlExecutionContext).getType());
            }
        });
    }

    @Test
    public void testCompileSetNonStandardForm() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(SET, compiler.compile("SET x GARBAGE y", sqlExecutionContext).getType());
            }
        });
    }

    @Test
    public void testCompileSetQuotedValue() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(SET, compiler.compile("SET x = 'quoted'", sqlExecutionContext).getType());
            }
        });
    }

    @Test
    public void testCompileSetTimeZone() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(SET, compiler.compile("SET TIME ZONE 'UTC'", sqlExecutionContext).getType());
            }
        });
    }

    @Test
    public void testCompileSetWithLocal() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(SET, compiler.compile("SET LOCAL x = y", sqlExecutionContext).getType());
            }
        });
    }

    @Test
    public void testCompileSetWithSession() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(SET, compiler.compile("SET SESSION x = y", sqlExecutionContext).getType());
            }
        });
    }

    @Test
    public void testCompileSetWithTo() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(SET, compiler.compile("SET x TO y", sqlExecutionContext).getType());
            }
        });
    }

    @Test
    public void testCompileStatementsBatch() throws Exception {
        String query = "SELECT pg_advisory_unlock_all(); CLOSE ALL;";
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.compileBatch(query, sqlExecutionContext, null);
            }
        });
    }

    // unlisten command is a no-op in qdb (it's a pg-specific notification mechanism)
    @Test
    public void testCompileUnlistenDoesNothing() throws Exception {
        String query = "UNLISTEN *;";
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertEquals(SET, compiler.compile(query, sqlExecutionContext).getType());
            }
        });
    }

    @Test
    public void testConvertPartitionParquetExpected() throws Exception {
        final String ddl = "create table x as (select x l," +
                " timestamp_sequence(400000000000, 500000000) ts" +
                " from long_sequence(5)) timestamp(ts) partition by DAY";

        assertQuery("alter table x convert partition to list '1970-01-01' to '1970-01-02'")
                .ddl(ddl)
                .fails(35, "'parquet' or 'native' expected");
    }

    @Test
    public void testConvertPartitionPartitionExpected() throws Exception {
        final String ddl = "create table x as (select x l," +
                " timestamp_sequence(400000000000, 500000000) ts" +
                " from long_sequence(5)) timestamp(ts) partition by DAY";

        assertQuery("alter table x convert to parquet list '1970-01-01' to '1970-01-02'")
                .ddl(ddl)
                .fails(22, "'partition' expected");
    }

    @Test
    public void testConvertPartitionToExpected() throws Exception {
        final String ddl = "create table x as (select x l," +
                " timestamp_sequence(400000000000, 500000000) ts" +
                " from long_sequence(5)) timestamp(ts) partition by DAY";

        assertQuery("alter table x convert partition list '1970-01-01' to '1970-01-02'")
                .ddl(ddl)
                .fails(32, "'to' expected");
    }

    @Test
    public void testCreateAsSelect() throws Exception {
        String expectedData = """
                a1\ta\tb\tc\td\te\tf\tf1\tg\th\ti\tj\tj1\tk\tl\tm
                1569490116\tnull\tfalse\t\tnull\t0.7611029\t428\t-1593\t2015-04-04T16:34:47.226Z\t\t\t185\t7039584373105579285\t1970-01-01T00:00:00.000000Z\t4\t00000000 af 19 c4 95 94 36 53 49 b4 59 7e
                1253890363\t10\tfalse\tXYS\t0.1911234617573182\t0.5793466\t881\t-1379\t\t2015-03-04T23:08:35.722465Z\tHYRX\t188\t-4986232506486815364\t1970-01-01T00:16:40.000000Z\t50\t00000000 42 fc 31 79 5f 8b 81 2b 93 4d 1a 8e 78 b5
                -1819240775\t27\ttrue\tGOO\t0.04142812470232493\t0.92050034\t97\t-9039\t2015-08-25T03:15:07.653Z\t2015-12-06T09:41:30.297134Z\tHYRX\t109\t571924429013198086\t1970-01-01T00:33:20.000000Z\t21\t
                -1201923128\t18\ttrue\tUVS\t0.7588175403454873\t0.57789475\t480\t-4379\t2015-12-16T09:15:02.086Z\t2015-05-31T18:12:45.686366Z\tCPSW\tnull\t-6161552193869048721\t1970-01-01T00:50:00.000000Z\t27\t00000000 28 c7 84 47 dc d2 85 7f a5 b8 7b 4a 9d 46
                865832060\tnull\ttrue\t\t0.14830552335848957\t0.9441659\t95\t2508\t\t2015-10-20T09:33:20.502524Z\t\tnull\t-3289070757475856942\t1970-01-01T01:06:40.000000Z\t40\t00000000 f2 3c ed 39 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69
                00000010 38 e1
                1100812407\t22\tfalse\tOVL\tnull\t0.7632615\t698\t-17778\t2015-09-13T09:55:17.815Z\t\tCPSW\t182\t-8757007522346766135\t1970-01-01T01:23:20.000000Z\t23\t
                1677463366\t18\tfalse\tMNZ\t0.33747075654972813\t0.117853105\t533\t18904\t2015-05-13T23:13:05.262Z\t2015-05-10T00:20:17.926993Z\t\t175\t6351664568801157821\t1970-01-01T01:40:00.000000Z\t29\t00000000 5d d0 eb 67 44 a7 6a 71 34 e0 b0 e9 98 f7 67 62
                00000010 28 60
                39497392\t4\tfalse\tUOH\t0.029227696942726644\t0.17180288\t652\t14242\t\t2015-05-24T22:09:55.175991Z\tVTJW\t141\t3527911398466283309\t1970-01-01T01:56:40.000000Z\t9\t00000000 d9 6f 04 ab 27 47 8f 23 3f ae 7c 9f 77 04 e9 0c
                00000010 ea 4e ea 8b
                1545963509\t10\tfalse\tNWI\t0.11371841836123953\t0.062027454\t356\t-29980\t2015-09-12T14:33:11.105Z\t2015-08-06T04:51:01.526782Z\t\t168\t6380499796471875623\t1970-01-01T02:13:20.000000Z\t13\t00000000 54 52 d0 29 26 c5 aa da 18 ce 5f b2 8b 5c 54 90
                53462821\t4\tfalse\tGOO\t0.05514933756198426\t0.11951214\t115\t-6087\t2015-08-09T19:28:14.249Z\t2015-09-20T01:50:37.694867Z\tCPSW\t145\t-7212878484370155026\t1970-01-01T02:30:00.000000Z\t46\t
                -2139296159\t30\tfalse\t\t0.18586435581637295\t0.5637742\t299\t21020\t2015-12-30T22:10:50.759Z\t2015-01-19T15:54:44.696040Z\tHYRX\t105\t-3463832009795858033\t1970-01-01T02:46:40.000000Z\t38\t00000000 b8 07 b1 32 57 ff 9a ef 88 cb 4b
                -406528351\t21\tfalse\tNLE\tnull\tnull\t968\t21057\t2015-10-17T07:20:26.881Z\t2015-06-02T13:00:45.180827Z\tPEHN\t102\t5360746485515325739\t1970-01-01T03:03:20.000000Z\t43\t
                415709351\t17\tfalse\tGQZ\t0.49199001716312474\t0.6292086\t581\t18605\t2015-03-04T06:48:42.194Z\t2015-08-14T15:51:23.307152Z\tHYRX\t185\t-5611837907908424613\t1970-01-01T03:20:00.000000Z\t19\t00000000 20 e2 37 f2 64 43 84 55 a0 dd 44 11 e2 a3 24 4e
                00000010 44 a8 0d fe
                -1387693529\t19\ttrue\tMCG\t0.848083900630095\t0.4698648\t119\t24206\t2015-03-01T23:54:10.204Z\t2015-10-01T12:02:08.698373Z\t\t175\t3669882909701240516\t1970-01-01T03:36:40.000000Z\t12\t00000000 8f bb 2a 4b af 8f 89 df 35 8f da fe 33 98 80 85
                00000010 20 53 3b 51
                346891421\t21\tfalse\t\t0.933609514582851\t0.6379992\t405\t15084\t2015-10-12T05:36:54.066Z\t2015-11-16T05:48:57.958190Z\tPEHN\t196\t-9200716729349404576\t1970-01-01T03:53:20.000000Z\t43\t
                263487884\t27\ttrue\tHZQ\t0.7039785408034679\t0.84612113\t834\t31562\t2015-08-04T00:55:25.323Z\t2015-07-25T18:26:42.499255Z\tHYRX\t128\t8196544381931602027\t1970-01-01T04:10:00.000000Z\t15\t00000000 71 76 bc 45 24 cd 13 00 7c fb 01 19 ca f2
                -1034870849\t9\tfalse\tLSV\t0.6506604601705693\t0.7020445\t110\t-838\t2015-08-17T23:50:39.534Z\t2015-03-17T03:23:26.126568Z\tHYRX\tnull\t-6929866925584807039\t1970-01-01T04:26:40.000000Z\t4\t00000000 4b fb 2d 16 f3 89 a3 83 64 de
                1848218326\t26\ttrue\tSUW\t0.8034049105590781\t0.044039965\t854\t-3502\t2015-04-04T20:55:02.116Z\t2015-11-23T07:46:10.570856Z\t\t145\t4290477379978201771\t1970-01-01T04:43:20.000000Z\t35\t00000000 6d 54 75 10 b3 4c 0e 8f f1 0c c5 60 b7 d1 5a
                -1496904948\t5\ttrue\tDBZ\t0.2862717364877081\tnull\t764\t5698\t2015-02-06T02:49:54.147Z\t\t\tnull\t-3058745577013275321\t1970-01-01T05:00:00.000000Z\t19\t00000000 d4 ab be 30 fa 8d ac 3d 98 a0 ad 9a 5d
                856634079\t20\ttrue\tRJU\t0.10820602386069589\t0.45646673\t669\t13505\t2015-11-14T15:19:19.390Z\t\tVTJW\t134\t-3700177025310488849\t1970-01-01T05:16:40.000000Z\t3\t00000000 f8 a1 46 87 28 92 a3 9b e3 cb c2 64 8a b0 35 d8
                00000010 ab 3f a1 f5
                """;

        String expectedMeta = "{\"columnCount\":16,\"columns\":[{\"index\":0,\"name\":\"a1\",\"type\":\"INT\"},{\"index\":1,\"name\":\"a\",\"type\":\"INT\"},{\"index\":2,\"name\":\"b\",\"type\":\"BOOLEAN\"},{\"index\":3,\"name\":\"c\",\"type\":\"STRING\"},{\"index\":4,\"name\":\"d\",\"type\":\"DOUBLE\"},{\"index\":5,\"name\":\"e\",\"type\":\"FLOAT\"},{\"index\":6,\"name\":\"f\",\"type\":\"SHORT\"},{\"index\":7,\"name\":\"f1\",\"type\":\"SHORT\"},{\"index\":8,\"name\":\"g\",\"type\":\"DATE\"},{\"index\":9,\"name\":\"h\",\"type\":\"TIMESTAMP\"},{\"index\":10,\"name\":\"i\",\"type\":\"SYMBOL\"},{\"index\":11,\"name\":\"j\",\"type\":\"LONG\"},{\"index\":12,\"name\":\"j1\",\"type\":\"LONG\"},{\"index\":13,\"name\":\"k\",\"type\":\"TIMESTAMP\"},{\"index\":14,\"name\":\"l\",\"type\":\"BYTE\"},{\"index\":15,\"name\":\"m\",\"type\":\"BINARY\"}],\"timestampIndex\":13}";

        assertCast(
                expectedData,
                expectedMeta,
                "create table y as (" +
                        "select" +
                        " rnd_int() a1," +
                        " rnd_int(0, 30, 2) a," +
                        " rnd_boolean() b," +
                        " rnd_str(3,3,2) c," +
                        " rnd_double(2) d," +
                        " rnd_float(2) e," +
                        " rnd_short(10,1024) f," +
                        " rnd_short() f1," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                        " rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2) h," +
                        " rnd_symbol(4,4,4,2) i," +
                        " rnd_long(100,200,2) j," +
                        " rnd_long() j1," +
                        " timestamp_sequence(0, 1000000000) k," +
                        " rnd_byte(2,50) l," +
                        " rnd_bin(10, 20, 2) m" +
                        " from long_sequence(20)" +
                        ")  timestamp(k) partition by DAY"
        );
    }

    @Test
    public void testCreateAsSelectCastSymbol() throws Exception {
        final String expectedData = """
                a
                CPSW
                HYRX
                
                VTJW
                PEHN
                
                VTJW
                
                CPSW
                
                PEHN
                CPSW
                VTJW
                
                
                CPSW
                
                
                
                PEHN
                """;

        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"STRING\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select rnd_symbol(4,4,4,2) a from long_sequence(20)" +
                "), cast(a as STRING)";

        assertCast(expectedData, expectedMeta, sql);
    }

    @Test
    public void testCreateAsSelectCharToGeoHash() throws Exception {
        assertQuery("select geohash from geohash")
                .ddl("create table geohash (geohash geohash(1c))")
                .expectSize()
                .mutateWith("insert into geohash " +
                        "select cast(rnd_str('q','u','e') as char) from long_sequence(10)")
                .returns("geohash\n", """
                        geohash
                        q
                        q
                        u
                        e
                        e
                        e
                        e
                        u
                        q
                        u
                        """);
    }

    @Test
    public void testCreateAsSelectCharToGeoShort() throws Exception {
        assertQuery("insert into geohash " +
                "select cast(rnd_str('q','u','e','o','l') as char) from long_sequence(10)")
                .ddl("create table geohash (geohash geohash(2c))")
                .fails(27, "inconvertible types: CHAR -> GEOHASH(2c) [from=cast, to=geohash]");
    }

    @Test
    public void testCreateAsSelectCharToGeoWiderByte() throws Exception {
        assertQuery("insert into geohash " +
                "select cast(rnd_str('q','u','e','o','l') as char) from long_sequence(10)")
                .ddl("create table geohash (geohash geohash(6b))")
                .fails(27, "inconvertible types: CHAR -> GEOHASH(6b) [from=cast, to=geohash]");
    }

    @Test
    public void testCreateAsSelectCharToNarrowGeoByte() throws Exception {
        assertQuery("select geohash from geohash")
                .ddl("create table geohash (geohash geohash(4b))")
                .expectSize()
                .mutateWith("insert into geohash " +
                        "select cast(rnd_str('q','u','e') as char) from long_sequence(10)")
                .returns("geohash\n", """
                        geohash
                        1011
                        1011
                        1101
                        0110
                        0110
                        0110
                        0110
                        1101
                        1011
                        1101
                        """);
    }

    @Test
    public void testCreateAsSelectConstantColumnRename() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertCreateTableAsSelect(
                        null,
                        "create table Y as (select * from X) timestamp(t)",
                        new Fiddler() {
                            int state = 0;

                            @Override
                            public boolean isHappy() {
                                return state > 1;
                            }

                            @Override
                            public void run(CairoEngine engine) {
                                if (state++ > 0) {
                                    // remove column from table X
                                    try (TableWriter writer = getWriter("X")) {
                                        if (state == 2) {
                                            writer.removeColumn("b");
                                        } else {
                                            writer.removeColumn("b" + (state - 1));
                                        }
                                        writer.addColumn("b" + state, ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                                    }
                                }
                            }
                        }
                );
                Assert.fail();
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "too many cached query plan cannot be used because table schema has changed");
            }
        });
    }

    @Test
    public void testCompileClearsAlterBuilderStateBeforeRetry() throws Exception {
        // ALTER TABLE ... ALTER COLUMN ... TYPE populates alterOperationBuilder before rejectColumnTypeChange()
        // opens a reader. If the table is replaced before that reader opens, compileInner() must clear
        // alterOperationBuilder before retrying so the executed AlterOperation carries a single column change
        // and applies cleanly without suspending the WAL table.
        assertMemoryLeak(() -> {
            final String createSql = "CREATE TABLE t (x INT, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL";
            execute(createSql);
            execute("INSERT INTO t VALUES (1, 'a', 0)");
            drainWalQueue();

            final AtomicBoolean isReplaced = new AtomicBoolean();
            final AtomicInteger staleCount = new AtomicInteger();
            try (
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                        @Override
                        public TableReader getReader(TableToken tableToken) {
                            if (Chars.equals(tableToken.getTableName(), "t") && isReplaced.compareAndSet(false, true)) {
                                replaceTable(createSql);
                                try {
                                    execute("INSERT INTO t VALUES (1, 'a', 0)");
                                } catch (SqlException e) {
                                    throw new AssertionError(e);
                                }
                                drainWalQueue();
                                try {
                                    return super.getReader(tableToken);
                                } catch (TableReferenceOutOfDateException e) {
                                    staleCount.incrementAndGet();
                                    throw e;
                                }
                            }
                            return super.getReader(tableToken);
                        }
                    };
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                context.with(sqlExecutionContext.getSecurityContext());
                final CompiledQuery cq = compiler.compile("ALTER TABLE t ALTER COLUMN x TYPE LONG", context);
                try {
                    Assert.assertEquals(CompiledQuery.ALTER, cq.getType());
                    try (OperationFuture future = cq.execute(context, null, true)) {
                        future.await();
                    }
                } finally {
                    freeCompiled(cq);
                }
            }
            drainWalQueue();

            Assert.assertEquals(1, staleCount.get());
            final TableToken token = engine.verifyTableName("t");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            try (TableMetadata metadata = engine.getTableMetadata(token)) {
                Assert.assertEquals(ColumnType.LONG, metadata.getColumnType("x"));
            }
            assertQuery("SELECT x, s, ts FROM t")
                    .timestamp("ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ts\tts
                            1\ta\t1970-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCompileRejectExpiryOnEntryRetryPolicy() throws Exception {
        // When a caller enters compile() in REJECT row-expiry mode, compileInner() still retries a regular
        // TableReferenceOutOfDateException (such as a table replace), but lets ExpiryPolicyVersionChangedException
        // escape on the first attempt so the caller can re-read the policy.
        assertMemoryLeak(() -> {
            final String createSql = "CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL";
            execute(createSql);
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, count() AS cnt FROM t SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();

            // Case 1: regular TableReferenceOutOfDateException still retries even under REJECT on entry.
            final AtomicInteger replaceAccesses = new AtomicInteger();
            try (
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                        @Override
                        public TableRecordMetadata getMetadataForWrite(TableToken tableToken, long desiredVersion) {
                            if (Chars.equals(tableToken.getTableName(), "t") && replaceAccesses.getAndIncrement() == 0) {
                                replaceTable(createSql);
                            }
                            return super.getMetadataForWrite(tableToken, desiredVersion);
                        }
                    };
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                context.with(sqlExecutionContext.getSecurityContext());
                context.setExpiryReadPolicy(ExpiryReadPolicy.REJECT, "probe_mv");
                final CompiledQuery cq = compiler.compile("ALTER TABLE t ADD COLUMN y INT", context);
                freeCompiled(cq);
            }
            Assert.assertEquals(2, replaceAccesses.get());

            // Case 2: ExpiryPolicyVersionChangedException escapes without retry under REJECT on entry.
            final TableToken mvToken = engine.verifyTableName("mv");
            final AtomicInteger expiryCompiles = new AtomicInteger();
            final long errorsBefore = engine.getMetrics().healthMetrics().queryErrorCounter();
            engine.getMetadataCache().markExpiryPolicyPossible(mvToken.getTableId());
            try (
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                        @Override
                        public TableToken getTableTokenIfExists(CharSequence tableName) {
                            if (Chars.equals(tableName, "mv")) {
                                expiryCompiles.incrementAndGet();
                            }
                            return super.getTableTokenIfExists(tableName);
                        }
                    };
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                context.with(sqlExecutionContext.getSecurityContext());
                context.setExpiryReadPolicy(ExpiryReadPolicy.REJECT, "probe_mv");
                try {
                    freeCompiled(compiler.compile("SELECT * FROM mv", context));
                    Assert.fail("expected ExpiryPolicyVersionChangedException");
                } catch (ExpiryPolicyVersionChangedException expected) {
                    Assert.assertEquals(1, expiryCompiles.get());
                    Assert.assertEquals(errorsBefore + 1, engine.getMetrics().healthMetrics().queryErrorCounter());
                }
            } finally {
                engine.getMetadataCache().cancelExpiryPolicyUpdate(mvToken.getTableId());
            }
        });
    }

    @Test
    public void testCompileRetriesStatementWhenItsTableIsReplaced() throws Exception {
        // The table is dropped and created again right after each statement resolved it: compile() and compileBatch()
        // resolve it again, and never throw TableReferenceOutOfDateException.
        assertMemoryLeak(() -> {
            final String[] statements = {
                    "ALTER TABLE t ADD COLUMN y INT",
                    "ALTER TABLE t DROP COLUMN x",
                    "ALTER TABLE t RENAME COLUMN x TO z",
                    "ALTER TABLE t ALTER COLUMN x TYPE LONG",
                    "ALTER TABLE t ALTER COLUMN s ADD INDEX",
                    "ALTER TABLE t DROP PARTITION LIST '2020-01-01'",
                    "ALTER TABLE t SET PARAM maxUncommittedRows = 10",
                    "ALTER TABLE t SET TTL 1 DAY",
                    "TRUNCATE TABLE t",
                    "VACUUM TABLE t",
                    "INSERT INTO t VALUES (1, 'a', 0)",
                    "INSERT INTO t SELECT * FROM t",
                    "UPDATE t SET x = 1",
                    "SELECT * FROM t",
                    "EXPLAIN SELECT * FROM t",
            };
            final StringSink failures = new StringSink();
            for (String statement : statements) {
                final boolean isTruncate = statement.startsWith("TRUNCATE");
                final boolean isReadHook = statement.startsWith("VACUUM")
                        || statement.startsWith("SELECT")
                        || statement.startsWith("EXPLAIN");
                final boolean isWriteHook = !isTruncate && !isReadHook;
                for (int i = 0; i < 4; i++) {
                    final boolean isBatch = (i & 1) == 1;
                    final String wal = i < 2 ? " WAL" : " BYPASS WAL";
                    final String createSql = "CREATE TABLE t (x INT, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY" + wal;
                    execute(createSql);
                    final TableToken initialToken = engine.verifyTableName("t");
                    final AtomicBoolean isReplaced = new AtomicBoolean();
                    final AtomicInteger accessCount = new AtomicInteger();
                    final AtomicInteger staleCount = new AtomicInteger();
                    final long errorsBefore = engine.getMetrics().healthMetrics().queryErrorCounter();
                    try (
                            SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                                @Override
                                public TableRecordMetadata getMetadataForWrite(TableToken tableToken, long desiredVersion) {
                                    if (isWriteHook && Chars.equals(tableToken.getTableName(), "t")) {
                                        accessCount.incrementAndGet();
                                        if (isReplaced.compareAndSet(false, true)) {
                                            replaceTable(createSql);
                                            try {
                                                return super.getMetadataForWrite(tableToken, desiredVersion);
                                            } catch (TableReferenceOutOfDateException e) {
                                                staleCount.incrementAndGet();
                                                throw e;
                                            }
                                        }
                                    }
                                    return super.getMetadataForWrite(tableToken, desiredVersion);
                                }

                                @Override
                                public TableReader getReader(TableToken tableToken) {
                                    if (isReadHook && Chars.equals(tableToken.getTableName(), "t")) {
                                        accessCount.incrementAndGet();
                                        if (isReplaced.compareAndSet(false, true)) {
                                            replaceTable(createSql);
                                            try {
                                                return super.getReader(tableToken);
                                            } catch (TableReferenceOutOfDateException e) {
                                                staleCount.incrementAndGet();
                                                throw e;
                                            }
                                        }
                                    }
                                    return super.getReader(tableToken);
                                }

                                @Override
                                public TableReader getReader(TableToken tableToken, long version) {
                                    if (isReadHook && Chars.equals(tableToken.getTableName(), "t")) {
                                        accessCount.incrementAndGet();
                                        if (isReplaced.compareAndSet(false, true)) {
                                            replaceTable(createSql);
                                            try {
                                                return super.getReader(tableToken, version);
                                            } catch (TableReferenceOutOfDateException e) {
                                                staleCount.incrementAndGet();
                                                throw e;
                                            }
                                        }
                                    }
                                    return super.getReader(tableToken, version);
                                }

                                @Override
                                public TableToken getTableTokenIfExists(CharSequence tableName) {
                                    final TableToken token = super.getTableTokenIfExists(tableName);
                                    if (isTruncate && token != null && Chars.equals(tableName, "t")) {
                                        accessCount.incrementAndGet();
                                        if (isReplaced.compareAndSet(false, true)) {
                                            replaceTable(createSql);
                                        }
                                    }
                                    return token;
                                }
                            };
                            SqlCompiler compiler = engine.getSqlCompiler()
                    ) {
                        context.with(sqlExecutionContext.getSecurityContext());
                        if (isBatch) {
                            final AtomicInteger batchCount = new AtomicInteger();
                            compiler.compileBatch("SELECT 1; " + statement + ";", context, new BatchCallback() {
                                @Override
                                public void postCompile(SqlCompiler compiler, CompiledQuery cq, CharSequence text) throws SqlException {
                                    if (batchCount.getAndIncrement() == 0) {
                                        Assert.assertEquals(CompiledQuery.SELECT, cq.getType());
                                        freeCompiled(cq);
                                    } else {
                                        verifyAndFreeCompiled(cq, engine.verifyTableName("t"), sqlExecutionContext);
                                    }
                                }

                                @Override
                                public boolean preCompile(SqlCompiler compiler, CharSequence sqlText) {
                                    return true;
                                }
                            });
                            Assert.assertEquals(statement, 2, batchCount.get());
                        } else {
                            verifyAndFreeCompiled(compiler.compile(statement + ";", context), engine.verifyTableName("t"), sqlExecutionContext);
                        }
                        Assert.assertTrue(statement, isReplaced.get());
                        Assert.assertNotEquals(statement, initialToken, engine.verifyTableName("t"));
                        Assert.assertTrue(statement, accessCount.get() >= 2);
                        Assert.assertEquals(statement, errorsBefore, engine.getMetrics().healthMetrics().queryErrorCounter());
                        if (!isTruncate) {
                            Assert.assertEquals(statement, 1, staleCount.get());
                        }
                    } catch (TableReferenceOutOfDateException | SqlException | CairoException e) {
                        failures.put('\n').put(statement).put(isBatch ? " [batch," : " [single,").put(wal).put("]: ")
                                .put(e.getClass().getSimpleName()).put(": ").put(((FlyweightMessageContainer) e).getFlyweightMessage());
                    }
                    execute("DROP TABLE t");
                }
            }
            TestUtils.assertEquals("", failures);
        });
    }

    @Test
    public void testCompileSkipsRetryDuringWalApplication() throws Exception {
        // WAL apply maps a stale statement to the table's new token before compiling again, so compile() lets
        // TableReferenceOutOfDateException escape on the first attempt without retrying.
        assertMemoryLeak(() -> {
            final String createSql = "CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL";
            execute(createSql);
            final AtomicInteger accessCount = new AtomicInteger();
            final long errorsBefore = engine.getMetrics().healthMetrics().queryErrorCounter();
            try (
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                        @Override
                        public TableRecordMetadata getMetadataForWrite(TableToken tableToken, long desiredVersion) {
                            if (Chars.equals(tableToken.getTableName(), "t") && accessCount.getAndIncrement() == 0) {
                                replaceTable(createSql);
                            }
                            return super.getMetadataForWrite(tableToken, desiredVersion);
                        }

                        @Override
                        public boolean isWalApplication() {
                            return true;
                        }
                    };
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                context.with(sqlExecutionContext.getSecurityContext());
                try {
                    freeCompiled(compiler.compile("ALTER TABLE t ADD COLUMN y INT", context));
                    Assert.fail();
                } catch (TableReferenceOutOfDateException expected) {
                    Assert.assertEquals(1, accessCount.get());
                    Assert.assertEquals(errorsBefore + 1, engine.getMetrics().healthMetrics().queryErrorCounter());
                }
            }
        });
    }

    @Test
    public void testCreateAsSelectGeoHashBitsLiteralTooManyBits() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select geohash from geohash")
                    .ddl("create table geohash (geohash geohash(6b))")
                    .expectSize()
                    .noLeakCheck()
                    .returns("geohash\n");
            try {
                execute("insert into geohash values(##1000111000111000111000111000111000111000111000110000110100101)");
                Assert.fail();
            } catch (SqlException e) {
                Assert.assertEquals(27, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid constant: ##1000111000111000111000111000111000111000111000110000110100101");
            }
        });
    }

    @Test
    public void testCreateAsSelectGeoHashBitsLiteralTooManyChars() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select geohash from geohash")
                    .ddl("create table geohash (geohash geohash(6b))")
                    .expectSize()
                    .noLeakCheck()
                    .returns("geohash\n");
            try {
                execute("insert into geohash values(##sp052w92p1p82)");
                Assert.fail();
            } catch (SqlException e) {
                Assert.assertEquals(27, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid constant: ##sp052w92p1p8");
            }
        });
    }

    @Test
    public void testCreateAsSelectGeoHashCharsPrecision() throws Exception {
        final String expected = """
                a\tb
                9v1\t46s
                jnw\tzfu
                hp4\twh4
                s2z\t1cj
                mmt\t71f
                fsn\tq4s
                uzr\tjj5
                ksu\tbuy
                """;

        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    " select" +
                    " rnd_geohash(15) a," +
                    " rnd_geohash(15) b" +
                    " from long_sequence(8)" +
                    ")");
            assertQuery("x")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns(expected);
        });
    }

    @Test
    public void testCreateAsSelectGeoHashByteSizedStorage5() throws Exception {
        assertQuery("select geohash from geohash")
                .ddl("create table geohash (geohash geohash(1c))")
                .expectSize()
                .mutateWith("insert into geohash " +
                        "select rnd_str('q','u','e') from long_sequence(10)")
                .returns("geohash\n", """
                        geohash
                        q
                        q
                        u
                        e
                        e
                        e
                        e
                        u
                        q
                        u
                        """);
    }

    @Test
    public void testCreateAsSelectGeoHashCharsLiteralNotChars() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select geohash from geohash")
                    .ddl("create table geohash (geohash geohash(5b))")
                    .expectSize()
                    .noLeakCheck()
                    .returns("geohash\n");
            try {
                execute("insert into geohash values(#sp@in)");
                Assert.fail();
            } catch (SqlException e) {
                Assert.assertEquals(27, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid constant: #sp@in");
            }
        });
    }

    @Test
    public void testCreateAsSelectGeoHashCharsLiteralTooFewChars() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select geohash from geohash")
                    .ddl("create table geohash (geohash geohash(11b))")
                    .expectSize()
                    .noLeakCheck()
                    .returns("geohash\n");
            try {
                execute("insert into geohash values(#sp)");
                Assert.fail();
            } catch (SqlException e) {
                Assert.assertEquals(27, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible types: GEOHASH(2c) -> GEOHASH(11b) [from=#sp, to=geohash]");
            }
        });
    }

    @Test
    public void testCreateAsSelectGeoHashCharsLiteralTooManyChars() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select geohash from geohash")
                    .ddl("create table geohash (geohash geohash(12c))")
                    .expectSize()
                    .noLeakCheck()
                    .returns("geohash\n");
            try {
                execute("insert into geohash values(#sp052w92p1p8889)");
                Assert.fail();
            } catch (SqlException e) {
                Assert.assertEquals(27, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid constant: #sp052w92p1p8889");
            }
        });
    }

    @Test
    public void testEmptyQuery() throws Exception {
        assertQuery("                        ")
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns("\n");
    }

    @Test
    public void testCreateAsSelectGeoHashBitsLiteralWithoutBits() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("SELECT ##")
                    .noLeakCheck()
                    .fails(7, "invalid constant: ##");
            assertQuery("SELECT ## + 1")
                    .noLeakCheck()
                    .fails(7, "invalid constant: ##");
            assertQuery("SELECT 1 FROM long_sequence(1) WHERE ## = ##1")
                    .noLeakCheck()
                    .fails(37, "invalid constant: ##");
            assertQuery("SELECT #")
                    .noLeakCheck()
                    .fails(7, "invalid constant: #");
        });
    }

    @Test
    public void testCreateAsSelectGeoHashCharsLiteralWithWrongBits() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select #sp052w92p1p87")
                    .noLeakCheck()
                    .fails(7, "invalid constant: #sp052w92p1p87");
            assertQuery("select #sp052w92p1p8/")
                    .noLeakCheck()
                    .fails(20, "missing bits size for GEOHASH constant");
            assertQuery("select #sp052w92p1p8/ R")
                    .noLeakCheck()
                    .fails(22, "missing bits size for GEOHASH constant");
            assertQuery("select #sp052w92p1p8/0R")
                    .noLeakCheck()
                    .fails(21, "missing bits size for GEOHASH constant");
            assertQuery("select #sp052w92p1p8/t")
                    .noLeakCheck()
                    .fails(21, "missing bits size for GEOHASH constant");
            assertQuery("select #sp052w92p1p8/-1")
                    .noLeakCheck()
                    .fails(21, "missing bits size for GEOHASH constant");
            assertQuery("select #sp052w92p1p8/ 61")
                    .noLeakCheck()
                    .fails(7, "invalid bits size for GEOHASH constant");
            assertQuery("select #sp052w92p1p8/ 011")
                    .noLeakCheck()
                    .fails(7, "invalid constant: #sp052w92p1p8/011");
            assertQuery("select #sp052w92p1p8/045")
                    .noLeakCheck()
                    .fails(7, "invalid constant: #sp052w92p1p8/045");
            // lacks precision
            assertQuery("select #sp/15")
                    .noLeakCheck()
                    .fails(7, "invalid constant: #sp/15");
            assertQuery("select #/0")
                    .noLeakCheck()
                    .fails(7, "invalid bits size for GEOHASH constant: #/0");
            assertQuery("select #sp052w92p18/0")
                    .noLeakCheck()
                    .fails(7, "invalid bits size for GEOHASH constant");
        });
    }

    @Test
    public void testEvaluateLargeAddIntExpression() throws Exception {
        assertMemoryLeak(() -> {
            StringSink sink = Misc.getThreadLocalSink();
            sink.put("select ");
            for (int i = 0; i < 100; i++) {
                sink.put("(rnd_uuid4()::int) + ");
            }
            sink.put(" null ");
            String query = sink.toString();

            assertQuery(query)
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            column
                            null
                            """);

            sink.clear();
            sink.put("select ");
            for (int i = 0; i < 100; i++) {
                sink.put("x + ");
            }
            sink.put(" 1 from tab");
            query = sink.toString();

            execute("create table tab as (select 1::int x) ");
            assertQuery(query)
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\n101\n");
        });
    }

    @Test
    public void testCreateAsSelectIOError() throws Exception {
        String sql = "create table y as (" +
                "select rnd_symbol(4,4,4,2) a from long_sequence(10000)" +
                "), cast(a as STRING)";

        final FilesFacade ff = new TestFilesFacadeImpl() {
            int mapCount = 0;

            @Override
            public long getMapPageSize() {
                return getPageSize();
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (mapCount++ == 7) {
                    return -1;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }
        };
        assertException(
                ff,
                sql,
                "could not mmap"
        );
    }

    @Test
    public void testCreateAsSelectIOError2() throws Exception {
        String sql = "create table y as (" +
                "select rnd_symbol(4,4,4,2) a from long_sequence(10000)" +
                "), cast(a as STRING)";

        final FilesFacade ff = new TestFilesFacadeImpl() {
            private long metaFd;
            private int metaMapCount;
            private long txnFd;

            @Override
            public boolean close(long fd) {
                if (fd == metaFd) {
                    metaFd = -1;
                }
                if (fd == txnFd) {
                    txnFd = -1;
                }
                return super.close(fd);
            }

            @Override
            public long getMapPageSize() {
                return getPageSize();
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                // this is very specific failure
                // it fails to open table writer metadata
                // and then fails to close txMem
                if (fd == metaFd) {
                    metaMapCount++;
                    return -1;
                }
                if (metaMapCount > 0 && fd == txnFd) {
                    return -1;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                long fd = super.openRO(name);
                if (Utf8s.endsWithAscii(name, Files.SEPARATOR + TableUtils.META_FILE_NAME)) {
                    metaFd = fd;
                }
                return fd;
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                long fd = super.openRW(name, opts);
                if (Utf8s.endsWithAscii(name, Files.SEPARATOR + TableUtils.TXN_FILE_NAME)) {
                    txnFd = fd;
                }
                return fd;
            }
        };

        assertException(
                ff,
                sql,
                "could not mmap "
        );
    }

    @Test
    public void testCreateAsSelectInVolumeFail() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertQuery("select geohash from geohash")
                        .ddl("create table geohash (geohash geohash(1c)) in volume 'niza'")
                        .expectSize()
                        .noLeakCheck()
                        .mutateWith("insert into geohash " +
                                "select cast(rnd_str('q','u','e') as char) from long_sequence(10)")
                        .returns("geohash\n", """
                                geohash
                                q
                                q
                                u
                                e
                                e
                                e
                                e
                                u
                                q
                                u
                                """);
                Assert.fail();
            } catch (SqlException e) {
                if (Os.isWindows()) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "'in volume' is not supported on Windows");
                    Assert.assertEquals(46, e.getPosition());
                } else {
                    TestUtils.assertContains(e.getFlyweightMessage(), "volume alias is not allowed [alias=niza]");
                    Assert.assertEquals(53, e.getPosition());
                }
            }
        });
    }

    @Test
    public void testCreateAsSelectInVolumeNotAllowedAsItExistsAndCannotSoftLinkAndRemoveDir() throws Exception {
        Assume.assumeFalse(Os.isWindows()); // soft links not supported in windows
        assertMemoryLeak(() -> {
            File volume = temp.newFolder("other_path");
            String volumeAlias = "pera";
            String volumePath = volume.getAbsolutePath();
            String tableName = "geohash";
            String dirName = TableUtils.getTableDir(configuration.mangleTableDirNames(), tableName, 1, false);
            String target = volumePath + Files.SEPARATOR + dirName;
            AbstractCairoTest.ff = new TestFilesFacadeImpl() {
                @Override
                public boolean isDirOrSoftLinkDir(LPSZ path) {
                    if (Utf8s.equalsAscii(target, path)) {
                        return false;
                    }
                    return super.exists(path);
                }

                @Override
                public boolean rmdir(Path name, boolean lazy) {
                    Assert.assertEquals(target + Files.SEPARATOR, name.toString());
                    return false;
                }

                @Override
                public int softLink(LPSZ src, LPSZ softLink) {
                    Assert.assertEquals(target, Misc.getThreadLocalUtf8Sink().put(src).toString());
                    Assert.assertEquals(root + Files.SEPARATOR + dirName, Misc.getThreadLocalUtf8Sink().put(softLink).toString());
                    return -1;
                }
            };
            try {
                configuration.getVolumeDefinitions().of(volumeAlias + "->" + volumePath, path, root);
                assertQuery("select geohash from " + tableName)
                        .ddl("create table " + tableName + " (geohash geohash(1c)) in volume '" + volumeAlias + "'")
                        .expectSize()
                        .mutateWith("insert into " + tableName +
                                " select cast(rnd_str('q','u','e') as char) from long_sequence(10)")
                        .returns("geohash\n", """
                                geohash
                                q
                                q
                                u
                                e
                                e
                                e
                                e
                                u
                                q
                                u
                                """);
                Assert.fail();
            } catch (SqlException e) {
                if (Os.isWindows()) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "'in volume' is not supported on Windows");
                } else {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Could not create table, could not create soft link [src=" + target + ", tableDir=" + dirName + ']');
                }
            } finally {
                File table = new File(target);
                Assert.assertTrue(table.exists());
                Assert.assertTrue(table.isDirectory());
                Assert.assertTrue(FilesFacadeImpl.INSTANCE.rmdir(path.of(target).slash()));
                Assert.assertTrue(volume.delete());
            }
        });
    }

    @Test
    public void testCreateAsSelectInVolumeNotAllowedAsItNoLongerExists0() throws Exception {
        File volume = temp.newFolder("other_folder");
        String volumeAlias = "manzana";
        String volumePath = volume.getAbsolutePath();
        assertMemoryLeak(() -> {
            try {
                configuration.getVolumeDefinitions().of(volumeAlias + "->" + volumePath, path, root);
                Assert.assertTrue(volume.delete());
                assertQuery("select geohash from geohash")
                        .ddl("create table geohash (geohash geohash(1c)) in volume '" + volumeAlias + "'")
                        .expectSize()
                        .mutateWith("insert into geohash " +
                                "select cast(rnd_str('q','u','e') as char) from long_sequence(10)")
                        .returns("geohash\n", """
                                geohash
                                q
                                q
                                u
                                e
                                e
                                e
                                e
                                u
                                q
                                u
                                """);
                Assert.fail();
            } catch (SqlException | CairoException e) {
                if (Os.isWindows()) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "'in volume' is not supported on Windows");
                } else {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid path for volume [alias=" + volumeAlias + ", path=" + volumePath + ']');
                }
            } finally {
                Assert.assertFalse(volume.delete());
            }
        });
    }

    @Test
    public void testCreateAsSelectInvalidTimestamp() throws Exception {
        assertMemoryLeak(() -> assertQuery("create table y as (" +
                "select * from (select rnd_int(0, 30, 2) a from long_sequence(20))" +
                ")  timestamp(a) partition by DAY")
                .noLeakCheck()
                .fails(97, "TIMESTAMP column expected"));
    }

    @Test
    public void testCreateAsSelectRemoveColumn() throws Exception {
        assertMemoryLeak(() -> assertCreateTableAsSelect(
                "{\"columnCount\":2,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"INT\"},{\"index\":1,\"name\":\"t\",\"type\":\"TIMESTAMP\"}],\"timestampIndex\":1}",
                "create table Y as (select * from X) timestamp(t)",
                new Fiddler() {
                    int state = 0;

                    @Override
                    public boolean isHappy() {
                        return state > 1;
                    }

                    @Override
                    public void run(CairoEngine engine) {
                        if (state++ == 1) {
                            // remove column from table X
                            try (TableWriter writer = getWriter("X")) {
                                writer.removeColumn("b");
                            }
                        }
                    }
                }
        ));
    }

    @Test
    public void testCreateAsSelectRemoveColumnFromCast() throws Exception {
        assertMemoryLeak(() -> {
            // because the column we delete is used in "cast" expression this SQL must fail
            try {
                assertCreateTableAsSelect(
                        "{\"columnCount\":2,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"INT\"},{\"index\":1,\"name\":\"t\",\"type\":\"TIMESTAMP\"}],\"timestampIndex\":1}",
                        "create table Y as (select * from X), cast (b as DOUBLE) timestamp(t)",
                        new Fiddler() {
                            int state = 0;

                            @Override
                            public boolean isHappy() {
                                return state > 1;
                            }

                            @Override
                            public void run(CairoEngine engine) {
                                if (state++ == 1) {
                                    // remove column from table X
                                    try (TableWriter writer = getWriter("X")) {
                                        writer.removeColumn("b");
                                    }
                                }
                            }
                        }
                );
                Assert.fail();
            } catch (SqlException e) {
                Assert.assertEquals(43, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "CAST column doesn't exist [column=b]");
            }
        });
    }

    @Test
    public void testCreateAsSelectReplaceColumn() throws Exception {
        assertMemoryLeak(() -> assertCreateTableAsSelect(
                "{\"columnCount\":3,\"columns\":[{\"index\":0,\"name\":\"b\",\"type\":\"INT\"},{\"index\":1,\"name\":\"t\",\"type\":\"TIMESTAMP\"},{\"index\":2,\"name\":\"c\",\"type\":\"FLOAT\"}],\"timestampIndex\":1}",
                "create table Y as (select * from X) timestamp(t)",
                new Fiddler() {
                    int state = 0;

                    @Override
                    public boolean isHappy() {
                        return state > 1;
                    }

                    @Override
                    public void run(CairoEngine engine) {
                        if (state++ == 1) {
                            // remove column from table X
                            try (TableWriter writer = getWriter("X")) {
                                writer.removeColumn("a");
                                writer.addColumn("c", ColumnType.FLOAT, AllowAllSecurityContext.INSTANCE);
                            }
                        }
                    }
                }
        ));
    }

    @Test
    public void testCreateAsSelectReplaceTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertCreateTableAsSelect(
                        "{\"columnCount\":3,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"INT\"},{\"index\":1,\"name\":\"b\",\"type\":\"INT\"},{\"index\":2,\"name\":\"t\",\"type\":\"FLOAT\"}],\"timestampIndex\":-1}",
                        "create table Y as (select * from X) timestamp(t)",
                        new Fiddler() {
                            int state = 0;

                            @Override
                            public boolean isHappy() {
                                return state > 1;
                            }

                            @Override
                            public void run(CairoEngine engine) {
                                if (state++ == 1) {
                                    // remove column from table X
                                    try (TableWriter writer = getWriter("X")) {
                                        writer.removeColumn("t");
                                        writer.addColumn("t", ColumnType.FLOAT, AllowAllSecurityContext.INSTANCE);
                                    }
                                }
                            }
                        }
                );
                Assert.fail();
            } catch (SqlException e) {
                Assert.assertEquals(46, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "TIMESTAMP column expected");
            }
        });
    }

    @Test
    public void testCreateEmptyTableNoPartition() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "a INT, " +
                            "b BYTE, " +
                            "c SHORT, " +
                            "d LONG, " +
                            "e FLOAT, " +
                            "f DOUBLE, " +
                            "g DATE, " +
                            "h BINARY, " +
                            "t TIMESTAMP, " +
                            "x SYMBOL capacity 16 cache, " +
                            "z STRING, " +
                            "y BOOLEAN) " +
                            "timestamp(t)"
            );

            try (TableReader reader = getReader("x")) {
                sink.clear();
                reader.getMetadata().toJson(sink);
                TestUtils.assertEquals(
                        "{\"columnCount\":12,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"INT\"},{\"index\":1,\"name\":\"b\",\"type\":\"BYTE\"},{\"index\":2,\"name\":\"c\",\"type\":\"SHORT\"},{\"index\":3,\"name\":\"d\",\"type\":\"LONG\"},{\"index\":4,\"name\":\"e\",\"type\":\"FLOAT\"},{\"index\":5,\"name\":\"f\",\"type\":\"DOUBLE\"},{\"index\":6,\"name\":\"g\",\"type\":\"DATE\"},{\"index\":7,\"name\":\"h\",\"type\":\"BINARY\"},{\"index\":8,\"name\":\"t\",\"type\":\"TIMESTAMP\"},{\"index\":9,\"name\":\"x\",\"type\":\"SYMBOL\"},{\"index\":10,\"name\":\"z\",\"type\":\"STRING\"},{\"index\":11,\"name\":\"y\",\"type\":\"BOOLEAN\"}],\"timestampIndex\":8}",
                        sink
                );

                Assert.assertEquals(PartitionBy.NONE, reader.getPartitionedBy());
                Assert.assertEquals(0L, reader.size());

                SymbolMapReader symbolMapReader = reader.getSymbolMapReader(reader.getMetadata().getColumnIndexQuiet("x"));
                Assert.assertNotNull(symbolMapReader);
                Assert.assertEquals(16, symbolMapReader.getSymbolCapacity());
                Assert.assertTrue(symbolMapReader.isCached());
            }
        });
    }

    @Test
    public void testCreateEmptyTableNoTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "a INT, " +
                            "b BYTE, " +
                            "c SHORT, " +
                            "d LONG, " +
                            "e FLOAT, " +
                            "f DOUBLE, " +
                            "g DATE, " +
                            "h BINARY, " +
                            "t TIMESTAMP, " +
                            "x SYMBOL capacity 16 cache, " +
                            "z STRING, " +
                            "y BOOLEAN) "
            );

            try (TableReader reader = getReader("x")) {
                sink.clear();
                reader.getMetadata().toJson(sink);
                TestUtils.assertEquals(
                        "{\"columnCount\":12,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"INT\"},{\"index\":1,\"name\":\"b\",\"type\":\"BYTE\"},{\"index\":2,\"name\":\"c\",\"type\":\"SHORT\"},{\"index\":3,\"name\":\"d\",\"type\":\"LONG\"},{\"index\":4,\"name\":\"e\",\"type\":\"FLOAT\"},{\"index\":5,\"name\":\"f\",\"type\":\"DOUBLE\"},{\"index\":6,\"name\":\"g\",\"type\":\"DATE\"},{\"index\":7,\"name\":\"h\",\"type\":\"BINARY\"},{\"index\":8,\"name\":\"t\",\"type\":\"TIMESTAMP\"},{\"index\":9,\"name\":\"x\",\"type\":\"SYMBOL\"},{\"index\":10,\"name\":\"z\",\"type\":\"STRING\"},{\"index\":11,\"name\":\"y\",\"type\":\"BOOLEAN\"}],\"timestampIndex\":-1}",
                        sink
                );

                Assert.assertEquals(PartitionBy.NONE, reader.getPartitionedBy());
                Assert.assertEquals(0L, reader.size());

                SymbolMapReader symbolMapReader = reader.getSymbolMapReader(reader.getMetadata().getColumnIndexQuiet("x"));
                Assert.assertNotNull(symbolMapReader);
                Assert.assertEquals(16, symbolMapReader.getSymbolCapacity());
                Assert.assertTrue(symbolMapReader.isCached());
            }
        });
    }

    @Test
    public void testCreateEmptyTableSymbolCache() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "a INT, " +
                            "b BYTE, " +
                            "c SHORT, " +
                            "d LONG, " +
                            "e FLOAT, " +
                            "f DOUBLE, " +
                            "g DATE, " +
                            "h BINARY, " +
                            "t TIMESTAMP, " +
                            "x SYMBOL capacity 16 cache, " +
                            "z STRING, " +
                            "y BOOLEAN) " +
                            "timestamp(t) " +
                            "partition by MONTH"
            );

            try (TableReader reader = getReader("x")) {
                sink.clear();
                reader.getMetadata().toJson(sink);
                TestUtils.assertEquals(
                        "{\"columnCount\":12,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"INT\"},{\"index\":1,\"name\":\"b\",\"type\":\"BYTE\"},{\"index\":2,\"name\":\"c\",\"type\":\"SHORT\"},{\"index\":3,\"name\":\"d\",\"type\":\"LONG\"},{\"index\":4,\"name\":\"e\",\"type\":\"FLOAT\"},{\"index\":5,\"name\":\"f\",\"type\":\"DOUBLE\"},{\"index\":6,\"name\":\"g\",\"type\":\"DATE\"},{\"index\":7,\"name\":\"h\",\"type\":\"BINARY\"},{\"index\":8,\"name\":\"t\",\"type\":\"TIMESTAMP\"},{\"index\":9,\"name\":\"x\",\"type\":\"SYMBOL\"},{\"index\":10,\"name\":\"z\",\"type\":\"STRING\"},{\"index\":11,\"name\":\"y\",\"type\":\"BOOLEAN\"}],\"timestampIndex\":8}",
                        sink
                );

                Assert.assertEquals(PartitionBy.MONTH, reader.getPartitionedBy());
                Assert.assertEquals(0L, reader.size());

                SymbolMapReader symbolMapReader = reader.getSymbolMapReader(reader.getMetadata().getColumnIndexQuiet("x"));
                Assert.assertNotNull(symbolMapReader);
                Assert.assertEquals(16, symbolMapReader.getSymbolCapacity());
                Assert.assertTrue(symbolMapReader.isCached());
            }
        });
    }

    @Test
    public void testCreateEmptyTableSymbolNoCache() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "a INT, " +
                            "b BYTE, " +
                            "c SHORT, " +
                            "d LONG, " +
                            "e FLOAT, " +
                            "f DOUBLE, " +
                            "g DATE, " +
                            "h BINARY, " +
                            "t TIMESTAMP, " +
                            "x SYMBOL capacity 16 nocache, " +
                            "z STRING, " +
                            "y BOOLEAN) " +
                            "timestamp(t) " +
                            "partition by MONTH"
            );

            try (TableReader reader = getReader("x")) {
                sink.clear();
                reader.getMetadata().toJson(sink);
                TestUtils.assertEquals(
                        "{\"columnCount\":12,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"INT\"},{\"index\":1,\"name\":\"b\",\"type\":\"BYTE\"},{\"index\":2,\"name\":\"c\",\"type\":\"SHORT\"},{\"index\":3,\"name\":\"d\",\"type\":\"LONG\"},{\"index\":4,\"name\":\"e\",\"type\":\"FLOAT\"},{\"index\":5,\"name\":\"f\",\"type\":\"DOUBLE\"},{\"index\":6,\"name\":\"g\",\"type\":\"DATE\"},{\"index\":7,\"name\":\"h\",\"type\":\"BINARY\"},{\"index\":8,\"name\":\"t\",\"type\":\"TIMESTAMP\"},{\"index\":9,\"name\":\"x\",\"type\":\"SYMBOL\"},{\"index\":10,\"name\":\"z\",\"type\":\"STRING\"},{\"index\":11,\"name\":\"y\",\"type\":\"BOOLEAN\"}],\"timestampIndex\":8}",
                        sink
                );

                Assert.assertEquals(PartitionBy.MONTH, reader.getPartitionedBy());
                Assert.assertEquals(0L, reader.size());

                SymbolMapReader symbolMapReader = reader.getSymbolMapReader(reader.getMetadata().getColumnIndexQuiet("x"));
                Assert.assertNotNull(symbolMapReader);
                Assert.assertEquals(16, symbolMapReader.getSymbolCapacity());
                Assert.assertFalse(symbolMapReader.isCached());
            }
        });
    }

    @Test
    public void testCreateEmptyTableWithIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "a INT, " +
                            "b BYTE, " +
                            "c SHORT, " +
                            "d LONG, " +
                            "e FLOAT, " +
                            "f DOUBLE, " +
                            "g DATE, " +
                            "h BINARY, " +
                            "t TIMESTAMP, " +
                            "x SYMBOL capacity 16 cache index capacity 2048, " +
                            "z STRING, " +
                            "y BOOLEAN) " +
                            "timestamp(t) " +
                            "partition by MONTH"
            );

            try (TableReader reader = getReader("x")) {
                sink.clear();
                reader.getMetadata().toJson(sink);
                TestUtils.assertEquals(
                        "{\"columnCount\":12,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"INT\"},{\"index\":1,\"name\":\"b\",\"type\":\"BYTE\"},{\"index\":2,\"name\":\"c\",\"type\":\"SHORT\"},{\"index\":3,\"name\":\"d\",\"type\":\"LONG\"},{\"index\":4,\"name\":\"e\",\"type\":\"FLOAT\"},{\"index\":5,\"name\":\"f\",\"type\":\"DOUBLE\"},{\"index\":6,\"name\":\"g\",\"type\":\"DATE\"},{\"index\":7,\"name\":\"h\",\"type\":\"BINARY\"},{\"index\":8,\"name\":\"t\",\"type\":\"TIMESTAMP\"},{\"index\":9,\"name\":\"x\",\"type\":\"SYMBOL\",\"indexed\":true,\"indexValueBlockCapacity\":2048},{\"index\":10,\"name\":\"z\",\"type\":\"STRING\"},{\"index\":11,\"name\":\"y\",\"type\":\"BOOLEAN\"}],\"timestampIndex\":8}",
                        sink
                );

                Assert.assertEquals(PartitionBy.MONTH, reader.getPartitionedBy());
                Assert.assertEquals(0L, reader.size());

                SymbolMapReader symbolMapReader = reader.getSymbolMapReader(reader.getMetadata().getColumnIndexQuiet("x"));
                Assert.assertNotNull(symbolMapReader);
                Assert.assertEquals(16, symbolMapReader.getSymbolCapacity());
                Assert.assertTrue(symbolMapReader.isCached());
            }
        });
    }

    @Test
    public void testCreateTableFail() throws Exception {
        FilesFacade ff = new TestFilesFacadeImpl() {
            int count = 8; // this count is very deliberately coincidental with

            // number of rows we are appending
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (count-- != 0) {
                    return super.mmap(fd, len, offset, flags, memoryTag);
                }
                return -1;
            }
        };

        assertException(
                ff,
                "create table x as (select cast(x as int) c, abs(rnd_int() % 650) a from long_sequence(5000000))",
                "could not mmap column"
        );
    }

    @Test
    public void testCreateTableUtf8() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table доходы(экспорт int)");

            try (TableWriter writer = getWriter("доходы")) {
                for (int i = 0; i < 20; i++) {
                    TableWriter.Row row = writer.newRow();
                    row.putInt(0, i);
                    row.append();
                }
                writer.commit();
            }

            execute("create table миллионы as (select * from доходы)");

            final String expected = """
                    экспорт
                    0
                    1
                    2
                    3
                    4
                    5
                    6
                    7
                    8
                    9
                    10
                    11
                    12
                    13
                    14
                    15
                    16
                    17
                    18
                    19
                    """;

            assertReader(
                    expected,
                    "миллионы"
            );
        });
    }

    @Test
    public void testCreateTableWithInterval() throws Exception {
        assertQuery("create table x (a varchar, b interval)")
                .fails(29, "non-persisted type: interval");
    }

    @Test
    public void testCreateTableWithO3() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "a INT, " +
                            "t TIMESTAMP, " +
                            "y BOOLEAN) " +
                            "timestamp(t) " +
                            "partition by DAY WITH maxUncommittedRows=10000, o3MaxLag=250ms;"
            );

            try (
                    TableWriter writer = getWriter("x");
                    TableMetadata tableMetadata = engine.getTableMetadata(writer.getTableToken())
            ) {
                sink.clear();
                tableMetadata.toJson(sink);
                TestUtils.assertEquals(
                        "{\"columnCount\":3,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"INT\"},{\"index\":1,\"name\":\"t\",\"type\":\"TIMESTAMP\"},{\"index\":2,\"name\":\"y\",\"type\":\"BOOLEAN\"}],\"timestampIndex\":1}",
                        sink
                );
                Assert.assertEquals(10000, tableMetadata.getMaxUncommittedRows());
                Assert.assertEquals(250000, tableMetadata.getO3MaxLag());
            }
        });
    }

    @Test
    public void testCursorFunctionCannotBeUsedAsColumn() throws Exception {
        assertQuery("select query_activity() from long_sequence(100L);")
                .noLeakCheck()
                .fails(7, "cursor function cannot be used as a column [column=query_activity]");

        assertQuery("""
                select 1 from long_sequence(1)
                UNION ALL
                select query_activity() from long_sequence(100L);""")
                .noLeakCheck()
                .fails(48, "cursor function cannot be used as a column [column=query_activity]");

        assertQuery("""
                with q as (
                  select query_activity() a, 1 as n from long_sequence(1)
                )
                select a, n from q;""")
                .noLeakCheck()
                .fails(21, "cursor function cannot be used as a column [column=a]");

        assertQuery("""
                with q as (
                  select query_activity() a, 1L as n from long_sequence(1)
                )
                select q.a from long_sequence(10) ls\s
                inner join q on ls.x = q.n;""")
                .noLeakCheck()
                .fails(21, "cursor function cannot be used as a column [column=a]");

        assertQuery("""
                with q as (
                  select query_activity() a, 1L as n from long_sequence(1)
                )
                select q.* from long_sequence(10) ls\s
                inner join q on ls.x = q.n;""")
                .noLeakCheck()
                .fails(21, "cursor function cannot be used as a column [column=a]");
    }

    @Test
    public void testCursorFunctionCannotBeUsedAsColumnBesideWindowFunction() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] windows = {
                    "sum(x) OVER ()",
                    "sum(x) OVER (PARTITION BY sym)",
                    "sum(x) OVER (PARTITION BY sym ORDER BY ts ROWS 10 PRECEDING)",
                    "row_number() OVER (ORDER BY ts)"
            };
            for (String window : windows) {
                assertQuery("SELECT ts, long_sequence(1) c, " + window + " w FROM t")
                        .noLeakCheck()
                        .fails(11, "cursor function cannot be used as a column [column=c]");
                assertQuery("SELECT ts, " + window + " w, pg_attrdef() AS c FROM t")
                        .noLeakCheck()
                        .fails(15 + window.length(), "cursor function cannot be used as a column [column=c]");
            }
            assertQuery("SELECT ts, c FROM (SELECT ts, long_sequence(1) c, sum(x) OVER () w FROM t)")
                    .noLeakCheck()
                    .fails(30, "cursor function cannot be used as a column [column=c]");
        });
    }

    @Test
    public void testCursorFunctionCannotBeUsedAsColumnFreesParsedFunction() throws Exception {
        assertQuery("SELECT pg_attrdef() AS c FROM long_sequence(1)")
                .fails(7, "cursor function cannot be used as a column [column=c]");
    }

    @Test
    public void testDeallocateMissingStatementName() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertExceptionNoLeakCheck("DEALLOCATE");
            } catch (SqlException e) {
                Assert.assertEquals(10, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "statement name expected");
            }
        });
    }

    @Test
    public void testDeallocateMultipleStatementNames() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertExceptionNoLeakCheck("deallocate foo bar");
            } catch (SqlException e) {
                Assert.assertEquals(15, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "unexpected token [bar]");
            }
        });
    }

    @Test
    public void testDependencyColumnsWithSameAliasError() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            create table tab (
                              x1 int,
                              ts TIMESTAMP
                            ) timestamp(ts);
                            """
            );

            assertQuery("select x1 as a, a as a from t")
                    .noLeakCheck()
                    .fails(18, "Duplicate column [name=a]");
        });
    }

    @Test
    public void testDiscardMissingArgRejected() throws Exception {
        assertQuery("DISCARD")
                .fails(7, "argument expected");
    }

    @Test
    public void testDiscardSemicolonNotAcceptedAsArg() throws Exception {
        assertQuery("DISCARD;")
                .fails(7, "argument expected");
    }

    @Test
    public void testDistinctDependencyColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE tab (
                              x1 INT,
                              ts TIMESTAMP
                            ) TIMESTAMP(ts);
                            """
            );
            execute("INSERT INTO tab VALUES (1, 0), (1, 1), (3, 2), (NULL, 3), (NULL, 4)");

            assertQuery("SELECT DISTINCT x1 AS a, a FROM tab ORDER BY a")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\ta1
                            null\tnull
                            1\t1
                            3\t3
                            """);
            assertQuery("SELECT DISTINCT x1 - 1 AS a, a + 1 FROM tab ORDER BY a")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tcolumn
                            null\tnull
                            0\t1
                            2\t3
                            """);
        });
    }

    @Test
    public void testDuplicateTableName() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table x (" +
                            "a INT, " +
                            "b BYTE, " +
                            "t TIMESTAMP, " +
                            "y BOOLEAN) " +
                            "timestamp(t) " +
                            "partition by MONTH"
            );
            engine.releaseAllWriters();

            assertQuery("create table x (" +
                    "t TIMESTAMP, " +
                    "y BOOLEAN) " +
                    "timestamp(t) " +
                    "partition by MONTH")
                    .noLeakCheck()
                    .fails(13, "table already exists");
        });
    }

    @Test
    public void testEvaluateNullArithmeticColumnExpression() throws Exception {
        // Regression: AddIntFunc.isConstant() used to claim true when one operand was a null
        // constant, even if the other operand was a column reference. This made
        // FunctionResolver.functionToConstant() try to evaluate the expression at compile time
        // with a null record, which NPEd on the column's getInt(null). The fuzzer surfaced
        // this via filter and projection expressions like `WHERE c6 >= ((null + c6) + ...)`.
        //
        // The fix folds `null <op> column` and `column <op> null` to a typed null constant at
        // construction time in the arithmetic factories (Int/Long/Float/Double variants of
        // Add/Sub/Mul/Div). The non-null operand is closed and never read at runtime.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (b BYTE, s SHORT, i INT, l LONG, f FLOAT, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1::BYTE, 100::SHORT, 10, 1000, 1.5, 2.5, 0), (2::BYTE, 200::SHORT, 20, 2000, 3.5, 4.5, 1000)");

            // INT: all four operators, left and right positions.
            assertQuery("SELECT (null + i) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (i + null) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (null - i) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (i - null) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (null * i) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (i * null) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (null / i) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (i / null) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");

            // LONG: all four operators.
            assertQuery("SELECT (null::LONG + l) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (l - null::LONG) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (null::LONG * l) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (l / null::LONG) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");

            // FLOAT: add, mul, div (no sub float factory exists).
            assertQuery("SELECT (null::FLOAT + f) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (f * null::FLOAT) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (null::FLOAT / f) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");

            // DOUBLE: all four operators.
            assertQuery("SELECT (null::DOUBLE + d) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (d - null::DOUBLE) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (null::DOUBLE * d) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");
            assertQuery("SELECT (d / null::DOUBLE) FROM t")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("column\nnull\nnull\n");

            // Usage inside a WHERE clause: compile and return zero rows (null comparison).
            assertQuery("SELECT i FROM t WHERE i >= (null + i)")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("i\n");
            assertQuery("SELECT i FROM t WHERE i >= ((null + b) + i)")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("i\n");
        });
    }

    @Test
    public void testFunctionNotIn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab ( timestamp timestamp, col string, id symbol index) timestamp(timestamp);");
            execute("insert into tab values (1, 'foo', 'A'), (2, 'bah', 'B'), (3, 'dee', 'C')");

            assertQuery("""
                    SELECT * FROM tab
                    WHERE substring(col, 1, 3) NOT IN ('foo', 'bah')
                    """)
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            timestamp\tcol\tid
                            1970-01-01T00:00:00.000003Z\tdee\tC
                            """);

            assertQuery("""
                            SELECT * FROM tab
                            WHERE substring(col, 1, 3) NOT IN ('foo', 'bah')
                    LATEST ON timestamp PARTITION BY id""")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            timestamp\tcol\tid
                            1970-01-01T00:00:00.000003Z\tdee\tC
                            """);
        });
    }

    @Test
    public void testGeoLiteralAsColName() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_str('#1234', '#88484') as \"#0101a\" from long_sequence(5) )");
            assertQuery("select * from x where \"#0101a\" = '#1234'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            #0101a
                            #1234
                            #1234
                            """);
        });
    }

    @Test
    public void testExecuteQuery() throws Exception {
        assertMemoryLeak(() -> assertQuery("select * from (select rnd_int() x from long_sequence(20)) timestamp(x)")
                .noLeakCheck()
                .fails(68, "not a TIMESTAMP"));
    }

    @Test
    public void testExpectedKeyword() throws Exception {
        assertMemoryLeak(() -> {
            final GenericLexer lexer = new GenericLexer(configuration.getSqlLexerPoolCapacity());
            lexer.of("keyword1 keyword2\nkeyword3\tkeyword4");
            SqlCompilerImpl.expectKeyword(lexer, "keyword1");
            SqlCompilerImpl.expectKeyword(lexer, "keyword2");
            SqlCompilerImpl.expectKeyword(lexer, "keyword3");
            SqlCompilerImpl.expectKeyword(lexer, "keyword4");
        });
    }

    @Test
    public void testFailOnBadFunctionCallInOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test(time TIMESTAMP, symbol STRING);");

            assertQuery("SELECT test.time AS ref0, test.symbol AS ref1 FROM test GROUP BY test.time, test.symbol ORDER BY SUM(1, -1)")
                    .noLeakCheck()
                    .fails(97, "there is no matching function `SUM` with the argument types: (INT, INT)");
        });
    }

    @Test
    public void testFailOnEmptyColumnName() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab ( ts timestamp)");

            assertQuery("SELECT * FROM tab WHERE SUM(\"\", \"\")")
                    .noLeakCheck()
                    .fails(32, "Invalid column: ");
            assertQuery("SELECT * FROM tab WHERE SUM(\"\", \"ts\")")
                    .noLeakCheck()
                    .fails(28, "Invalid column: ");
        });
    }

    @Test
    public void testFailOnEmptyInClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab(event short);");

            assertQuery("SELECT COUNT(*) FROM tab WHERE tab.event > (tab.event IN ) ")
                    .noLeakCheck()
                    .fails(54, "too few arguments for 'in' [found=1,expected=2]");
            assertQuery("SELECT COUNT(*) FROM tab WHERE tab.event > (tab.event IN ())")
                    .noLeakCheck()
                    .fails(54, "too few arguments for 'in'");
            assertQuery("SELECT COUNT(*) FROM tab WHERE tab.event > (tab.event IN ()")
                    .noLeakCheck()
                    .fails(54, "too few arguments for 'in'");
            assertQuery("SELECT event IN () FROM tab")
                    .noLeakCheck()
                    .fails(13, "too few arguments for 'in'");
            assertQuery("SELECT COUNT(*) FROM tab a join tab b on a.event > (b.event IN ())")
                    .noLeakCheck()
                    .fails(60, "too few arguments for 'in'");
        });
    }

    @Test
    public void testFirstLastTimestampPlanIsOutOfDateAfterDropColumn() throws Exception {
        assertMemoryLeak(() -> {
            for (String walMode : new String[]{"WAL", "BYPASS WAL"}) {
                assertFirstLastTimestampOutOfDateAfterDropColumn(walMode, "SELECT max(ts) FROM tab", FIRST_LAST_TIMESTAMP_MAX);
                assertFirstLastTimestampOutOfDateAfterDropColumn(walMode, "SELECT min(ts) FROM tab", FIRST_LAST_TIMESTAMP_MIN);
                assertFirstLastTimestampOutOfDateAfterDropColumn(walMode, "SELECT first(ts) FROM tab", FIRST_LAST_TIMESTAMP_MIN);
                assertFirstLastTimestampOutOfDateAfterDropColumn(walMode, "SELECT last(ts) FROM tab", FIRST_LAST_TIMESTAMP_MAX);
                assertFirstLastTimestampOutOfDateAfterDropColumn(walMode, "SELECT max(ts) FROM tab WHERE b > 2_000", FIRST_LAST_TIMESTAMP_MAX);
                assertFirstLastTimestampOutOfDateAfterDropColumn(walMode, "SELECT min(ts) FROM tab WHERE b > 2_000", "2022-02-24T00:00:02.000000Z");
            }
        });
    }

    @Test
    public void testFirstLastTimestampPlanIsOutOfDateAfterRenameAndAddColumn() throws Exception {
        assertMemoryLeak(() -> {
            createFirstLastTimestampTable("WAL");
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = compiler.compile("SELECT max(ts) FROM tab", sqlExecutionContext).getRecordCursorFactory()
            ) {
                assertFirstLastTimestampCursor(factory, FIRST_LAST_TIMESTAMP_MAX);

                execute("ALTER TABLE tab RENAME COLUMN a TO c");
                drainWalQueue();
                assertFirstLastTimestampPlanOutOfDate(factory);

                execute("ALTER TABLE tab ADD COLUMN d LONG");
                drainWalQueue();
                assertFirstLastTimestampPlanOutOfDate(factory);
            }
            assertQuery("SELECT max(ts) FROM tab")
                    .noLeakCheck()
                    .expectSize()
                    .returns("max\n" + FIRST_LAST_TIMESTAMP_MAX + '\n');
        });
    }

    @Test
    public void testFirstLastTimestampPlanIsOutOfDateAfterTableRecreated() throws Exception {
        assertMemoryLeak(() -> {
            createFirstLastTimestampTable("BYPASS WAL");
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = compiler.compile("SELECT last(ts) FROM tab", sqlExecutionContext).getRecordCursorFactory()
            ) {
                assertFirstLastTimestampCursor(factory, FIRST_LAST_TIMESTAMP_MAX);

                execute("DROP TABLE tab");
                execute("CREATE TABLE tab (a LONG, ts TIMESTAMP, b LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO tab VALUES (1, '2023-01-01T00:00:00.000000Z', 1)");
                assertFirstLastTimestampPlanOutOfDate(factory);
            }
        });
    }

    @Test
    public void testFreesMemoryOnClose() {
        // NATIVE_SQL_COMPILER is excluded from TestUtils#assertMemoryLeak(),
        // so here we make sure that SQL compiler releases its memory on close.

        Path.clearThreadLocals();
        long mem = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SQL_COMPILER);

        new SqlCompilerImpl(engine).close();

        Path.clearThreadLocals();
        long memAfter = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SQL_COMPILER);

        Assert.assertEquals(mem, memAfter);
    }

    @Test
    public void testFullJoinPostMetadata() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab ( created timestamp, value long ) timestamp(created) ");
            execute("insert into tab values (0, 0), (1, 1)");

            String query = "SELECT count(1) FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 0) as T1 " +
                    "FULL OUTER JOIN tab as T2 ON T1.created<T2.created " +
                    "FULL OUTER JOIN tab as T3 ON T2.created=T3.created " +
                    "WHERE T2.created IN (NOW(),NOW()) ";

            // T2 is NULL-extended by the T2-T3 FULL OUTER JOIN, so the WHERE on T2.created must stay
            // post-join (pushing it below leaks NULL-T2 rows); no 1970 ts equals now(), so count 0.
            assertQuery(query)
                    .noLeakCheck()
                    .assertsPlan("""
                            Count
                                Hash Left Outer Join Light
                                  condition: T3.created=T2.created
                                    Nested Loop Right Join
                                      filter: T1.created<T2.created
                                        Limit value: 0 skip-rows-max: 0 take-rows-max: 0
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab
                                        Async Filter workers: 1
                                          filter: created in [now(),now()]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tab
                            """);

            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testGeoLiteralAsColName2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_geohash(14) as \"#0101a\" from long_sequence(5) )");
            assertQuery("select * from x where #1234 = \"#0101a\"")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("#0101a\n");
        });
    }

    @Test
    public void testGeoLiteralBinLength() throws Exception {
        assertMemoryLeak(() -> {
            StringSink bitString = Misc.getThreadLocalSink();
            bitString.put(Chars.repeat("0", 59)).put('1');
            assertQuery("select ##" + bitString + " as geobits")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            geobits
                            000000000001
                            """);
        });
    }

    @Test
    public void testGroupByInt() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table if not exists test(id int)");
            execute("insert into test(id) select rnd_int() from long_sequence(3)");

            assertQuery("select id " +
                    "from test " +
                    "group by id " +
                    "order by id ")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            id
                            -1148479920
                            315515118
                            1548800833
                            """);
        });
    }

    @Test
    public void testGroupByInt2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table if not exists test(ts timestamp)");
            execute("insert into test select (x*3600000)::timestamp from long_sequence(2999)");

            assertQuery("select hour(ts) " +
                    "from test " +
                    "group by 1 " +
                    "order by 1 ")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            hour
                            0
                            1
                            2
                            """);
        });
    }

    @Test
    public void testGeoLiteralInvalid1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_str('#1234', '#88484') as str from long_sequence(1000) )");
            try {
                assertExceptionNoLeakCheck("select * from x where str = #1234 '"); // random char at the end
            } catch (Exception ex) {
                // Add error test assertion
                Assert.assertEquals("[34] dangling expression", ex.getMessage());
            }
        });
    }

    @Test
    public void testGeoLiteralInvalid2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_str('#1234', '#88484') as str from long_sequence(1000) )");
            try {
                assertExceptionNoLeakCheck("select * from x where str = #1234'"); // random char at the end
            } catch (Exception ex) {
                // Add error test assertion
                Assert.assertEquals("[33] dangling expression", ex.getMessage());
            }
        });
    }

    @Test
    public void testGetCurrentUser() throws Exception {
        assertQuery("select current_user()")
                .expectSize()
                .returns("""
                        current_user
                        admin
                        """);
    }

    @Test
    public void testGroupBySymbol() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table if not exists test(id symbol)");
            execute("insert into test(id) select rnd_symbol('A', 'B', 'C') from long_sequence(10)");

            assertQuery("select id " +
                    "from test " +
                    "group by id " +
                    "order by id ")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            id
                            A
                            B
                            C
                            """);
        });
    }

    @Test
    public void testInShortByteIntLong() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE table abc (aa long, a int, b short, c byte)");
            execute("insert into abc values(1, 1, 1, 1)");
            assertQuery("select * from abc where aa in (1, 2)")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            aa\ta\tb\tc
                            1\t1\t1\t1
                            """);
            assertQuery("select * from abc where a in (1, 2)")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            aa\ta\tb\tc
                            1\t1\t1\t1
                            """);
            assertQuery("select * from abc where b in (1, 2)")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            aa\ta\tb\tc
                            1\t1\t1\t1
                            """);
            assertQuery("select * from abc where c in (1, 2)")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            aa\ta\tb\tc
                            1\t1\t1\t1
                            """);
        });
    }

    @Test
    public void testGroupByLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table if not exists test(id uuid)");
            execute("insert into test(id) select rnd_uuid4() from long_sequence(3)");

            assertQuery("select id " +
                    "from test " +
                    "group by id " +
                    "order by id " +
                    "limit 10")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            id
                            0010cde8-12ce-40ee-8010-a928bb8b9650
                            7bcd48d8-c77a-4655-b2a2-15ba0462ad15
                            9f9b2131-d49f-4d1d-ab81-39815c50d341
                            """);
        });
    }

    @Test
    public void testInnerJoinConditionPushdown() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab ( created timestamp, value long ) timestamp(created) ");
            execute("insert into tab values (0, 0), (1, 1), (2,2)");

            for (String join : new String[]{"", "LEFT", "LT", "ASOF",}) {
                assertQuery("SELECT count(T2.created) " +
                        "FROM tab as T1 " +
                        "JOIN (SELECT * FROM tab) as T2 ON T1.created < T2.created " +
                        join + " JOIN tab as T3 ON T2.value=T3.value")
                        .noLeakCheck()
                        .inferTimestamp()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("count\n3\n");
            }
            assertQuery("SELECT count(T2.created) " +
                    "FROM tab as T1 " +
                    "JOIN tab T2 ON T1.created < T2.created " +
                    "JOIN (SELECT * FROM tab) as T3 ON T2.value=T3.value " +
                    "JOIN tab T4 on T3.created < T4.created")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("count\n1\n");

            assertQuery("SELECT count(T2.created) " +
                    "FROM tab as T1 " +
                    "JOIN tab T2 ON T1.created < T2.created " +
                    "JOIN (SELECT * FROM tab) as T3 ON T2.value=T3.value " +
                    "LEFT JOIN tab T4 on T3.created < T4.created")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("count\n3\n");

            assertQuery("SELECT count(T2.created) " +
                    "FROM tab as T1 " +
                    "JOIN tab T2 ON T1.created < T2.created " +
                    "JOIN (SELECT * FROM tab) as T3 ON T2.value=T3.value " +
                    "LEFT JOIN tab T4 on T3.created-T4.created = 0 ")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("count\n3\n");
        });
    }

    @Test
    public void testInLongTypeMismatch() throws Exception {
        assertMemoryLeak(() -> assertQuery("select 1 from long_sequence(1) where x in (123.456)")
                .noLeakCheck()
                .fails(43, "cannot compare LONG with type DOUBLE"));
    }

    @Test
    public void testInsertAsSelectReplaceColumn() throws Exception {
        final String expected = """
                a\tb
                315515118\tnull
                -727724771\tnull
                -948263339\tnull
                592859671\tnull
                -847531048\tnull
                -2041844972\tnull
                -1575378703\tnull
                1545253512\tnull
                1573662097\tnull
                339631474\tnull
                """;

        Fiddler fiddler = new Fiddler() {
            int state = 0;

            @Override
            public boolean isHappy() {
                return state > 1;
            }

            @Override
            public void run(CairoEngine engine) {
                if (state++ == 1) {
                    // remove column from table X
                    try (TableWriter writer = TestUtils.getWriter(engine, "y")) {
                        writer.removeColumn("int1");
                        writer.addColumn("c", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                    }
                }
            }
        };

        assertMemoryLeak(() -> {
            try (CairoEngine engine = new CairoEngine(configuration) {
                @Override
                public TableReader getReader(TableToken tableToken, ResourcePoolSupervisor<TableReader> readerPoolSupervisor) {
                    fiddler.run(this);
                    return super.getReader(tableToken, readerPoolSupervisor);
                }

                @Override
                public TableReader getReader(TableToken tableToken, long metadataVersion, ResourcePoolSupervisor<TableReader> readerPoolSupervisor) {
                    fiddler.run(this);
                    return super.getReader(tableToken, metadataVersion, readerPoolSupervisor);
                }
            }) {
                try (
                        SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine)
                ) {

                    engine.execute("create table x (a INT, b INT)", sqlExecutionContext);
                    engine.execute("create table y as (select rnd_int() int1, rnd_int() int2 from long_sequence(10))", sqlExecutionContext);
                    // we need to pass the engine here, so the global test context won't do
                    engine.execute("insert into x select * from y", sqlExecutionContext);

                    // we need to pass the engine here, so the global test context won't do
                    assertQuery("select * from x")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns(expected);
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals(0, engine.getBusyWriterCount());
                }
            }
        });
    }

    @Test
    public void testInsertNullSymbol() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE symbolic_index (s SYMBOL INDEX)", sqlExecutionContext);
            execute("INSERT INTO symbolic_index VALUES ('123456')");
            execute("INSERT INTO symbolic_index VALUES ('1')");
            execute("INSERT INTO symbolic_index VALUES ('')"); // not null
            execute("CREATE TABLE symbolic_index_other AS (SELECT * FROM symbolic_index)", sqlExecutionContext);

            assertQuery("symbolic_index_other")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE s = ''")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE s = NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n");
            assertQuery("symbolic_index_other WHERE s IS NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n");
            assertQuery("symbolic_index_other WHERE s != ''")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n");
            assertQuery("symbolic_index_other WHERE s != NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE s IS NOT NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE '' = s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE NULL = s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n");
            assertQuery("symbolic_index_other WHERE '' != s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n");
            assertQuery("symbolic_index_other WHERE NULL != s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");

            execute("INSERT INTO symbolic_index_other VALUES (NULL)"); // null
            assertQuery("symbolic_index_other")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n\n");
            assertQuery("symbolic_index_other WHERE s = ''")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE s = NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE s IS NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE s != ''")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE s != NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE s IS NOT NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE '' = s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE NULL = s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE '' != s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE NULL != s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
        });
    }

    @Test
    public void testInsertAsSelect() throws Exception {
        String expectedData = """
                a\tb\tc\td\te\tf\tg\th\ti\tj\tk\tl\tm\tn\to\tp
                1569490116\tnull\tfalse\t\tnull\t0.7611029\t428\t-1593\t2015-04-04T16:34:47.226Z\t\t\t185\t7039584373105579285\t1970-01-01T00:00:00.000000Z\t4\t00000000 af 19 c4 95 94 36 53 49 b4 59 7e
                1253890363\t10\tfalse\tXYS\t0.1911234617573182\t0.5793466\t881\t-1379\t\t2015-03-04T23:08:35.722465Z\tHYRX\t188\t-4986232506486815364\t1970-01-01T00:16:40.000000Z\t50\t00000000 42 fc 31 79 5f 8b 81 2b 93 4d 1a 8e 78 b5
                -1819240775\t27\ttrue\tGOO\t0.04142812470232493\t0.92050034\t97\t-9039\t2015-08-25T03:15:07.653Z\t2015-12-06T09:41:30.297134Z\tHYRX\t109\t571924429013198086\t1970-01-01T00:33:20.000000Z\t21\t
                -1201923128\t18\ttrue\tUVS\t0.7588175403454873\t0.57789475\t480\t-4379\t2015-12-16T09:15:02.086Z\t2015-05-31T18:12:45.686366Z\tCPSW\tnull\t-6161552193869048721\t1970-01-01T00:50:00.000000Z\t27\t00000000 28 c7 84 47 dc d2 85 7f a5 b8 7b 4a 9d 46
                865832060\tnull\ttrue\t\t0.14830552335848957\t0.9441659\t95\t2508\t\t2015-10-20T09:33:20.502524Z\t\tnull\t-3289070757475856942\t1970-01-01T01:06:40.000000Z\t40\t00000000 f2 3c ed 39 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69
                00000010 38 e1
                1100812407\t22\tfalse\tOVL\tnull\t0.7632615\t698\t-17778\t2015-09-13T09:55:17.815Z\t\tCPSW\t182\t-8757007522346766135\t1970-01-01T01:23:20.000000Z\t23\t
                1677463366\t18\tfalse\tMNZ\t0.33747075654972813\t0.117853105\t533\t18904\t2015-05-13T23:13:05.262Z\t2015-05-10T00:20:17.926993Z\t\t175\t6351664568801157821\t1970-01-01T01:40:00.000000Z\t29\t00000000 5d d0 eb 67 44 a7 6a 71 34 e0 b0 e9 98 f7 67 62
                00000010 28 60
                39497392\t4\tfalse\tUOH\t0.029227696942726644\t0.17180288\t652\t14242\t\t2015-05-24T22:09:55.175991Z\tVTJW\t141\t3527911398466283309\t1970-01-01T01:56:40.000000Z\t9\t00000000 d9 6f 04 ab 27 47 8f 23 3f ae 7c 9f 77 04 e9 0c
                00000010 ea 4e ea 8b
                1545963509\t10\tfalse\tNWI\t0.11371841836123953\t0.062027454\t356\t-29980\t2015-09-12T14:33:11.105Z\t2015-08-06T04:51:01.526782Z\t\t168\t6380499796471875623\t1970-01-01T02:13:20.000000Z\t13\t00000000 54 52 d0 29 26 c5 aa da 18 ce 5f b2 8b 5c 54 90
                53462821\t4\tfalse\tGOO\t0.05514933756198426\t0.11951214\t115\t-6087\t2015-08-09T19:28:14.249Z\t2015-09-20T01:50:37.694867Z\tCPSW\t145\t-7212878484370155026\t1970-01-01T02:30:00.000000Z\t46\t
                -2139296159\t30\tfalse\t\t0.18586435581637295\t0.5637742\t299\t21020\t2015-12-30T22:10:50.759Z\t2015-01-19T15:54:44.696040Z\tHYRX\t105\t-3463832009795858033\t1970-01-01T02:46:40.000000Z\t38\t00000000 b8 07 b1 32 57 ff 9a ef 88 cb 4b
                -406528351\t21\tfalse\tNLE\tnull\tnull\t968\t21057\t2015-10-17T07:20:26.881Z\t2015-06-02T13:00:45.180827Z\tPEHN\t102\t5360746485515325739\t1970-01-01T03:03:20.000000Z\t43\t
                415709351\t17\tfalse\tGQZ\t0.49199001716312474\t0.6292086\t581\t18605\t2015-03-04T06:48:42.194Z\t2015-08-14T15:51:23.307152Z\tHYRX\t185\t-5611837907908424613\t1970-01-01T03:20:00.000000Z\t19\t00000000 20 e2 37 f2 64 43 84 55 a0 dd 44 11 e2 a3 24 4e
                00000010 44 a8 0d fe
                -1387693529\t19\ttrue\tMCG\t0.848083900630095\t0.4698648\t119\t24206\t2015-03-01T23:54:10.204Z\t2015-10-01T12:02:08.698373Z\t\t175\t3669882909701240516\t1970-01-01T03:36:40.000000Z\t12\t00000000 8f bb 2a 4b af 8f 89 df 35 8f da fe 33 98 80 85
                00000010 20 53 3b 51
                346891421\t21\tfalse\t\t0.933609514582851\t0.6379992\t405\t15084\t2015-10-12T05:36:54.066Z\t2015-11-16T05:48:57.958190Z\tPEHN\t196\t-9200716729349404576\t1970-01-01T03:53:20.000000Z\t43\t
                263487884\t27\ttrue\tHZQ\t0.7039785408034679\t0.84612113\t834\t31562\t2015-08-04T00:55:25.323Z\t2015-07-25T18:26:42.499255Z\tHYRX\t128\t8196544381931602027\t1970-01-01T04:10:00.000000Z\t15\t00000000 71 76 bc 45 24 cd 13 00 7c fb 01 19 ca f2
                -1034870849\t9\tfalse\tLSV\t0.6506604601705693\t0.7020445\t110\t-838\t2015-08-17T23:50:39.534Z\t2015-03-17T03:23:26.126568Z\tHYRX\tnull\t-6929866925584807039\t1970-01-01T04:26:40.000000Z\t4\t00000000 4b fb 2d 16 f3 89 a3 83 64 de
                1848218326\t26\ttrue\tSUW\t0.8034049105590781\t0.044039965\t854\t-3502\t2015-04-04T20:55:02.116Z\t2015-11-23T07:46:10.570856Z\t\t145\t4290477379978201771\t1970-01-01T04:43:20.000000Z\t35\t00000000 6d 54 75 10 b3 4c 0e 8f f1 0c c5 60 b7 d1 5a
                -1496904948\t5\ttrue\tDBZ\t0.2862717364877081\tnull\t764\t5698\t2015-02-06T02:49:54.147Z\t\t\tnull\t-3058745577013275321\t1970-01-01T05:00:00.000000Z\t19\t00000000 d4 ab be 30 fa 8d ac 3d 98 a0 ad 9a 5d
                856634079\t20\ttrue\tRJU\t0.10820602386069589\t0.45646673\t669\t13505\t2015-11-14T15:19:19.390Z\t\tVTJW\t134\t-3700177025310488849\t1970-01-01T05:16:40.000000Z\t3\t00000000 f8 a1 46 87 28 92 a3 9b e3 cb c2 64 8a b0 35 d8
                00000010 ab 3f a1 f5
                """;

        assertMemoryLeak(() -> testInsertAsSelect(
                expectedData,
                "create table x (a INT, b INT, c BOOLEAN, d STRING, e DOUBLE, f FLOAT, g SHORT, h SHORT, i DATE, j TIMESTAMP, k SYMBOL, l LONG, m LONG, n TIMESTAMP, o BYTE, p BINARY)",
                "insert into x " +
                        "select" +
                        " rnd_int()," +
                        " rnd_int(0, 30, 2)," +
                        " rnd_boolean()," +
                        " rnd_str(3,3,2)," +
                        " rnd_double(2)," +
                        " rnd_float(2)," +
                        " rnd_short(10,1024)," +
                        " rnd_short()," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2)," +
                        " rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2)," +
                        " rnd_symbol(4,4,4,2)," +
                        " rnd_long(100,200,2)," +
                        " rnd_long()," +
                        " timestamp_sequence(0, 1000000000)," +
                        " rnd_byte(2,50)," +
                        " rnd_bin(10, 20, 2)" +
                        " from long_sequence(20)",
                "select * from x"
        ));
    }

    @Test
    public void testInsertAsSelectColumnList() throws Exception {
        String expectedData = """
                a\tb\tc\td\te\tf\tg\th\ti\tj\tk\tl\tm\tn\to\tp
                1569490116\tnull\tfalse\t\tnull\t0.7611029\t428\t-1593\t2015-04-04T16:34:47.226Z\t\t\t185\t7039584373105579285\t1970-01-01T00:00:00.000000Z\t4\t00000000 af 19 c4 95 94 36 53 49 b4 59 7e
                1253890363\t10\tfalse\tXYS\t0.1911234617573182\t0.5793466\t881\t-1379\t\t2015-03-04T23:08:35.722465Z\tHYRX\t188\t-4986232506486815364\t1970-01-01T00:16:40.000000Z\t50\t00000000 42 fc 31 79 5f 8b 81 2b 93 4d 1a 8e 78 b5
                -1819240775\t27\ttrue\tGOO\t0.04142812470232493\t0.92050034\t97\t-9039\t2015-08-25T03:15:07.653Z\t2015-12-06T09:41:30.297134Z\tHYRX\t109\t571924429013198086\t1970-01-01T00:33:20.000000Z\t21\t
                -1201923128\t18\ttrue\tUVS\t0.7588175403454873\t0.57789475\t480\t-4379\t2015-12-16T09:15:02.086Z\t2015-05-31T18:12:45.686366Z\tCPSW\tnull\t-6161552193869048721\t1970-01-01T00:50:00.000000Z\t27\t00000000 28 c7 84 47 dc d2 85 7f a5 b8 7b 4a 9d 46
                865832060\tnull\ttrue\t\t0.14830552335848957\t0.9441659\t95\t2508\t\t2015-10-20T09:33:20.502524Z\t\tnull\t-3289070757475856942\t1970-01-01T01:06:40.000000Z\t40\t00000000 f2 3c ed 39 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69
                00000010 38 e1
                1100812407\t22\tfalse\tOVL\tnull\t0.7632615\t698\t-17778\t2015-09-13T09:55:17.815Z\t\tCPSW\t182\t-8757007522346766135\t1970-01-01T01:23:20.000000Z\t23\t
                1677463366\t18\tfalse\tMNZ\t0.33747075654972813\t0.117853105\t533\t18904\t2015-05-13T23:13:05.262Z\t2015-05-10T00:20:17.926993Z\t\t175\t6351664568801157821\t1970-01-01T01:40:00.000000Z\t29\t00000000 5d d0 eb 67 44 a7 6a 71 34 e0 b0 e9 98 f7 67 62
                00000010 28 60
                39497392\t4\tfalse\tUOH\t0.029227696942726644\t0.17180288\t652\t14242\t\t2015-05-24T22:09:55.175991Z\tVTJW\t141\t3527911398466283309\t1970-01-01T01:56:40.000000Z\t9\t00000000 d9 6f 04 ab 27 47 8f 23 3f ae 7c 9f 77 04 e9 0c
                00000010 ea 4e ea 8b
                1545963509\t10\tfalse\tNWI\t0.11371841836123953\t0.062027454\t356\t-29980\t2015-09-12T14:33:11.105Z\t2015-08-06T04:51:01.526782Z\t\t168\t6380499796471875623\t1970-01-01T02:13:20.000000Z\t13\t00000000 54 52 d0 29 26 c5 aa da 18 ce 5f b2 8b 5c 54 90
                53462821\t4\tfalse\tGOO\t0.05514933756198426\t0.11951214\t115\t-6087\t2015-08-09T19:28:14.249Z\t2015-09-20T01:50:37.694867Z\tCPSW\t145\t-7212878484370155026\t1970-01-01T02:30:00.000000Z\t46\t
                -2139296159\t30\tfalse\t\t0.18586435581637295\t0.5637742\t299\t21020\t2015-12-30T22:10:50.759Z\t2015-01-19T15:54:44.696040Z\tHYRX\t105\t-3463832009795858033\t1970-01-01T02:46:40.000000Z\t38\t00000000 b8 07 b1 32 57 ff 9a ef 88 cb 4b
                -406528351\t21\tfalse\tNLE\tnull\tnull\t968\t21057\t2015-10-17T07:20:26.881Z\t2015-06-02T13:00:45.180827Z\tPEHN\t102\t5360746485515325739\t1970-01-01T03:03:20.000000Z\t43\t
                415709351\t17\tfalse\tGQZ\t0.49199001716312474\t0.6292086\t581\t18605\t2015-03-04T06:48:42.194Z\t2015-08-14T15:51:23.307152Z\tHYRX\t185\t-5611837907908424613\t1970-01-01T03:20:00.000000Z\t19\t00000000 20 e2 37 f2 64 43 84 55 a0 dd 44 11 e2 a3 24 4e
                00000010 44 a8 0d fe
                -1387693529\t19\ttrue\tMCG\t0.848083900630095\t0.4698648\t119\t24206\t2015-03-01T23:54:10.204Z\t2015-10-01T12:02:08.698373Z\t\t175\t3669882909701240516\t1970-01-01T03:36:40.000000Z\t12\t00000000 8f bb 2a 4b af 8f 89 df 35 8f da fe 33 98 80 85
                00000010 20 53 3b 51
                346891421\t21\tfalse\t\t0.933609514582851\t0.6379992\t405\t15084\t2015-10-12T05:36:54.066Z\t2015-11-16T05:48:57.958190Z\tPEHN\t196\t-9200716729349404576\t1970-01-01T03:53:20.000000Z\t43\t
                263487884\t27\ttrue\tHZQ\t0.7039785408034679\t0.84612113\t834\t31562\t2015-08-04T00:55:25.323Z\t2015-07-25T18:26:42.499255Z\tHYRX\t128\t8196544381931602027\t1970-01-01T04:10:00.000000Z\t15\t00000000 71 76 bc 45 24 cd 13 00 7c fb 01 19 ca f2
                -1034870849\t9\tfalse\tLSV\t0.6506604601705693\t0.7020445\t110\t-838\t2015-08-17T23:50:39.534Z\t2015-03-17T03:23:26.126568Z\tHYRX\tnull\t-6929866925584807039\t1970-01-01T04:26:40.000000Z\t4\t00000000 4b fb 2d 16 f3 89 a3 83 64 de
                1848218326\t26\ttrue\tSUW\t0.8034049105590781\t0.044039965\t854\t-3502\t2015-04-04T20:55:02.116Z\t2015-11-23T07:46:10.570856Z\t\t145\t4290477379978201771\t1970-01-01T04:43:20.000000Z\t35\t00000000 6d 54 75 10 b3 4c 0e 8f f1 0c c5 60 b7 d1 5a
                -1496904948\t5\ttrue\tDBZ\t0.2862717364877081\tnull\t764\t5698\t2015-02-06T02:49:54.147Z\t\t\tnull\t-3058745577013275321\t1970-01-01T05:00:00.000000Z\t19\t00000000 d4 ab be 30 fa 8d ac 3d 98 a0 ad 9a 5d
                856634079\t20\ttrue\tRJU\t0.10820602386069589\t0.45646673\t669\t13505\t2015-11-14T15:19:19.390Z\t\tVTJW\t134\t-3700177025310488849\t1970-01-01T05:16:40.000000Z\t3\t00000000 f8 a1 46 87 28 92 a3 9b e3 cb c2 64 8a b0 35 d8
                00000010 ab 3f a1 f5
                """;

        assertMemoryLeak(() -> testInsertAsSelect(
                expectedData,
                "create table x (a INT, b INT, c BOOLEAN, d STRING, e DOUBLE, f FLOAT, g SHORT, h SHORT, i DATE, j TIMESTAMP, k SYMBOL, l LONG, m LONG, n TIMESTAMP, o BYTE, p BINARY)",
                "insert into x (a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p) " +
                        "select" +
                        " rnd_int()," +
                        " rnd_int(0, 30, 2)," +
                        " rnd_boolean()," +
                        " rnd_str(3,3,2)," +
                        " rnd_double(2)," +
                        " rnd_float(2)," +
                        " rnd_short(10,1024)," +
                        " rnd_short()," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2)," +
                        " rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2)," +
                        " rnd_symbol(4,4,4,2)," +
                        " rnd_long(100,200,2)," +
                        " rnd_long()," +
                        " timestamp_sequence(0, 1000000000)," +
                        " rnd_byte(2,50)," +
                        " rnd_bin(10, 20, 2)" +
                        " from long_sequence(20)",
                "select * from x"
        ));
    }

    @Test
    public void testInsertAsSelectColumnListAndNoTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            try {
                testInsertAsSelect(
                        "",
                        "create table x (a INT, n TIMESTAMP, o BYTE, p BINARY) timestamp(n) partition by DAY",
                        "insert into x (a) " +
                                "select * from (select" +
                                " rnd_int()" +
                                " from long_sequence(5))",
                        "select * from x"
                );
                Assert.fail();
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "select clause must provide timestamp column");
            }
        });
    }

    @Test
    public void testInsertAsSelectColumnListAndTimestamp() throws Exception {
        String expectedData = """
                a\tb\tc\td\te\tf\tg\th\ti\tj\tk\tl\tm\tn\to\tp
                1569490116\tnull\tfalse\t\tnull\t0.7611029\t428\t-1593\t2015-04-04T16:34:47.226Z\t\t\t185\t7039584373105579285\t1970-01-01T00:00:00.000000Z\t4\t00000000 af 19 c4 95 94 36 53 49 b4 59 7e
                1253890363\t10\tfalse\tXYS\t0.1911234617573182\t0.5793466\t881\t-1379\t\t2015-03-04T23:08:35.722465Z\tHYRX\t188\t-4986232506486815364\t1970-01-01T00:16:40.000000Z\t50\t00000000 42 fc 31 79 5f 8b 81 2b 93 4d 1a 8e 78 b5
                -1819240775\t27\ttrue\tGOO\t0.04142812470232493\t0.92050034\t97\t-9039\t2015-08-25T03:15:07.653Z\t2015-12-06T09:41:30.297134Z\tHYRX\t109\t571924429013198086\t1970-01-01T00:33:20.000000Z\t21\t
                -1201923128\t18\ttrue\tUVS\t0.7588175403454873\t0.57789475\t480\t-4379\t2015-12-16T09:15:02.086Z\t2015-05-31T18:12:45.686366Z\tCPSW\tnull\t-6161552193869048721\t1970-01-01T00:50:00.000000Z\t27\t00000000 28 c7 84 47 dc d2 85 7f a5 b8 7b 4a 9d 46
                865832060\tnull\ttrue\t\t0.14830552335848957\t0.9441659\t95\t2508\t\t2015-10-20T09:33:20.502524Z\t\tnull\t-3289070757475856942\t1970-01-01T01:06:40.000000Z\t40\t00000000 f2 3c ed 39 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69
                00000010 38 e1
                1100812407\t22\tfalse\tOVL\tnull\t0.7632615\t698\t-17778\t2015-09-13T09:55:17.815Z\t\tCPSW\t182\t-8757007522346766135\t1970-01-01T01:23:20.000000Z\t23\t
                1677463366\t18\tfalse\tMNZ\t0.33747075654972813\t0.117853105\t533\t18904\t2015-05-13T23:13:05.262Z\t2015-05-10T00:20:17.926993Z\t\t175\t6351664568801157821\t1970-01-01T01:40:00.000000Z\t29\t00000000 5d d0 eb 67 44 a7 6a 71 34 e0 b0 e9 98 f7 67 62
                00000010 28 60
                39497392\t4\tfalse\tUOH\t0.029227696942726644\t0.17180288\t652\t14242\t\t2015-05-24T22:09:55.175991Z\tVTJW\t141\t3527911398466283309\t1970-01-01T01:56:40.000000Z\t9\t00000000 d9 6f 04 ab 27 47 8f 23 3f ae 7c 9f 77 04 e9 0c
                00000010 ea 4e ea 8b
                1545963509\t10\tfalse\tNWI\t0.11371841836123953\t0.062027454\t356\t-29980\t2015-09-12T14:33:11.105Z\t2015-08-06T04:51:01.526782Z\t\t168\t6380499796471875623\t1970-01-01T02:13:20.000000Z\t13\t00000000 54 52 d0 29 26 c5 aa da 18 ce 5f b2 8b 5c 54 90
                53462821\t4\tfalse\tGOO\t0.05514933756198426\t0.11951214\t115\t-6087\t2015-08-09T19:28:14.249Z\t2015-09-20T01:50:37.694867Z\tCPSW\t145\t-7212878484370155026\t1970-01-01T02:30:00.000000Z\t46\t
                -2139296159\t30\tfalse\t\t0.18586435581637295\t0.5637742\t299\t21020\t2015-12-30T22:10:50.759Z\t2015-01-19T15:54:44.696040Z\tHYRX\t105\t-3463832009795858033\t1970-01-01T02:46:40.000000Z\t38\t00000000 b8 07 b1 32 57 ff 9a ef 88 cb 4b
                -406528351\t21\tfalse\tNLE\tnull\tnull\t968\t21057\t2015-10-17T07:20:26.881Z\t2015-06-02T13:00:45.180827Z\tPEHN\t102\t5360746485515325739\t1970-01-01T03:03:20.000000Z\t43\t
                415709351\t17\tfalse\tGQZ\t0.49199001716312474\t0.6292086\t581\t18605\t2015-03-04T06:48:42.194Z\t2015-08-14T15:51:23.307152Z\tHYRX\t185\t-5611837907908424613\t1970-01-01T03:20:00.000000Z\t19\t00000000 20 e2 37 f2 64 43 84 55 a0 dd 44 11 e2 a3 24 4e
                00000010 44 a8 0d fe
                -1387693529\t19\ttrue\tMCG\t0.848083900630095\t0.4698648\t119\t24206\t2015-03-01T23:54:10.204Z\t2015-10-01T12:02:08.698373Z\t\t175\t3669882909701240516\t1970-01-01T03:36:40.000000Z\t12\t00000000 8f bb 2a 4b af 8f 89 df 35 8f da fe 33 98 80 85
                00000010 20 53 3b 51
                346891421\t21\tfalse\t\t0.933609514582851\t0.6379992\t405\t15084\t2015-10-12T05:36:54.066Z\t2015-11-16T05:48:57.958190Z\tPEHN\t196\t-9200716729349404576\t1970-01-01T03:53:20.000000Z\t43\t
                263487884\t27\ttrue\tHZQ\t0.7039785408034679\t0.84612113\t834\t31562\t2015-08-04T00:55:25.323Z\t2015-07-25T18:26:42.499255Z\tHYRX\t128\t8196544381931602027\t1970-01-01T04:10:00.000000Z\t15\t00000000 71 76 bc 45 24 cd 13 00 7c fb 01 19 ca f2
                -1034870849\t9\tfalse\tLSV\t0.6506604601705693\t0.7020445\t110\t-838\t2015-08-17T23:50:39.534Z\t2015-03-17T03:23:26.126568Z\tHYRX\tnull\t-6929866925584807039\t1970-01-01T04:26:40.000000Z\t4\t00000000 4b fb 2d 16 f3 89 a3 83 64 de
                1848218326\t26\ttrue\tSUW\t0.8034049105590781\t0.044039965\t854\t-3502\t2015-04-04T20:55:02.116Z\t2015-11-23T07:46:10.570856Z\t\t145\t4290477379978201771\t1970-01-01T04:43:20.000000Z\t35\t00000000 6d 54 75 10 b3 4c 0e 8f f1 0c c5 60 b7 d1 5a
                -1496904948\t5\ttrue\tDBZ\t0.2862717364877081\tnull\t764\t5698\t2015-02-06T02:49:54.147Z\t\t\tnull\t-3058745577013275321\t1970-01-01T05:00:00.000000Z\t19\t00000000 d4 ab be 30 fa 8d ac 3d 98 a0 ad 9a 5d
                856634079\t20\ttrue\tRJU\t0.10820602386069589\t0.45646673\t669\t13505\t2015-11-14T15:19:19.390Z\t\tVTJW\t134\t-3700177025310488849\t1970-01-01T05:16:40.000000Z\t3\t00000000 f8 a1 46 87 28 92 a3 9b e3 cb c2 64 8a b0 35 d8
                00000010 ab 3f a1 f5
                """;

        assertMemoryLeak(() -> testInsertAsSelect(
                expectedData,
                "create table x (a INT, b INT, c BOOLEAN, d STRING, e DOUBLE, f FLOAT, g SHORT, h SHORT, i DATE, j TIMESTAMP, k SYMBOL, l LONG, m LONG, n TIMESTAMP, o BYTE, p BINARY) timestamp(n)",
                "insert into x (a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p) " +
                        "select * from (select" +
                        " rnd_int()," +
                        " rnd_int(0, 30, 2)," +
                        " rnd_boolean()," +
                        " rnd_str(3,3,2)," +
                        " rnd_double(2)," +
                        " rnd_float(2)," +
                        " rnd_short(10,1024)," +
                        " rnd_short()," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2)," +
                        " rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2)," +
                        " rnd_symbol(4,4,4,2)," +
                        " rnd_long(100,200,2)," +
                        " rnd_long()," +
                        " timestamp_sequence(0, 1000000000) ts," +
                        " rnd_byte(2,50)," +
                        " rnd_bin(10, 20, 2)" +
                        " from long_sequence(20)) timestamp(ts)",
                "select * from x"
        ));
    }

    @Test
    public void testInsertAsSelectColumnListAndTimestampO3() throws Exception {
        String expectedData = """
                a\tn\to\tp
                73575701\t1970-01-01T04:26:40.000000Z\t0\t
                -727724771\t1970-01-01T04:43:20.000000Z\t0\t
                1548800833\t1970-01-01T05:00:00.000000Z\t0\t
                315515118\t1970-01-01T05:16:40.000000Z\t0\t
                -1148479920\t1970-01-01T05:33:20.000000Z\t0\t
                """;

        assertMemoryLeak(() -> testInsertAsSelect(
                expectedData,
                "create table x (a INT, n TIMESTAMP, o BYTE, p BINARY) timestamp(n) partition by DAY",
                "insert into x (a, n) " +
                        "select * from (select" +
                        " rnd_int()," +
                        " timestamp_sequence(20 * 1000000000L, -1000000000L) ts" +
                        " from long_sequence(5))",
                "select * from x"
        ));
    }

    @Test
    public void testInsertAsSelectColumnListAndTimestampOfWrongType() throws Exception {
        assertMemoryLeak(() -> {
            try {
                testInsertAsSelect(
                        "",
                        "create table x (a INT, n TIMESTAMP, o BYTE, p BINARY) timestamp(n)",
                        "insert into x (a, n) " +
                                "select * from (select" +
                                " rnd_int(), " +
                                "rnd_int() " +
                                " from long_sequence(5))",
                        "select * from x"
                );
                Assert.fail();
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "expected timestamp column but type is INT");
            }
        });
    }

    @Test
    public void testInsertAsSelectColumnSubset() throws Exception {
        String expectedData = """
                a\tb\tc\td\te\tf\tg\tj\tk\tl\tm\tn\to\tp
                null\tnull\tfalse\t\t0.8043224099968393\tnull\t0\t\t\tnull\tnull\t1970-01-01T00:00:00.000000Z\t0\t
                null\tnull\tfalse\t\t0.08486964232560668\tnull\t0\t\t\tnull\tnull\t1970-01-01T00:16:40.000000Z\t0\t
                null\tnull\tfalse\t\t0.0843832076262595\tnull\t0\t\t\tnull\tnull\t1970-01-01T00:33:20.000000Z\t0\t
                null\tnull\tfalse\t\t0.6508594025855301\tnull\t0\t\t\tnull\tnull\t1970-01-01T00:50:00.000000Z\t0\t
                null\tnull\tfalse\t\t0.7905675319675964\tnull\t0\t\t\tnull\tnull\t1970-01-01T01:06:40.000000Z\t0\t
                null\tnull\tfalse\t\t0.22452340856088226\tnull\t0\t\t\tnull\tnull\t1970-01-01T01:23:20.000000Z\t0\t
                null\tnull\tfalse\t\t0.3491070363730514\tnull\t0\t\t\tnull\tnull\t1970-01-01T01:40:00.000000Z\t0\t
                null\tnull\tfalse\t\t0.7611029514995744\tnull\t0\t\t\tnull\tnull\t1970-01-01T01:56:40.000000Z\t0\t
                null\tnull\tfalse\t\t0.4217768841969397\tnull\t0\t\t\tnull\tnull\t1970-01-01T02:13:20.000000Z\t0\t
                null\tnull\tfalse\t\tnull\tnull\t0\t\t\tnull\tnull\t1970-01-01T02:30:00.000000Z\t0\t
                null\tnull\tfalse\t\t0.7261136209823622\tnull\t0\t\t\tnull\tnull\t1970-01-01T02:46:40.000000Z\t0\t
                null\tnull\tfalse\t\t0.4224356661645131\tnull\t0\t\t\tnull\tnull\t1970-01-01T03:03:20.000000Z\t0\t
                null\tnull\tfalse\t\t0.7094360487171202\tnull\t0\t\t\tnull\tnull\t1970-01-01T03:20:00.000000Z\t0\t
                null\tnull\tfalse\t\t0.38539947865244994\tnull\t0\t\t\tnull\tnull\t1970-01-01T03:36:40.000000Z\t0\t
                null\tnull\tfalse\t\t0.0035983672154330515\tnull\t0\t\t\tnull\tnull\t1970-01-01T03:53:20.000000Z\t0\t
                null\tnull\tfalse\t\t0.3288176907679504\tnull\t0\t\t\tnull\tnull\t1970-01-01T04:10:00.000000Z\t0\t
                null\tnull\tfalse\t\tnull\tnull\t0\t\t\tnull\tnull\t1970-01-01T04:26:40.000000Z\t0\t
                null\tnull\tfalse\t\t0.9771103146051203\tnull\t0\t\t\tnull\tnull\t1970-01-01T04:43:20.000000Z\t0\t
                null\tnull\tfalse\t\t0.24808812376657652\tnull\t0\t\t\tnull\tnull\t1970-01-01T05:00:00.000000Z\t0\t
                null\tnull\tfalse\t\t0.6381607531178513\tnull\t0\t\t\tnull\tnull\t1970-01-01T05:16:40.000000Z\t0\t
                null\tnull\tfalse\t\t0.12503042190293423\tnull\t0\t\t\tnull\tnull\t1970-01-01T05:33:20.000000Z\t0\t
                null\tnull\tfalse\t\t0.9038068796506872\tnull\t0\t\t\tnull\tnull\t1970-01-01T05:50:00.000000Z\t0\t
                null\tnull\tfalse\t\t0.13450170570900255\tnull\t0\t\t\tnull\tnull\t1970-01-01T06:06:40.000000Z\t0\t
                null\tnull\tfalse\t\t0.8912587536603974\tnull\t0\t\t\tnull\tnull\t1970-01-01T06:23:20.000000Z\t0\t
                null\tnull\tfalse\t\t0.9755263540567968\tnull\t0\t\t\tnull\tnull\t1970-01-01T06:40:00.000000Z\t0\t
                null\tnull\tfalse\t\t0.26922103479744897\tnull\t0\t\t\tnull\tnull\t1970-01-01T06:56:40.000000Z\t0\t
                null\tnull\tfalse\t\t0.4138164748227684\tnull\t0\t\t\tnull\tnull\t1970-01-01T07:13:20.000000Z\t0\t
                null\tnull\tfalse\t\t0.5522494170511608\tnull\t0\t\t\tnull\tnull\t1970-01-01T07:30:00.000000Z\t0\t
                null\tnull\tfalse\t\t0.2459345277606021\tnull\t0\t\t\tnull\tnull\t1970-01-01T07:46:40.000000Z\t0\t
                null\tnull\tfalse\t\tnull\tnull\t0\t\t\tnull\tnull\t1970-01-01T08:03:20.000000Z\t0\t
                """;

        assertMemoryLeak(() -> testInsertAsSelect(
                expectedData,
                "create table x (a INT, b INT, c BOOLEAN, d STRING, e DOUBLE, f FLOAT, g SHORT, j TIMESTAMP, k SYMBOL, l LONG, m LONG, n TIMESTAMP, o BYTE, p BINARY)",
                "insert into x (e,n)" +
                        "select" +
                        " rnd_double(2)," +
                        " timestamp_sequence(0, 1000000000)" +
                        " from long_sequence(30)",
                "x"
        ));
    }

    @Test
    public void testInsertAsSelectColumnSubset2() throws Exception {
        String expectedData = """
                a\tb\tc\td\te\tf\tg\tj\tk\tl\tm\tn\to\tp
                null\tnull\tfalse\t\t0.8043224099968393\tnull\t-13027\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.2845577791213847\tnull\t21015\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.9344604857394011\tnull\t-5356\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.7905675319675964\tnull\t-19832\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.8899286912289663\tnull\t23922\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\tnull\tnull\t31987\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.4621835429127854\tnull\t-4472\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.8072372233384567\tnull\t4924\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.6276954028373309\tnull\t-11679\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.7094360487171202\tnull\t-12348\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.1985581797355932\tnull\t-8877\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.5249321062686694\tnull\t13182\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\tnull\tnull\t2056\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.21583224269349388\tnull\t12941\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.8146807944500559\tnull\t-5176\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.12503042190293423\tnull\t-7976\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.9687423276940171\tnull\t15926\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.6700476391801052\tnull\t2276\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.9755263540567968\tnull\t5639\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.810161274171258\tnull\t-391\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.3762501709498378\tnull\t-30933\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.2459345277606021\tnull\t20366\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.975019885372507\tnull\t-3567\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.4900510449885239\tnull\t3428\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\tnull\tnull\t29978\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.04142812470232493\tnull\t-19136\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.7997733229967019\tnull\t-21442\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.6590341607692226\tnull\t-2018\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.17370570324289436\tnull\t9478\t\t\tnull\tnull\t\t0\t
                null\tnull\tfalse\t\t0.04645849844580874\tnull\t6093\t\t\tnull\tnull\t\t0\t
                """;

        assertMemoryLeak(() -> testInsertAsSelect(
                expectedData,
                "create table x (a INT, b INT, c BOOLEAN, d STRING, e DOUBLE, f FLOAT, g SHORT, j TIMESTAMP, k SYMBOL, l LONG, m LONG, n TIMESTAMP, o BYTE, p BINARY)",
                "insert into x (e,g)" +
                        "select" +
                        " rnd_double(2)," +
                        " rnd_short()" +
                        " from long_sequence(30)",
                "x"
        ));
    }

    @Test
    public void testInsertAsSelectConvertible1() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelect(
                """
                        a\tb
                        -1148479920\tJWCPS
                        592859671\tYRXPE
                        806715481\tRXGZS
                        1904508147\tXIBBT
                        -85170055\tGWFFY
                        -1715058769\tEYYQE
                        -2119387831\tHFOWL
                        -938514914\tXYSBE
                        -461611463\tOJSHR
                        -1272693194\tDRQQU
                        -2144581835\tFJGET
                        -296610933\tSZSRY
                        1637847416\tBVTMH
                        1627393380\tOZZVD
                        -372268574\tMYICC
                        -661194722\tOUICW
                        -1201923128\tGHVUV
                        -1950552842\tOTSED
                        -916132123\tCTGQO
                        659736535\tXWCKY
                        -2075675260\tUWDSW
                        1060917944\tSHOLN
                        -1966408995\tIQBZX
                        2124174232\tVIKJS
                        -2088317486\tSUQSR
                        1245795385\tKVVSJ
                        116799613\tIPHZE
                        359345889\tHVLTO
                        -640305320\tJUMLG
                        2011884585\tMLLEO
                        """,
                "create table x (a INT, b SYMBOL)",
                "insert into x " +
                        "select" +
                        " rnd_int()," +
                        " rnd_str(5,5,0)" +
                        " from long_sequence(30)",
                "x"
        ));
    }

    @Test
    public void testInsertAsSelectConvertible2() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelect(
                """
                        b\ta
                        -2144581835\tSBEOUOJSH
                        -1162267908\tUEDRQQU
                        -1575135393\tHYRXPEH
                        326010667\t
                        -1870444467\tSBEOUOJSH
                        1637847416\tUEDRQQU
                        -1533414895\tTJWCPS
                        -1515787781\tBBTGPGWF
                        1920890138\tTJWCPS
                        -1538602195\tSBEOUOJSH
                        -235358133\tRXGZSXUX
                        -10505757\tHYRXPEH
                        -661194722\tYUDEYYQEHB
                        1196016669\t
                        -1566901076\t
                        -1201923128\t
                        1876812930\tFOWLPDX
                        -1424048819\tRXGZSXUX
                        1234796102\t
                        -45567293\tUEDRQQU
                        -89906802\t
                        -998315423\tYUDEYYQEHB
                        -1794809330\tHYRXPEH
                        659736535\t
                        852921272\tSBEOUOJSH
                        """,
                "create table x (b INT, a STRING)",
                "insert into x (b,a)" +
                        "select" +
                        " rnd_int()," +
                        " rnd_symbol(8,6,10,2)" +
                        " from long_sequence(25)",
                "x"
        ));
    }

    @Test
    public void testInsertAsSelectConvertibleList1() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelect(
                """
                        a\tb\tn
                        JWCPS\t-1148479920\t
                        YRXPE\t592859671\t
                        RXGZS\t806715481\t
                        XIBBT\t1904508147\t
                        GWFFY\t-85170055\t
                        EYYQE\t-1715058769\t
                        HFOWL\t-2119387831\t
                        XYSBE\t-938514914\t
                        OJSHR\t-461611463\t
                        DRQQU\t-1272693194\t
                        FJGET\t-2144581835\t
                        SZSRY\t-296610933\t
                        BVTMH\t1637847416\t
                        OZZVD\t1627393380\t
                        MYICC\t-372268574\t
                        OUICW\t-661194722\t
                        GHVUV\t-1201923128\t
                        OTSED\t-1950552842\t
                        CTGQO\t-916132123\t
                        XWCKY\t659736535\t
                        UWDSW\t-2075675260\t
                        SHOLN\t1060917944\t
                        IQBZX\t-1966408995\t
                        VIKJS\t2124174232\t
                        SUQSR\t-2088317486\t
                        KVVSJ\t1245795385\t
                        IPHZE\t116799613\t
                        HVLTO\t359345889\t
                        JUMLG\t-640305320\t
                        MLLEO\t2011884585\t
                        """,
                "create table x (a SYMBOL, b INT, n TIMESTAMP)",
                "insert into x (b,a)" +
                        "select" +
                        " rnd_int()," +
                        " rnd_str(5,5,0)" +
                        " from long_sequence(30)",
                "x"
        ));
    }

    @Test
    public void testInsertAsSelectConvertibleList2() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelect(
                """
                        a\tb\tn
                        SBEOUOJSH\t-2144581835\t
                        UEDRQQU\t-1162267908\t
                        HYRXPEH\t-1575135393\t
                        \t326010667\t
                        SBEOUOJSH\t-1870444467\t
                        UEDRQQU\t1637847416\t
                        TJWCPS\t-1533414895\t
                        BBTGPGWF\t-1515787781\t
                        TJWCPS\t1920890138\t
                        SBEOUOJSH\t-1538602195\t
                        RXGZSXUX\t-235358133\t
                        HYRXPEH\t-10505757\t
                        YUDEYYQEHB\t-661194722\t
                        \t1196016669\t
                        \t-1566901076\t
                        \t-1201923128\t
                        FOWLPDX\t1876812930\t
                        RXGZSXUX\t-1424048819\t
                        \t1234796102\t
                        UEDRQQU\t-45567293\t
                        \t-89906802\t
                        YUDEYYQEHB\t-998315423\t
                        HYRXPEH\t-1794809330\t
                        \t659736535\t
                        SBEOUOJSH\t852921272\t
                        YUDEYYQEHB\t-1172180184\t
                        SBEOUOJSH\t1254404167\t
                        FOWLPDX\t-1768335227\t
                        \t1060917944\t
                        \t2060263242\t
                        """,
                "create table x (a STRING, b INT, n TIMESTAMP)",
                "insert into x (b,a)" +
                        "select" +
                        " rnd_int()," +
                        " rnd_symbol(8,6,10,2)" +
                        " from long_sequence(30)",
                "x"
        ));
    }

    @Test
    public void testInsertAsSelectDuplicateColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE tab (" +
                            "  ts TIMESTAMP, " +
                            "  x INT" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );

            engine.releaseAllWriters();

            assertQuery("insert into tab ( x, 'X', ts ) values ( 7, 10, 11 )")
                    .noLeakCheck()
                    .fails(21, "Duplicate column [name=X]");
        });
    }

    @Test
    public void testInsertAsSelectDuplicateColumnNonAscii() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE tabula (" +
                            "  ts TIMESTAMP, " +
                            "  龜 INT" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );

            engine.releaseAllWriters();

            assertQuery("insert into tabula ( 龜, '龜', ts ) values ( 7, 10, 11 )")
                    .noLeakCheck()
                    .fails(24, "Duplicate column [name=龜]");
        });
    }

    @Test
    public void testInsertAsSelectFewerSelectColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y as (select x, cast(2*((x-1)/2) as int)+2 m, abs(rnd_int() % 100) b from long_sequence(10))");
            try {
                assertExceptionNoLeakCheck("insert into y select cast(2*((x-1+10)/2) as int)+2 m, abs(rnd_int() % 100) b from long_sequence(6)");
            } catch (SqlException e) {
                Assert.assertEquals(14, e.getPosition());
                Assert.assertTrue(Chars.contains(e.getFlyweightMessage(), "not enough"));
            }
        });
    }

    @Test
    public void testInsertAsSelectInconvertible1() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelectError(
                "create table x (a INT, b INT)",
                "insert into x " +
                        "select" +
                        " rnd_int()," +
                        " rnd_date( to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 0)" +
                        " from long_sequence(30)",
                "inconvertible value"
        ));
    }

    @Test
    public void testInsertAsSelectInconvertible2() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelectError(
                "create table x (a INT, b BYTE)",
                "insert into x " +
                        "select" +
                        " rnd_int()," +
                        " rnd_char()" +
                        " from long_sequence(30)",
                "inconvertible value: T [CHAR -> BYTE]"
        ));
    }

    @Test
    public void testInsertAsSelectInconvertibleList1() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelectError(
                "create table x (a INT, b INT, n TIMESTAMP)",
                "insert into x (b,a)" +
                        "select" +
                        " rnd_int()," +
                        " rnd_date( to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 0)" +
                        " from long_sequence(30)",
                0,
                "inconvertible value"
        ));
    }

    @Test
    public void testInsertAsSelectInconvertibleList2() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelectError(
                "create table x (a BYTE, b INT, n TIMESTAMP)",
                "insert into x (b,a)" +
                        "select" +
                        " rnd_int()," +
                        " rnd_char()" +
                        " from long_sequence(30)",
                "inconvertible value: T [CHAR -> BYTE]"
        ));
    }

    @Test
    public void testInsertAsSelectInconvertibleList3() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelectError(
                "create table x (a BYTE, b INT, n TIMESTAMP)",
                "insert into x (b,a)" +
                        "select" +
                        " rnd_int()," +
                        " rnd_char()" +
                        " from long_sequence(30)",
                "inconvertible value: T [CHAR -> BYTE]"
        ));
    }

    @Test
    public void testInsertAsSelectInconvertibleList4() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelectError(
                "create table x (a DATE, b INT, n TIMESTAMP)",
                "insert into x (b,a)" +
                        "select" +
                        " rnd_int()," +
                        " rnd_double(2)" +
                        " from long_sequence(30)",
                17,
                "inconvertible types: DOUBLE -> DATE [from=rnd_double, to=a]"
        ));
    }

    @Test
    public void testInsertAsSelectInconvertibleList5() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelectError(
                "create table x (a FLOAT, b INT, n TIMESTAMP)",
                "insert into x (b,a)" +
                        "select" +
                        " rnd_int()," +
                        " rnd_str(5,5,0)" +
                        " from long_sequence(30)",
                "inconvertible value: `JWCPS` [STRING -> FLOAT]"
        ));
    }

    @Test
    public void testInsertAsSelectInvalidColumn() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelectError(
                "create table x (aux1 INT, b INT)",
                "insert into x (aux1,blast)" +
                        "select" +
                        " rnd_int()," +
                        " rnd_long()" +
                        " from long_sequence(30)",
                20,
                "Invalid column: blast"
        ));
    }

    @Test
    public void testInsertAsSelectPersistentIOError() throws Exception {
        AtomicBoolean inError = new AtomicBoolean(true);

        FilesFacade ff = new TestFilesFacadeImpl() {
            int pageCount = 0;

            @Override
            public long getMapPageSize() {
                return getPageSize();
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (inError.get() && pageCount++ > 12) {
                    return -1;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }
        };

        assertInsertAsSelectIOError(inError, ff);
    }

    @Test
    public void testInsertNullSymbolWithIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE symbolic_index (s SYMBOL INDEX)", sqlExecutionContext);
            execute("INSERT INTO symbolic_index VALUES ('123456')");
            execute("INSERT INTO symbolic_index VALUES ('1')");
            execute("INSERT INTO symbolic_index VALUES ('')"); // not null
            execute("INSERT INTO symbolic_index VALUES (NULL)"); // null

            assertQuery("symbolic_index")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n\n");
            assertQuery("symbolic_index WHERE s = ''")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index WHERE s = NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index WHERE s IS NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index WHERE s != ''")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index WHERE s != NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index WHERE s IS NOT NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index WHERE '' = s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index WHERE NULL = s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index WHERE '' != s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index WHERE NULL != s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
        });
    }

    @Test
    public void testInsertAsSelectTableNotFound() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelectError(
                null,
                "insert into x (e,n)" +
                        "select" +
                        " rnd_double(2)," +
                        " timestamp_sequence(0, 1000000000)" +
                        " from long_sequence(30)",
                12,
                "table does not exist [table=x]"
        ));
    }

    @Test
    public void testInsertAsSelectTemporaryIOError() throws Exception {
        AtomicBoolean inError = new AtomicBoolean(true);

        FilesFacade ff = new TestFilesFacadeImpl() {
            int pageCount = 0;

            @Override
            public long getMapPageSize() {
                return getPageSize();
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (inError.get() && pageCount++ == 15) {
                    return -1;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }
        };

        assertInsertAsSelectIOError(inError, ff);
    }

    @Test
    public void testInsertAsSelectTimestampNotSelected() throws Exception {
        assertMemoryLeak(() -> testInsertAsSelectError(
                "create table x (a INT, b INT, n TIMESTAMP) timestamp(n)",
                "insert into x (b,a)" +
                        "select" +
                        " rnd_int()," +
                        " rnd_int()" +
                        " from long_sequence(30)",
                12,
                "select clause must provide timestamp column"
        ));
    }

    @Test
    public void testInsertFromStringToLong256() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select rnd_long256 v from long_sequence(1000))", sqlExecutionContext);
            execute("create table l256(v long256)", sqlExecutionContext);
            execute("insert into l256 select * from t", sqlExecutionContext);
            if (configuration.getWalEnabledDefault()) {
                drainWalQueue();
            }
            String expected = """
                    v
                    0xd29b84cdf070d2247559d6d5f9ed17242a1c9ad2bbc87e8041738668eaea02fa
                    0xc3fd21defa26f6555ab5573037d8a34872a8be1517a17fd4e43cb3b6894fc88c
                    0xc78d67954cb7866695b5e08df69df8819fc909a43f149089c143a3bb982af031
                    0x6ddedcf7415306f799ce31489578cac77b0ec57771d6e9f27c517f53d504487d
                    0xa38b2ad7fbc79d366f9b5d1b162ba472613f1eb5f98a2df86a7f0ebbd1d28a95
                    """;
            assertQuery("t limit -5")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("l256 limit -5")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testInsertGeoHashBitsLiteralNotBits() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select geohash from geohash")
                    .ddl("create table geohash (geohash geohash(5b))")
                    .expectSize()
                    .noLeakCheck()
                    .returns("geohash\n");
            try {
                execute("insert into geohash values(##11211)");
                Assert.fail();
            } catch (SqlException e) {
                Assert.assertEquals(27, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid constant: ##11211");
            }
        });
    }

    @Test
    public void testInsertGeoHashBitsLiteralTooFewBits() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select geohash from geohash")
                    .ddl("create table geohash (geohash geohash(6b))")
                    .expectSize()
                    .noLeakCheck()
                    .returns("geohash\n");
            try {
                execute("insert into geohash values(##10001)");
                Assert.fail();
            } catch (SqlException e) {
                Assert.assertEquals(27, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible types: GEOHASH(1c) -> GEOHASH(6b) [from=##10001, to=geohash]");
            }
        });
    }

    @Test
    public void testInsertGeoHashByteSizedStorage1() throws Exception {
        testGeoHashWithBits(
                "1c",
                "'s'",
                """
                        geohash
                        s
                        """
        );
    }

    @Test
    public void testInsertGeoHashByteSizedStorage2() throws Exception {
        testGeoHashWithBits(
                "4b",
                "cast('s' as geohash(4b))",
                """
                        geohash
                        1100
                        """
        );
    }

    @Test
    public void testInsertGeoHashByteSizedStorage3() throws Exception {
        testGeoHashWithBits(
                "6b",
                "##100011",
                """
                        geohash
                        100011
                        """
        );
    }

    @Test
    public void testInsertGeoHashByteSizedStorage4() throws Exception {
        testGeoHashWithBits(
                "3b",
                "##100011",
                """
                        geohash
                        100
                        """
        );
    }

    @Test
    public void testInsertGeoHashCharsLiteral() throws Exception {
        testGeoHashWithBits(
                "8c",
                "#sp052w92p1p8",
                """
                        geohash
                        sp052w92
                        """
        );
    }

    @Test
    public void testInsertGeoHashCharsLiteralWithBits1() throws Exception {
        testGeoHashWithBits(
                "8c",
                "#sp052w92p1p8/40",
                """
                        geohash
                        sp052w92
                        """
        );
    }

    @Test
    public void testInsertGeoHashCharsLiteralWithBits2() throws Exception {
        testGeoHashWithBits(
                "2b",
                "#0/2",
                """
                        geohash
                        00
                        """
        );
    }

    @Test
    public void testInsertGeoHashCharsLiteralWithBits3() throws Exception {
        testGeoHashWithBits(
                "9b",
                "#100/9",
                """
                        geohash
                        000010000
                        """
        );
    }

    @Test
    public void testInsertGeoHashCharsLiteralWithBits4() throws Exception {
        testGeoHashWithBits(
                "5b",
                "#1",
                """
                        geohash
                        1
                        """
        );
    }

    @Test
    public void testInsertGeoHashCharsLiteralWithBits5() throws Exception {
        testGeoHashWithBits(
                "4b",
                "#1/4",
                """
                        geohash
                        0000
                        """
        );
    }

    @Test
    public void testInsertGeoHashCharsLiteralWithBits6() throws Exception {
        testGeoHashWithBits(
                "20b",
                "#1110",
                """
                        geohash
                        1110
                        """
        );
    }

    @Test
    public void testInsertLong256() throws Exception {
        assertQuery("long256")
                .ddl("create table long256 (long256 long256)")
                .expectSize()
                .mutateWith("insert into long256 values" +
                        "('0x6bbf0c833a5448baa23a0366d85079afc390e9837e67ac3f653076982d02dd3a')," +
                        "('0X6bbf0c833a5448baa23a0366d85079afc390e9837e67ac3f653076982d02dd3b')," +
                        "('6bbf0c833a5448baa23a0366d85079afc390e9837e67ac3f653076982d02dd3c')")
                .returns("long256\n", """
                        long256
                        0x6bbf0c833a5448baa23a0366d85079afc390e9837e67ac3f653076982d02dd3a
                        0x6bbf0c833a5448baa23a0366d85079afc390e9837e67ac3f653076982d02dd3b
                        0x6bbf0c833a5448baa23a0366d85079afc390e9837e67ac3f653076982d02dd3c
                        """);
    }

    @Test
    public void testInsertNullSymbolWithIndexFromAnotherTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE symbolic_index (s SYMBOL INDEX)", sqlExecutionContext);
            execute("INSERT INTO symbolic_index VALUES ('123456')");
            execute("INSERT INTO symbolic_index VALUES ('1')");
            execute("INSERT INTO symbolic_index VALUES ('')"); // not null
            execute("INSERT INTO symbolic_index VALUES (NULL)"); // null
            execute("CREATE TABLE symbolic_index_other AS (SELECT * FROM symbolic_index)", sqlExecutionContext);

            assertQuery("symbolic_index_other")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n\n");
            assertQuery("symbolic_index_other WHERE s = ''")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE s = NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE s IS NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE s != ''")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE s != NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE s IS NOT NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE '' = s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE NULL = s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE '' != s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE NULL != s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
        });
    }

    @Test
    public void testInsertNullSymbolWithoutIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE symbolic_index (s SYMBOL)", sqlExecutionContext);
            execute("INSERT INTO symbolic_index VALUES ('123456')");
            execute("INSERT INTO symbolic_index VALUES ('1')");
            execute("INSERT INTO symbolic_index VALUES ('')"); // not null
            execute("INSERT INTO symbolic_index VALUES (NULL)"); // null

            assertQuery("symbolic_index")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n\n");
            assertQuery("symbolic_index WHERE s = ''")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index WHERE s = NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index WHERE s IS NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index WHERE s != ''")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index WHERE s != NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index WHERE s IS NOT NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index WHERE '' = s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index WHERE NULL = s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index WHERE '' != s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index WHERE NULL != s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
        });
    }

    @Test
    public void testInsertNullSymbolWithoutIndexFromAnotherTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE symbolic_index (s SYMBOL)", sqlExecutionContext);
            execute("INSERT INTO symbolic_index VALUES ('123456')");
            execute("INSERT INTO symbolic_index VALUES ('1')");
            execute("INSERT INTO symbolic_index VALUES ('')"); // not null
            execute("INSERT INTO symbolic_index VALUES (NULL)"); // null
            execute("CREATE TABLE symbolic_index_other AS (SELECT * FROM symbolic_index)", sqlExecutionContext);

            assertQuery("symbolic_index_other")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n\n");
            assertQuery("symbolic_index_other WHERE s = ''")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE s = NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE s IS NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE s != ''")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE s != NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE s IS NOT NULL")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE '' = s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE NULL = s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n\n");
            assertQuery("symbolic_index_other WHERE '' != s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
            assertQuery("symbolic_index_other WHERE NULL != s")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("s\n123456\n1\n\n");
        });
    }

    @Test
    public void testInsertTimestampAsStr() throws Exception {
        final String expected = """
                ts
                2020-01-10T12:00:01.111143Z
                2020-01-10T15:00:01.000143Z
                2020-01-10T18:00:01.800000Z
                
                """;

        assertMemoryLeak(() -> {
            execute("create table xy (ts timestamp)");
            // execute insert with nanos - we expect the nanos to be truncated
            execute("insert into xy(ts) values ('2020-01-10T12:00:01.111143123Z')");

            // execute insert with micros
            execute("insert into xy(ts) values ('2020-01-10T15:00:01.000143Z')");

            // execute insert with millis
            execute("insert into xy(ts) values ('2020-01-10T18:00:01.800Z')");

            // insert null
            execute("insert into xy(ts) values (null)");

            // test bad format
            try {
                execute("insert into xy(ts) values ('2020-01-10T18:00:01.800Zz')");
                Assert.fail();
            } catch (ImplicitCastException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: `2020-01-10T18:00:01.800Zz` [STRING -> TIMESTAMP]");
            }

            assertQuery("xy")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns(expected);
        });
    }

    @Test
    public void testJoinWithDuplicateColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE t1 (" +
                            "  ts TIMESTAMP, " +
                            "  x INT" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );
            execute(
                    "CREATE TABLE t2 (" +
                            "  ts TIMESTAMP, " +
                            "  x INT" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );
            execute("INSERT INTO t1(ts, x) VALUES (1, 1)");
            execute("INSERT INTO t2(ts, x) VALUES (1, 2)");
            engine.releaseInactive();

            // wildcard aliases are created after all other aliases
            // a duplicate column may be produced while optimiser does not have info on other aliases
            // if this occurs, the column is renamed once we have full alias info for all columns and this error is avoided

            assertQuery("select t2.ts as \"TS\", t1.ts, t1.ts as ts1 from t1 asof join (select * from t2) t2;")
                    .noLeakCheck()
                    .timestamp("ts2")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            TS\tts2\tts1
                            1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000001Z
                            """);

            assertQuery("select t2.ts as \"TS\", t2.ts as \"ts1\", * from t1 asof join (select * from t2) t2;")
                    .noLeakCheck()
                    .timestamp("ts2")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            TS\tts1\tts2\tx\tts3\tx1
                            1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000001Z\t1\t1970-01-01T00:00:00.000001Z\t2
                            """);

            assertQuery("select t2.ts as \"TS\", t1.*, t2.ts \"ts1\" from t1 asof join (select * from t2) t2;")
                    .noLeakCheck()
                    .timestamp("ts1")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            TS\tts1\tx\tts11
                            1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000001Z\t1\t1970-01-01T00:00:00.000001Z
                            """);

            assertQuery("select t2.ts as \"TS\", t1.*, t2.ts ts1 from t1 asof join (select * from t2) t2;")
                    .noLeakCheck()
                    .timestamp("ts1")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            TS\tts1\tx\tts11
                            1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000001Z\t1\t1970-01-01T00:00:00.000001Z
                            """);

            assertQuery("select t2.ts as TS, t1.*, t2.ts ts1 from t1 asof join (select * from t2) t2;")
                    .noLeakCheck()
                    .timestamp("ts1")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            TS\tts1\tx\tts11
                            1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000001Z\t1\t1970-01-01T00:00:00.000001Z
                            """);
        });
    }

    @Test
    public void testLargeQueryDoesntHitIncreasedMaxRecursionLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades (symbol symbol, timestamp timestamp) timestamp(timestamp)");

            assertQuery("WITH Y AS (SELECT * FROM trades WHERE symbol='BTC-USD')," +
                    "X AS (SELECT * FROM ((Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y LT JOIN (Y) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol) ON symbol))  " +
                    "WHERE date_trunc('day', timestamp) = date_trunc('day', timestamp111111111111111111111111111111111111111111))\n" +
                    "SELECT * FROM X")
                    // returnsOnce(): this 42-way LT self-join is a recursion-limit smoke test whose factory
                    // keeps >64 KiB of buffers after close, so the full returns() battery's factory-memory
                    // check fails. returnsOnce() does a single pass and frees the factory at once.
                    .noLeakCheck()
                    .returnsOnce("symbol\ttimestamp\tsymbol1\ttimestamp1\tsymbol11\ttimestamp11\tsymbol111\ttimestamp111\tsymbol1111\ttimestamp1111\tsymbol11111\ttimestamp11111\tsymbol111111\ttimestamp111111\tsymbol1111111\ttimestamp1111111\tsymbol11111111\ttimestamp11111111\tsymbol111111111\ttimestamp111111111\tsymbol1111111111\ttimestamp1111111111\tsymbol11111111111\ttimestamp11111111111\tsymbol111111111111\ttimestamp111111111111\tsymbol1111111111111\ttimestamp1111111111111\tsymbol11111111111111\ttimestamp11111111111111\tsymbol111111111111111\ttimestamp111111111111111\tsymbol1111111111111111\ttimestamp1111111111111111\tsymbol11111111111111111\ttimestamp11111111111111111\tsymbol111111111111111111\ttimestamp111111111111111111\tsymbol1111111111111111111\ttimestamp1111111111111111111\tsymbol11111111111111111111\ttimestamp11111111111111111111\tsymbol111111111111111111111\ttimestamp111111111111111111111\tsymbol1111111111111111111111\ttimestamp1111111111111111111111\tsymbol11111111111111111111111\ttimestamp11111111111111111111111\tsymbol111111111111111111111111\ttimestamp111111111111111111111111\tsymbol1111111111111111111111111\ttimestamp1111111111111111111111111\tsymbol11111111111111111111111111\ttimestamp11111111111111111111111111\tsymbol111111111111111111111111111\ttimestamp111111111111111111111111111\tsymbol1111111111111111111111111111\ttimestamp1111111111111111111111111111\tsymbol11111111111111111111111111111\ttimestamp11111111111111111111111111111\tsymbol111111111111111111111111111111\ttimestamp111111111111111111111111111111\tsymbol1111111111111111111111111111111\ttimestamp1111111111111111111111111111111\tsymbol11111111111111111111111111111111\ttimestamp11111111111111111111111111111111\tsymbol111111111111111111111111111111111\ttimestamp111111111111111111111111111111111\tsymbol1111111111111111111111111111111111\ttimestamp1111111111111111111111111111111111\tsymbol11111111111111111111111111111111111\ttimestamp11111111111111111111111111111111111\tsymbol111111111111111111111111111111111111\ttimestamp111111111111111111111111111111111111\tsymbol1111111111111111111111111111111111111\ttimestamp1111111111111111111111111111111111111\tsymbol11111111111111111111111111111111111111\ttimestamp11111111111111111111111111111111111111\tsymbol111111111111111111111111111111111111111\ttimestamp111111111111111111111111111111111111111\tsymbol1111111111111111111111111111111111111111\ttimestamp1111111111111111111111111111111111111111\tsymbol11111111111111111111111111111111111111111\ttimestamp11111111111111111111111111111111111111111\tsymbol111111111111111111111111111111111111111111\ttimestamp111111111111111111111111111111111111111111\n");
        });
    }

    @Test
    public void testRebuildIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rebuild_index as (select rnd_symbol('1', '2', '33', '44') sym, x from long_sequence(15)), index(sym)");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            execute("reindex table rebuild_index column sym lock exclusive");
            assertQuery("select * from rebuild_index where sym = '1'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            sym\tx
                            1\t1
                            1\t10
                            1\t11
                            1\t12
                            """);
        });
    }

    @Test
    public void testRebuildIndexInPartition() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rebuild_index as (" +
                    "select rnd_symbol('1', '2', '33', '44') sym, x, timestamp_sequence(0, 12*60*60*1000000L) ts " +
                    "from long_sequence(15)" +
                    "), index(sym) timestamp(ts)");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            execute("reindex table rebuild_index column sym partition '1970-01-02' lock exclusive");
            assertQuery("select * from rebuild_index where sym = '1'")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            sym\tx\tts
                            1\t1\t1970-01-01T00:00:00.000000Z
                            1\t10\t1970-01-05T12:00:00.000000Z
                            1\t11\t1970-01-06T00:00:00.000000Z
                            1\t12\t1970-01-06T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testLeftJoinPostMetadata() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab ( created timestamp, value long ) timestamp(created) ");
            execute("insert into tab values (0, 0), (1, 1)");

            String query = "SELECT count(1) FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 0) as T1 " +
                    "LEFT OUTER JOIN tab as T2 ON T1.created<T2.created " +
                    "LEFT OUTER JOIN tab as T3 ON T2.created=T3.created " +
                    "WHERE T2.created IN (NOW(),NOW()) ";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsPlan("""
                            Count
                                Filter filter: T1.created<T2.created
                                    Cross Join
                                        Hash Left Outer Join Light
                                          condition: T3.created=T2.created
                                            Async Filter workers: 1
                                              filter: created in [now(),now()]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                                        Limit value: 0 skip-rows-max: 0 take-rows-max: 0
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab
                            """);

            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testLeftJoinReorder() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab ( created timestamp, value long ) timestamp(created) ");
            execute("insert into tab values (0, 0), (1, 1), (2,2)");

            String query1 = "SELECT T1.created FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT -1) as T1 " +
                    "LEFT OUTER JOIN tab as T2 ON T1.created<T2.created " +
                    "WHERE T2.created is null or T2.created::long > 0";

            assertQuery(query1)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Filter filter: (null=T2.created or 0<T2.created::long)
                                    Nested Loop Left Join
                                      filter: T1.created<T2.created
                                        Limit value: -1 skip-rows: 2 take-rows: 1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tab
                            """);

            assertQuery(query1)
                    .timestamp("created")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            created
                            1970-01-01T00:00:00.000002Z
                            """);

            assertQuery("SELECT * FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT -1) as T1 " +
                    "LEFT OUTER JOIN tab as T2 ON T1.value::string ~ '[0-9]'  " +
                    "WHERE T2.created is null or T2.created::long > 0")
                    .timestamp("created")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            created\tvalue\tcreated1\tvalue1
                            1970-01-01T00:00:00.000002Z\t2\t1970-01-01T00:00:00.000001Z\t1
                            1970-01-01T00:00:00.000002Z\t2\t1970-01-01T00:00:00.000002Z\t2
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "LEFT JOIN tab as T2 ON T1.created<T2.created " +
                    "LEFT JOIN tab as T3 ON T2.created<T3.created " +
                    "WHERE T2.created::long > 0")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            0\t1\t2
                            0\t2\tnull
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "LEFT JOIN tab as T2 ON T1.created<T2.created " +
                    "LEFT JOIN tab as T3 ON T2.created=T3.created and T2.value - T3.value = 0")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            0\t1\t1
                            0\t2\t2
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "LEFT JOIN tab as T2 ON T1.created<T2.created " +
                    "LEFT JOIN tab as T3 ON T2.created=T3.created and T2.value = 2 ")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            0\t1\tnull
                            0\t2\t2
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "LEFT JOIN tab as T2 ON T1.created<T2.created " +
                    "LEFT JOIN tab as T3 ON T2.created=T3.created and T3.value = 1 ")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            0\t1\t1
                            0\t2\tnull
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "LEFT JOIN tab as T2 ON T1.created<T2.created " +
                    "LEFT JOIN tab as T3 ON T2.created=T3.created and T1.value = 0 ")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            0\t1\t1
                            0\t2\t2
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "LEFT JOIN tab as T2 ON T1.created<T2.created " +
                    "LEFT JOIN tab as T3 ON T2.created=T3.created and 1=1 ")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            0\t1\t1
                            0\t2\t2
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "LEFT JOIN tab as T2 ON T1.created<T2.created " +
                    "LEFT JOIN tab as T3 ON T2.created=T3.created and T1.created = T1.created ")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            0\t1\t1
                            0\t2\t2
                            """);

            String query3 = "SELECT T1.value, T2.value, T3.value, T4.value " +
                    "FROM (SELECT *  FROM tab limit 2) as T1 " +
                    "LEFT JOIN tab as T2 ON T1.created<T2.created " +
                    "LEFT JOIN (select * from tab limit 3) as T3 ON T2.created=T3.created " +
                    "LEFT JOIN (select * from tab limit 4) as T4 ON T3.created<T4.created " +
                    "WHERE T4.created is null";

            assertQuery(query3)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Filter filter: null=T4.created
                                    Nested Loop Left Join
                                      filter: T3.created<T4.created
                                      memoKeys: [T3.created]
                                        Hash Left Outer Join Light
                                          condition: T3.created=T2.created
                                            Nested Loop Left Join
                                              filter: T1.created<T2.created
                                                Limit value: 2 skip-rows: 0 take-rows: 2
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: tab
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                                            Hash
                                                Limit value: 3 skip-rows: 0 take-rows: 3
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: tab
                                        Limit value: 4 skip-rows: 0 take-rows: 3
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab
                            """);

            assertQuery(query3)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2\tvalue3
                            0\t2\t2\tnull
                            1\t2\t2\tnull
                            """);
        });
    }

    @Test
    public void testListEmptyArgs() throws Exception {
        assertQuery("select list() from long_sequence(1)")
                .fails(7, "no arguments provided");
    }

    @Test
    public void testNonEqualityJoinCondition() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab ( created timestamp, value long ) timestamp(created) ");
            execute("insert into tab values (0, 0), (1, 1)");

            assertQuery("SELECT " +
                    "  count(*) " +
                    "FROM " +
                    "  tab as T1 " +
                    "  JOIN tab as T2 ON T1.created < T2.created " +
                    "  JOIN tab as T3 ON T2.created = T3.created")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            count
                            1
                            """);

            assertQuery("SELECT " +
                    "  count(*) " +
                    "FROM " +
                    "  tab as T1 " +
                    "  JOIN tab as T2 ON T1.created < T2.created " +
                    "  JOIN tab as T3 ON T2.value = T3.value")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            count
                            1
                            """);
        });
    }

    @Test
    public void testOrderByDouble() throws Exception {
        assertQuery("select * from x order by d desc")
                .ddl("create table x as (select (6-x)::double d from long_sequence(5) union all select null)")
                .expectSize()
                .returns("""
                        d
                        5.0
                        4.0
                        3.0
                        2.0
                        1.0
                        null
                        """);
    }

    @Test
    public void testOrderByEmptyIdentifier() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select 1 from long_sequence(1) order by ''")
                    .noLeakCheck()
                    .fails(40, "non-empty literal or expression expected");
            assertQuery("select 1 from long_sequence(1) order by \"\"")
                    .noLeakCheck()
                    .fails(40, "non-empty literal or expression expected");
        });
    }

    @Test
    public void testOrderByFloat() throws Exception {
        assertQuery("select * from x order by f desc")
                .ddl("create table x as (select (6-x)::float f from long_sequence(5) union all select null::float)")
                .expectSize()
                .returns("""
                        f
                        5.0
                        4.0
                        3.0
                        2.0
                        1.0
                        null
                        """);
    }

    @Test
    public void testOrderGroupByTokensCanBeQuoted1() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE trigonometry AS " +
                            "(SELECT" +
                            "     rnd_int(-180, 180, 1) * 1.0 angle_rad," +
                            "     rnd_symbol('A', 'B', 'C') sym," +
                            "     rnd_double() sine" +
                            " FROM long_sequence(1000)" +
                            ")", sqlExecutionContext
            );
            assertQuery("SELECT" +
                    "    sym AS 'sym'," +
                    "    avg(angle_rad) AS avg_angle_rad," +
                    "    sum(sine) AS 'SUM(sine)' " +
                    "FROM trigonometry " +
                    "GROUP BY sym " +
                    "ORDER BY 'prefix' || sym, \"SUM(sine)\" DESC " +
                    "LIMIT 1000")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sym\tavg_angle_rad\tSUM(sine)
                            A\t-1.95703125\t168.46508050039918
                            B\t11.255060728744938\t183.76121842808922
                            C\t-0.888030888030888\t164.8875613340687
                            """);
        });
    }

    @Test
    public void testOrderGroupByTokensCanBeQuoted2() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE trigonometry AS " +
                            "(SELECT" +
                            "     rnd_int(-180, 180, 1) * 1.0 angle_rad," +
                            "     rnd_symbol('A', 'B', 'C') sym," +
                            "     rnd_double() sine" +
                            " FROM long_sequence(1000)" +
                            ")", sqlExecutionContext
            );
            assertQuery("SELECT" +
                    "    sym AS 'sym'," +
                    "    avg(angle_rad) AS avg_angle_rad," +
                    "    sum(sine) AS \"SUM(sine)\" " +
                    "FROM trigonometry " +
                    "GROUP BY sym " +
                    "ORDER BY 'prefix' || sym, \"SUM(sine)\" DESC " +
                    "LIMIT 1000")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sym\tavg_angle_rad\tSUM(sine)
                            A\t-1.95703125\t168.46508050039918
                            B\t11.255060728744938\t183.76121842808922
                            C\t-0.888030888030888\t164.8875613340687
                            """);
        });
    }

    @Test
    public void testProjectionConstantCastOverflowDoesNotLeakInnerFactory() throws Exception {
        // The DECIMAL cast in the projection constant-folds at compile time and
        // throws ImplicitCastException when the literal does not fit. The inner
        // factory tree -- including the AsyncFiltered factory's PageFrameSequence
        // and its native buffers -- was leaking because the virtual-projection
        // codegen caught only SqlException | CairoException and
        // ImplicitCastException is a plain RuntimeException.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (10, '2024-01-01T00:00:00.000000Z')," +
                    " (20, '2024-01-01T00:00:01.000000Z')");
            for (int i = 0; i < 50; i++) {
                try {
                    engine.select("SELECT (-1234567L)::DECIMAL(4,2) FROM t WHERE s > 5", sqlExecutionContext)
                            .close();
                    Assert.fail("expected ImplicitCastException");
                } catch (ImplicitCastException expected) {
                }
            }
        });
    }

    @Test
    public void testRaceToCreateEmptyTable() throws Exception {
        AtomicInteger index = new AtomicInteger();
        AtomicInteger success = new AtomicInteger();

        assertMemoryLeak(() -> {
            for (int i = 0; i < 50; i++) {
                CyclicBarrier barrier = new CyclicBarrier(2);
                CountDownLatch haltLatch = new CountDownLatch(2);

                index.set(-1);
                success.set(0);

                LOG.info().$("create race [i=").$(i).$(']').$();

                new Thread(() -> {
                    try {
                        barrier.await();
                        execute("create table x (a INT, b FLOAT)");
                        index.set(0);
                        success.incrementAndGet();
                    } catch (Exception ignore) {
                        // useful for debugging
                        // e.printStackTrace();
                    } finally {
                        Path.clearThreadLocals();
                        haltLatch.countDown();
                    }
                }).start();

                new Thread(() -> {
                    try {
                        barrier.await();
                        execute("create table x (a STRING, b DOUBLE)");
                        index.set(1);
                        success.incrementAndGet();
                    } catch (Exception ignore) {
                        // e.printStackTrace();
                    } finally {
                        Path.clearThreadLocals();
                        haltLatch.countDown();
                    }
                }).start();

                Assert.assertTrue(haltLatch.await(30, TimeUnit.SECONDS));

                Assert.assertEquals(1, success.get());
                Assert.assertNotEquals(-1, index.get());

                TableToken tt;
                try (TableReader reader = getReader("x")) {
                    tt = reader.getTableToken();
                    sink.clear();
                    reader.getMetadata().toJson(sink);
                    if (index.get() == 0) {
                        TestUtils.assertEquals("{\"columnCount\":2,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"INT\"},{\"index\":1,\"name\":\"b\",\"type\":\"FLOAT\"}],\"timestampIndex\":-1}", sink);
                    } else {
                        TestUtils.assertEquals("{\"columnCount\":2,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"STRING\"},{\"index\":1,\"name\":\"b\",\"type\":\"DOUBLE\"}],\"timestampIndex\":-1}", sink);
                    }
                }
                engine.dropTableOrViewOrMatView(path, tt);
            }
        });
    }

    private static void assertFirstLastTimestampCursor(RecordCursorFactory factory, String expectedTs) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            sink.clear();
            Assert.assertTrue(cursor.hasNext());
            sink.putISODate(cursor.getRecord().getTimestamp(0));
            TestUtils.assertEquals(expectedTs, sink);
            Assert.assertFalse(cursor.hasNext());
        }
    }

    private static void assertFirstLastTimestampPlanOutOfDate(RecordCursorFactory factory) throws Exception {
        try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
            Assert.fail("stale plan ran");
        } catch (TableReferenceOutOfDateException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "cached query plan cannot be used because table schema has changed");
        }
    }

    private static void createFirstLastTimestampTable(String walMode) throws Exception {
        execute("CREATE TABLE tab (a LONG, ts TIMESTAMP, b LONG) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
        execute("INSERT INTO tab SELECT x, timestamp_sequence('2022-02-24', 1_000_000L), x * 1_000 FROM long_sequence(10)");
        drainWalQueue();
    }

    private static void freeCompiled(CompiledQuery cq) {
        Misc.free(cq.getRecordCursorFactory());
        Misc.free(cq.getOperation());
        cq.closeAllButSelect();
    }

    private static void replaceTable(String createSql) {
        try {
            execute("DROP TABLE t");
            execute(createSql);
        } catch (SqlException e) {
            throw new AssertionError(e);
        }
    }

    private static void verifyAndFreeCompiled(
            CompiledQuery cq,
            TableToken expectedToken,
            SqlExecutionContext context
    ) throws SqlException {
        try {
            switch (cq.getType()) {
                case CompiledQuery.ALTER -> Assert.assertEquals(expectedToken, cq.getAlterOperation().getTableToken());
                case CompiledQuery.UPDATE ->
                        Assert.assertEquals(expectedToken, cq.getUpdateOperation().getTableToken());
                case CompiledQuery.INSERT, CompiledQuery.INSERT_AS_SELECT -> {
                    try (OperationFuture future = cq.execute(context, null, false)) {
                        future.await();
                    }
                }
                case CompiledQuery.SELECT, CompiledQuery.EXPLAIN -> {
                    try (RecordCursor cursor = cq.getRecordCursorFactory().getCursor(context)) {
                        while (cursor.hasNext()) {
                            // verify the compiled factory reads from the recreated table
                        }
                    }
                }
                case CompiledQuery.TRUNCATE, CompiledQuery.VACUUM -> {
                    // executed at parse time
                }
                default -> Assert.fail("unexpected compiled query type: " + cq.getType());
            }
        } finally {
            freeCompiled(cq);
        }
    }

    private void addColumnAndAssertType(String alterSql, String expectedIndexType) throws Exception {
        execute("create table t_idx (ts TIMESTAMP) timestamp(ts) PARTITION BY DAY BYPASS WAL");
        execute(alterSql);
        assertQuery("SELECT indexType FROM (SHOW COLUMNS FROM t_idx) WHERE column = 'sym'")
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns("indexType\n" + expectedIndexType + "\n");
    }

    private void addIndexAndAssertType(String alterSql, String expectedIndexType) throws Exception {
        execute("create table t_idx (ts TIMESTAMP, sym SYMBOL, p DOUBLE) timestamp(ts) PARTITION BY DAY BYPASS WAL");
        execute("insert into t_idx values ('2024-01-01T00:00:00', 'A', 1.0)");
        execute(alterSql);
        assertQuery("SELECT indexType FROM (SHOW COLUMNS FROM t_idx) WHERE column = 'sym'")
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns("indexType\n" + expectedIndexType + "\n");
    }

    @Test
    public void testRebuildIndexWritersLock() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rebuild_index as (select rnd_symbol('1', '2', '33', '44') sym, x from long_sequence(15)), index(sym)");

            engine.releaseAllReaders();
            engine.releaseAllWriters();
            try (TableWriter ignore = getWriter("rebuild_index")) {
                execute("reindex table rebuild_index column sym lock exclusive");
                Assert.fail();
            } catch (CairoException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "cannot lock table");
            }
        });
    }

    @Test
    public void testReindexSyntaxCheckSemicolon() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table xxx as (" +
                            "select " +
                            "rnd_symbol('A', 'B', 'C') as sym1," +
                            "rnd_symbol(4,4,4,2) as sym2," +
                            "x," +
                            "timestamp_sequence(0, 100000000) ts " +
                            "from long_sequence(10000)" +
                            "), index(sym1), index(sym2)");

            engine.releaseAllReaders();
            engine.releaseAllWriters();
            execute("REINDEX TABLE \"xxx\" Lock exclusive;");
        });
    }

    @Test
    public void testReindexSyntaxError() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("REINDEX TABLE xxx")
                    .ddl("create table xxx as (" +
                            "select " +
                            "rnd_symbol('A', 'B', 'C') as sym1," +
                            "rnd_symbol(4,4,4,2) as sym2," +
                            "x," +
                            "timestamp_sequence(0, 100000000) ts " +
                            "from long_sequence(10000)" +
                            "), index(sym1), index(sym2)")
                    .noLeakCheck()
                    .fails("REINDEX TABLE xxx".length(), "LOCK EXCLUSIVE expected");

            assertQuery("REINDEX TABLE xxx COLUMN sym2")
                    .noLeakCheck()
                    .fails("REINDEX TABLE xxx COLUMN sym2".length(), "LOCK EXCLUSIVE expected");

            assertQuery("REINDEX TABLE xxx LOCK")
                    .noLeakCheck()
                    .fails("REINDEX TABLE xxx LOCK".length(), "LOCK EXCLUSIVE expected");

            assertQuery("REINDEX TABLE xxx PARTITION '1234''")
                    .noLeakCheck()
                    .fails("REINDEX TABLE xxx PARTITION '1234''".length(), "LOCK EXCLUSIVE expected");

            assertQuery("REINDEX xxx PARTITION '1234''")
                    .noLeakCheck()
                    .fails("REINDEX ".length(), "TABLE expected");

            assertQuery("REINDEX TABLE ")
                    .noLeakCheck()
                    .fails("REINDEX TABLE ".length(), "table name expected");

            assertQuery("REINDEX TABLE xxx COLUMN \"sym1\" lock exclusive twice")
                    .noLeakCheck()
                    .fails("REINDEX TABLE xxx COLUMN \"sym1\" lock exclusive twice".length(), "EOF expecte");
        });
    }

    @Test
    public void testRemoveColumnShiftTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x1 (a int, b double, t timestamp) timestamp(t)");

            try (TableReader reader = getReader("x1")) {
                Assert.assertEquals(2, reader.getMetadata().getTimestampIndex());

                try (TableWriter writer = getWriter("x1")) {
                    Assert.assertEquals(2, writer.getMetadata().getTimestampIndex());
                    writer.removeColumn("b");
                    Assert.assertEquals(2, writer.getMetadata().getTimestampIndex()); // Writer timestamp index doesn't change
                }

                Assert.assertTrue(reader.reload());
                Assert.assertEquals(1, reader.getMetadata().getTimestampIndex());
            }
        });
    }

    @Test
    public void testRemoveTimestampAndReplace() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x1 (a int, b double, t timestamp) timestamp(t)");

            try (TableReader reader = getReader("x1")) {
                Assert.assertEquals(2, reader.getMetadata().getTimestampIndex());

                try (TableWriter writer = getWriter("x1")) {
                    Assert.assertEquals(2, writer.getMetadata().getTimestampIndex());
                    writer.removeColumn("t");
                    Assert.assertEquals(-1, writer.getMetadata().getTimestampIndex());
                    writer.addColumn("t", ColumnType.TIMESTAMP, AllowAllSecurityContext.INSTANCE);
                    Assert.assertEquals(-1, writer.getMetadata().getTimestampIndex());
                }

                Assert.assertTrue(reader.reload());
                Assert.assertEquals(-1, reader.getMetadata().getTimestampIndex());
            }
        });
    }

    @Test
    public void testRemoveTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x1 (a int, b double, t timestamp) timestamp(t)");

            try (TableReader reader = getReader("x1")) {
                Assert.assertEquals(2, reader.getMetadata().getTimestampIndex());

                try (TableWriter writer = getWriter("x1")) {
                    Assert.assertEquals(2, writer.getMetadata().getTimestampIndex());
                    writer.removeColumn("t");
                    Assert.assertEquals(-1, writer.getMetadata().getTimestampIndex());
                }

                Assert.assertTrue(reader.reload());
                Assert.assertEquals(-1, reader.getMetadata().getTimestampIndex());
            }
        });
    }

    @Test
    public void testRenameTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table table_old_name (a int, b double, t timestamp) timestamp(t)");
            execute("rename table table_old_name to table_new_name");
            try (TableReader reader = getReader("table_new_name")) {
                Assert.assertEquals(2, reader.getMetadata().getTimestampIndex());
                try (TableWriter writer = getWriter("table_new_name")) {
                    Assert.assertEquals(2, writer.getMetadata().getTimestampIndex());
                }
            }
        });
    }

    @Test
    public void testResetMissingArgRejected() throws Exception {
        assertQuery("RESET")
                .fails(5, "argument expected");
    }

    @Test
    public void testResetSemicolonNotAcceptedAsArg() throws Exception {
        assertQuery("RESET;")
                .fails(5, "argument expected");
    }

    @Test
    public void testRightJoinPostMetadata() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab ( created timestamp, value long ) timestamp(created) ");
            execute("insert into tab values (0, 0), (1, 1)");

            String query = "SELECT count(1) FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 0) as T1 " +
                    "RIGHT OUTER JOIN tab as T2 ON T1.created<T2.created " +
                    "RIGHT OUTER JOIN tab as T3 ON T2.created=T3.created " +
                    "WHERE T2.created IN (NOW(),NOW()) ";

            // T2 is NULL-extended by the T2-T3 RIGHT OUTER JOIN, so the WHERE on T2.created must stay
            // post-join (pushing it below leaks NULL-T2 rows); no 1970 ts equals now(), so count 0.
            assertQuery(query)
                    .noLeakCheck()
                    .assertsPlan("""
                            Count
                                Hash Join Light
                                  condition: T3.created=T2.created
                                    Nested Loop Right Join
                                      filter: T1.created<T2.created
                                        Limit value: 0 skip-rows-max: 0 take-rows-max: 0
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab
                                        Async Filter workers: 1
                                          filter: created in [now(),now()]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tab
                            """);

            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testRightJoinReorder() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab ( created timestamp, value long ) timestamp(created) ");
            execute("insert into tab values (0, 0), (1, 1), (2,2)");

            String query1 = "SELECT T1.created FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT -1) as T1 " +
                    "RIGHT OUTER JOIN tab as T2 ON T1.created<T2.created " +
                    "WHERE T2.created is null or T2.created::long > 0";

            assertQuery(query1)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Nested Loop Right Join
                                  filter: T1.created<T2.created
                                    Limit value: -1 skip-rows: 2 take-rows: 1
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tab
                                    Async Filter workers: 1
                                      filter: (null=created or 0<created::long)
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tab
                            """);

            assertQuery(query1)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            created
                            
                            
                            """);

            assertQuery("SELECT * FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT -1) as T1 " +
                    "RIGHT OUTER JOIN tab as T2 ON T1.value::string ~ '[0-9]'  " +
                    "WHERE T2.created is null or T2.created::long > 0")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            created\tvalue\tcreated1\tvalue1
                            1970-01-01T00:00:00.000002Z\t2\t1970-01-01T00:00:00.000001Z\t1
                            1970-01-01T00:00:00.000002Z\t2\t1970-01-01T00:00:00.000002Z\t2
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "RIGHT JOIN tab as T2 ON T1.created<T2.created " +
                    "RIGHT JOIN tab as T3 ON T2.created<T3.created " +
                    "WHERE T2.created::long > 0")
                    .noRandomAccess()
                    .noLeakCheck()
                    // T2 is NULL-extended by the T2-T3 RIGHT JOIN; the post-join WHERE drops the
                    // NULL-T2 rows (null::long > 0 is false), leaving only the matched row.
                    .returns("""
                            value\tvalue1\tvalue2
                            0\t1\t2
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "RIGHT JOIN tab as T2 ON T1.created<T2.created " +
                    "RIGHT JOIN tab as T3 ON T2.created=T3.created and T2.value - T3.value = 0")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            null\t0\t0
                            0\t1\t1
                            0\t2\t2
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "RIGHT JOIN tab as T2 ON T1.created<T2.created " +
                    "RIGHT JOIN tab as T3 ON T2.created=T3.created and T2.value = 2 ")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            0\t2\t2
                            null\tnull\t1
                            null\tnull\t0
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "RIGHT JOIN tab as T2 ON T1.created<T2.created " +
                    "RIGHT JOIN tab as T3 ON T2.created=T3.created and T3.value = 1 ")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            0\t1\t1
                            null\tnull\t2
                            null\tnull\t0
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "RIGHT JOIN tab as T2 ON T1.created<T2.created " +
                    "RIGHT JOIN tab as T3 ON T2.created=T3.created and T1.value = 0 ")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            0\t1\t1
                            0\t2\t2
                            null\tnull\t0
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "RIGHT JOIN tab as T2 ON T1.created<T2.created " +
                    "RIGHT JOIN tab as T3 ON T2.created=T3.created and 1=1 ")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            null\t0\t0
                            0\t1\t1
                            0\t2\t2
                            """);

            assertQuery("SELECT T1.value, T2.value, T3.value FROM " +
                    "( SELECT * " +
                    "  FROM tab " +
                    "  LIMIT 1) as T1 " +
                    "RIGHT JOIN tab as T2 ON T1.created<T2.created " +
                    "RIGHT JOIN tab as T3 ON T2.created=T3.created and T1.created = T1.created ")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            value\tvalue1\tvalue2
                            null\t0\t0
                            0\t1\t1
                            0\t2\t2
                            """);

            String query3 = "SELECT T1.value, T2.value, T3.value, T4.value " +
                    "FROM (SELECT *  FROM tab limit 2) as T1 " +
                    "RIGHT JOIN tab as T2 ON T1.created<T2.created " +
                    "RIGHT JOIN (select * from tab limit 3) as T3 ON T2.created=T3.created " +
                    "RIGHT JOIN (select * from tab limit 4) as T4 ON T3.created<T4.created " +
                    "WHERE T4.created is null";

            assertQuery(query3)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Nested Loop Right Join
                                  filter: T3.created<T4.created
                                    Hash Right Outer Join Light
                                      condition: T3.created=T2.created
                                        Nested Loop Right Join
                                          filter: T1.created<T2.created
                                            Limit value: 2 skip-rows: 0 take-rows: 2
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab
                                        Hash
                                            Limit value: 3 skip-rows: 0 take-rows: 3
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                                    Filter filter: null=created
                                        Limit value: 4 skip-rows: 0 take-rows: 3
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab
                            """);

            assertQuery(query3)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("value\tvalue1\tvalue2\tvalue3\n");
        });
    }

    @Test
    public void testRndSymbolEmptyArgs() throws Exception {
        assertQuery("select rnd_symbol() from long_sequence(1)")
                .fails(7, "no arguments provided");
    }

    @Test
    public void testSelectCharInListContainingNull() throws Exception {
        assertQuery("select * from xCHAR where c in ('1', null)")
                .ddl("create table xCHAR as (select '1'::char c union all select null::char );")
                .returns("c\n1\n\n");
    }

    @Test
    public void testSelectCharInNull() throws Exception {
        assertQuery("select * from xCHAR where c in null")
                .ddl("create table xCHAR as (select '1'::char c union all select null::char )")
                .returns("c\n\n");
    }

    @Test
    public void testSelectConcurrentDdl() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (a int, b int, c int)");

            // On Windows CI this test can fail with Metadata read timeout with small timeout.
            spinLockTimeout = 30_000;
            final AtomicBoolean ddlError = new AtomicBoolean(false);
            final CyclicBarrier barrier = new CyclicBarrier(2);
            new Thread(() -> {
                try {
                    while (barrier.getNumberWaiting() == 0) {
                        execute("alter table x add column d int");
                        execute("alter table x drop column d");
                    }
                } catch (Exception e) {
                    ddlError.set(true);
                    e.printStackTrace(System.out);
                } finally {
                    Path.clearThreadLocals();
                    TestUtils.await(barrier);
                }
            }).start();

            try {
                for (int i = 0; i < 20_000; i++) {
                    try {
                        Misc.freeIfCloseable(select("select * from x"));
                    } catch (SqlException e) {
                        // This loop is a stress test intended to provoke a race condition
                        // in the query compiler. We are specifically looking for the
                        // "too many cached query" exception, as this error confirms
                        // the compiler *did* attempt to retry (as required) before
                        // exhausting those retries due to the race.
                        //
                        // We only tolerate this specific error. the assertion ensures
                        // any other SqlException (e.g., a failure without retrying)
                        // still fails the test.
                        TestUtils.assertContains(e.getFlyweightMessage(), "too many cached query");
                    }
                }
            } finally {
                barrier.await();
            }

            Assert.assertFalse(ddlError.get());
        });
    }

    @Test
    public void testSelectDateInListContainingNull() throws Exception {
        assertQuery("select * from x where c in (cast(1 as date), cast(null as date))")
                .ddl("create table x as (select cast(1 as date) c union all select null::date )")
                .returns("c\n1970-01-01T00:00:00.001Z\n\n");
    }

    @Test
    public void testSelectDateInNullString() throws Exception {
        assertQuery("select * from x where c in null::string")
                .ddl("create table x as (select cast(1 as date) c union all select null::date )")
                .returns("c\n\n");
    }

    @Test
    public void testSelectDoubleInListContainingNull() throws Exception {
        assertQuery("select * from x where c in (1.0, null, 1::byte, 1::short, 1::int, 1::long)")
                .ddl("create table x as (select 1d c union all select null::double )")
                .returns("c\n1.0\nnull\n");
    }

    @Test
    public void testSelectDoubleInListWithBindVariable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select 1D c union all select null::double )");

            bindVariableService.clear();
            bindVariableService.setStr("val", "1");
            selectDoubleInListWithBindVariable();

            bindVariableService.setLong("val", 1L);
            selectDoubleInListWithBindVariable();

            bindVariableService.setInt("val", 1);
            selectDoubleInListWithBindVariable();

            bindVariableService.setShort("val", (short) 1);
            selectDoubleInListWithBindVariable();

            bindVariableService.setByte("val", (byte) 1);
            selectDoubleInListWithBindVariable();

            bindVariableService.setFloat("val", 1f);
            selectDoubleInListWithBindVariable();

            bindVariableService.setDouble("val", 1d);
            selectDoubleInListWithBindVariable();
        });
    }

    @Test
    public void testSelectDoubleInNull() throws Exception {
        assertQuery("select * from x where c in null")
                .ddl("create table x as (select 1.0 c union all select null::double )")
                .returns("c\nnull\n");
    }

    @Test
    public void testSelectDoubleNotInListContainingNull() throws Exception {
        assertQuery("select * from x where c not in (2.0,null)")
                .ddl("create table x as (select 1.0d c union all select null::double )")
                .returns("c\n1.0\n");
    }

    @Test
    public void testSelectFloatInListContainingNull() throws Exception {
        assertQuery("select * from x where c in (1.0f, null, 1::byte, 1::short, 1::int, 1::long)")
                .ddl("create table x as (select 1f c union all select null::float )")
                .returns("c\n1.0\nnull\n");
    }

    @Test
    public void testSelectFloatInNull() throws Exception {
        assertQuery("select * from x where c in null")
                .ddl("create table x as (select 1.0f c union all select null::float )")
                .returns("c\nnull\n");
    }

    @Test
    public void testSelectFloatNotInListContainingNull() throws Exception {
        assertQuery("select * from x where c not in (2.0f,null)")
                .ddl("create table x as (select 1.0f c union all select null::float )")
                .returns("c\n1.0\n");
    }

    @Test
    public void testSelectInListWithBadCastClosesFactories() throws Exception {
        String query = "select * from ( select x, '1' from long_sequence(1000000) order by 2 desc limit 999999 ) #SETOP#  " +
                "select * from ( select x, '2' from long_sequence(1000000) order by 2 desc limit 999999 ) #SETOP# " +
                "select * from ( select x, x::float from long_sequence(1000000) order by 2 desc limit 999999 ) ";

        assertMemoryLeak(() -> {
            assertQuery(query.replace("#SETOP#", "UNION"))
                    .noLeakCheck()
                    .fails(96, "unsupported cast [column=1, from=CHAR, to=DOUBLE]");
            assertQuery(query.replace("#SETOP#", "UNION ALL"))
                    .noLeakCheck()
                    .fails(99, "unsupported cast [column=1, from=CHAR, to=DOUBLE]");
            assertQuery(query.replace("#SETOP#", "EXCEPT"))
                    .noLeakCheck()
                    .fails(97, "unsupported cast [column=1, from=CHAR, to=DOUBLE]");
            assertQuery(query.replace("#SETOP#", "EXCEPT ALL"))
                    .noLeakCheck()
                    .fails(100, "unsupported cast [column=1, from=CHAR, to=DOUBLE]");
            assertQuery(query.replace("#SETOP#", "INTERSECT"))
                    .noLeakCheck()
                    .fails(100, "unsupported cast [column=1, from=CHAR, to=DOUBLE]");
            assertQuery(query.replace("#SETOP#", "INTERSECT ALL"))
                    .noLeakCheck()
                    .fails(103, "unsupported cast [column=1, from=CHAR, to=DOUBLE]");
        });
    }

    @Test
    public void testSelectIntInListContainingNull() throws Exception {
        assertQuery("select * from x where c in (1,null)")
                .ddl("create table x as (select 1 c union all select null::int )")
                .returns("c\n1\nnull\n");
    }

    @Test
    public void testSelectIntInNull() throws Exception {
        assertQuery("select * from x where c in null")
                .ddl("create table x as (select 1 c union all select null::int )")
                .returns("c\nnull\n");
    }

    @Test
    public void testSelectIntNotInListContainingNull() throws Exception {
        assertQuery("select * from x where c not in (2,null)")
                .ddl("create table x as (select 1 c union all select null::int )")
                .returns("c\n1\n");
    }

    @Test
    public void testSelectInvalidGeoHashLiteralBits() throws Exception {
        assertQuery("select ##k from long_sequence(10)")
                .fails(7, "invalid constant: ##k");
    }

    @Test
    public void testSelectLongInListContainingNull() throws Exception {
        assertQuery("select * from x where c in (1,null, 1::byte, 1::short, 1::int, 1::long)")
                .ddl("create table x as (select 1L c union all select null::long )")
                .returns("c\n1\nnull\n");
    }

    @Test
    public void testSelectLongInListWithBindVariable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select 1L c union all select null::long )");

            bindVariableService.clear();
            bindVariableService.setStr("val", "1");
            selectLongInListWithBindVariable();

            bindVariableService.setLong("val", 1L);
            selectLongInListWithBindVariable();

            bindVariableService.setInt("val", 1);
            selectLongInListWithBindVariable();

            bindVariableService.setShort("val", (short) 1);
            selectLongInListWithBindVariable();

            bindVariableService.setByte("val", (byte) 1);
            selectLongInListWithBindVariable();
        });
    }

    @Test
    public void testSelectLongInNull() throws Exception {
        assertQuery("select * from x where c in null")
                .ddl("create table x as (select 1L c union all select null::long )")
                .returns("c\nnull\n");
    }

    @Test
    public void testSelectLongNotInListContainingNull() throws Exception {
        assertQuery("select * from x where c not in (2,null)")
                .ddl("create table x as (select 1L c union all select null::long )")
                .returns("c\n1\n");
    }

    @Test
    public void testSelectStrInListContainingNull() throws Exception {
        assertQuery("select * from x where str in (null, '2', '2'::symbol)")
                .ddl("create table x as " +
                        "(" +
                        "select 1L as l, '1' as str  union all " +
                        "select 2L, '2' union all " +
                        "select 3L,  null " +
                        ")")
                .returns("""
                        l\tstr
                        2\t2
                        3\t
                        """);
    }

    @Test
    public void testSelectStrInNull() throws Exception {
        assertQuery("select * from x where str in null")
                .ddl("create table x as " +
                        "(" +
                        "select 1L as l, '1' as str  union all " +
                        "select 2L, '2' union all " +
                        "select 3L, null " +
                        ")")
                .returns("""
                        l\tstr
                        3\t
                        """);
    }

    @Test
    public void testSelectTimestampInListContainingNull() throws Exception {
        assertQuery("select * from x where c in (1,null)")
                .ddl("create table x as (select 1::timestamp c union all select null::timestamp )")
                .returns("c\n1970-01-01T00:00:00.000001Z\n\n");
    }

    @Test
    public void testSelectTimestampInNull() throws Exception {
        assertQuery("select * from x where c in null")
                .ddl("create table x as (select 1::timestamp c union all select null::timestamp )")
                .returns("c\n\n");
    }

    @Test
    public void testSelectTimestampInNullString() throws Exception {
        assertQuery("select * from x where c in null::string")
                .ddl("create table x as (select 1::timestamp c union all select null::timestamp )")
                .returns("c\n\n");
    }

    @Test
    public void testSelectWithEmptySubSelectInWhereClause() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select 1 from tab where (\"\")")
                    .ddl("create table tab (i int)")
                    .noLeakCheck()
                    .fails(25, "Invalid column");

            assertQuery("select 1 from tab where (\"a\")")
                    .noLeakCheck()
                    .fails(25, "Invalid column");

            assertQuery("select 1 from tab where ('')")
                    .noLeakCheck()
                    .fails(25, "boolean expression expected");

            assertQuery("select 1 from tab where ('a')")
                    .noLeakCheck()
                    .fails(25, "boolean expression expected");
        });
    }

    @Test
    public void testSymbolToStringAutoCast() throws Exception {
        final String expected = """
                cc\tk
                PEHN_\t1970-01-01T00:00:00.000000Z
                CPSW_ffyu\t1970-01-01T00:00:00.010000Z
                VTJW_gpgw\t1970-01-01T00:00:00.020000Z
                _\t1970-01-01T00:00:00.030000Z
                VTJW_ffyu\t1970-01-01T00:00:00.040000Z
                """;

        assertQuery("select concat(a, '_', to_lowercase(b)) cc, k from x")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_symbol(5,4,4,1) a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(5)" +
                        ") timestamp(k)")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testSymbolToStringAutoCastJoin() throws Exception {
        assertMemoryLeak(() -> {
            final String xx = "create table xx as " +
                    "(" +
                    "select" +
                    " rnd_str('IBM', 'APPL', 'SPY', 'FB') a," +
                    " timestamp_sequence(0, 10000) k" +
                    " from" +
                    " long_sequence(5)" +
                    ") timestamp(k)";

            final String yy = "create table yy as " +
                    "(" +
                    "select" +
                    " rnd_symbol('IBM', 'APPL', 'SPY') b," +
                    " timestamp_sequence(0, 10000) k" +
                    " from" +
                    " long_sequence(5)" +
                    ") timestamp(k)";

            execute(xx);
            execute(yy);

            final String expected = """
                    a\tb\tc
                    IBM\tIBM\tIBM_IBM
                    SPY\tSPY\tSPY_SPY
                    SPY\tSPY\tSPY_SPY
                    APPL\tAPPL\tAPPL_APPL
                    APPL\tAPPL\tAPPL_APPL
                    APPL\tAPPL\tAPPL_APPL
                    APPL\tAPPL\tAPPL_APPL
                    """;
            assertQuery("select xx.a, yy.b, concat(xx.a, '_', yy.b) c from xx join yy on xx.a = yy.b")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testSymbolToStringAutoCastWhere() throws Exception {
        final String expected = """
                a\tb\tk
                IBM\tIBM\t1970-01-01T00:00:00.000000Z
                """;
        assertQuery("select a, b, k from x where a=b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_str('IBM', 'APPL', 'SPY', 'FB') a," +
                        " rnd_symbol('IBM', 'APPL', 'SPY') b," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(5)" +
                        ") timestamp(k)")
                .timestamp("k")
                .returns(expected);
    }

    @Test
    public void testTimestampWithNanosInWhereClause() throws Exception {
        assertQuery("select * from x where ts between '2019-10-17T00:00:00.200000123Z' and '2019-10-17T00:00:00.800000123Z'")
                .ddl("create table x as " +
                        "(SELECT x, timestamp_sequence(to_timestamp('2019-10-17T00:00:00', 'yyyy-MM-ddTHH:mm:ss'), rnd_short(1,5) * 100000L) as ts FROM long_sequence(5)" +
                        ")")
                .returns("""
                        x\tts
                        3\t2019-10-17T00:00:00.700000Z
                        4\t2019-10-17T00:00:00.800000Z
                        """);
    }

    @Test
    public void testTrailingContentAfterBeginRejected() throws Exception {
        assertQuery("BEGIN extra_token")
                .fails(6, "unexpected token [extra_token]");
    }

    @Test
    public void testTrailingContentAfterBeginTransactionRejected() throws Exception {
        assertQuery("BEGIN TRANSACTION extra_token")
                .fails(18, "unexpected token [extra_token]");
    }

    @Test
    public void testTrailingContentAfterCloseRejected() throws Exception {
        assertQuery("CLOSE ALL extra")
                .fails(10, "unexpected token [extra]");
    }

    @Test
    public void testTrailingContentAfterCommitRejected() throws Exception {
        assertQuery("COMMIT extra_token")
                .fails(7, "unexpected token [extra_token]");
    }

    @Test
    public void testTrailingContentAfterDdlRejected() throws Exception {
        assertQuery("create table tab (x int) select")
                .fails(25, "unexpected token [select]");
    }

    @Test
    public void testTrailingContentAfterDiscardRejected() throws Exception {
        assertQuery("DISCARD ALL extra")
                .fails(12, "unexpected token [extra]");
    }

    @Test
    public void testTrailingContentAfterNoOpRejected() throws Exception {
        assertQuery("RESET ALL extra")
                .fails(10, "unexpected token [extra]");
    }

    @Test
    public void testTrailingContentAfterRollbackRejected() throws Exception {
        assertQuery("ROLLBACK extra_token")
                .fails(9, "unexpected token [extra_token]");
    }

    @Test
    public void testTrailingContentAfterSelectRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (x int)");
            assertQuery("select x from tab limit 10 extra_token")
                    .noLeakCheck()
                    .fails(27, "unexpected token [extra_token]");
        });
    }

    @Test
    public void testTrailingContentAfterSemicolonRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (x int)");
            assertQuery("select x from tab; select x from tab")
                    .noLeakCheck()
                    .fails(19, "unexpected token [select]");
        });
    }

    @Test
    public void testTrailingContentAfterSetRejected() throws Exception {
        assertQuery("SET x = y extra_token")
                .fails(10, "unexpected token [extra_token]");
    }

    @Test
    public void testTrailingContentAfterUnlistenRejected() throws Exception {
        assertQuery("UNLISTEN * extra")
                .fails(11, "unexpected token [extra]");
    }

    @Test
    public void testTrailingSemicolonAllowed() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (x int)");
            // trailing semicolon should not cause an error
            assertQuery("select x from tab;")
                    .timestamp("")
                    .expectSize()
                    .returns("x\n");
        });
    }

    @Test
    public void testTrailingTokenAbsentIsOk() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (x int)");
            // no trailing content should not cause an error
            assertQuery("select x from tab")
                    .timestamp("")
                    .expectSize()
                    .returns("x\n");
        });
    }

    @Test
    public void testUnionAllWithFirstSubQueryUsingDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ict ( event int );");
            execute("insert into ict select x::int from long_sequence(1000)");

            assertWithReorder(
                    """
                            avg
                            500.5
                            """,
                    "union"
            );

            assertWithReorder(
                    """
                            avg
                            500.5
                            500.5
                            """,
                    "union all"
            );

            assertWithReorder(
                    """
                            avg
                            500.5
                            """,
                    "intersect"
            );

            assertWithReorder(
                    "avg\n",
                    "except"
            );
        });
    }

    @Test
    public void testUnlistenMissingArgRejected() throws Exception {
        assertQuery("UNLISTEN")
                .fails(8, "argument expected");
    }

    @Test
    public void testUnlistenSemicolonNotAcceptedAsArg() throws Exception {
        assertQuery("UNLISTEN;")
                .fails(8, "argument expected");
    }

    @Test
    public void testUseExtensionPoints() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompilerWrapper compiler = new SqlCompilerWrapper(engine)) {
                try {
                    execute(compiler, "alter altar", sqlExecutionContext);
                    Assert.fail();
                } catch (Exception e) {
                    Assert.assertTrue(compiler.unknownAlterStatementCalled);
                }

                try {
                    select(compiler, "show something", sqlExecutionContext);
                    Assert.fail();
                } catch (Exception e) {
                    Assert.assertTrue(compiler.parseShowSqlCalled);
                }

                try {
                    execute(compiler, "drop fridge blue toenail", sqlExecutionContext);
                    Assert.fail();
                } catch (Exception e) {
                    Assert.assertTrue(compiler.compileDropOtherCalled);
                    compiler.compileDropOtherCalled = false;
                }

                try {
                    execute(compiler, "drop something", sqlExecutionContext);
                    Assert.fail();
                } catch (Exception e) {
                    Assert.assertTrue(compiler.compileDropOtherCalled);
                    compiler.compileDropOtherCalled = false;
                }

                try {
                    // when table doesn't exist "dropTableCalled" should not be triggered
                    execute(compiler, "drop table hopp");
                    Assert.fail();
                } catch (Exception e) {
                    Assert.assertFalse(compiler.dropTableCalled);
                }

                try {
                    execute(compiler, "create table tab (i int)", sqlExecutionContext);
                    compiler.compile("alter table tab add column i2 int zoom boom", sqlExecutionContext);
                    Assert.fail();
                } catch (Exception e) {
                    Assert.assertTrue(compiler.addColumnSuffixCalled);
                }

                try {
                    execute(compiler, "create table tab3 (i int) foobar", sqlExecutionContext);
                    Assert.fail();
                } catch (Exception e) {
                    Assert.assertTrue(compiler.createTableSuffixCalled);
                }

                try {
                    execute(compiler, "create table base_price (sym varchar, price double, ts timestamp) timestamp(ts) partition by DAY WAL", sqlExecutionContext);
                    execute(compiler, "create materialized view price_1h as (select sym, last(price) as price, ts from base_price sample by 1h) partition by DAY foobar", sqlExecutionContext);
                    Assert.fail();
                } catch (Exception e) {
                    Assert.assertTrue(compiler.createMatViewSuffixCalled);
                }

                try {
                    execute(compiler, "create table price (sym varchar, price double, ts timestamp) timestamp(ts) partition by DAY WAL", sqlExecutionContext);
                    execute(compiler, "create view price_view as (select sym, last(price) as price, ts from price sample by 1h) foobar", sqlExecutionContext);
                    Assert.fail();
                } catch (Exception e) {
                    Assert.assertTrue(compiler.createViewSuffixCalled);
                }

                try {
                    execute(compiler, "create table lv_base (val int, ts timestamp) timestamp(ts) partition by DAY WAL", sqlExecutionContext);
                    execute(compiler, "create live view lv_ext flush every 1s start from now as (" +
                            "select ts, val, count(*) over (partition by val order by ts rows between 1 preceding and current row) rn from lv_base" +
                            ") foobar", sqlExecutionContext);
                    Assert.fail();
                } catch (Exception e) {
                    Assert.assertTrue(compiler.createLiveViewSuffixCalled);
                }
            }
        });
    }

    @Test
    public void testUseLiveViewExtensionGrammar() throws Exception {
        // An edition compiler can consume its own trailing grammar after CREATE LIVE
        // VIEW (enterprise consumes OWNED BY '<principal>' this way): the hook
        // receives the first trailing token, reads what it understands off the
        // lexer, and delegates the remainder to the default, which still rejects
        // anything left over. The builder the hook returns produces a regular live
        // view, and its SHOW CREATE output (which carries no extension clause in the
        // OSS form) parses back through the default hook.
        assertMemoryLeak(() -> {
            execute("create table lvg_base (val int, ts timestamp) timestamp(ts) partition by DAY WAL");
            try (OwnedByLiveViewCompilerWrapper compiler = new OwnedByLiveViewCompilerWrapper(engine)) {
                execute(compiler, "create live view lvg flush every 1s start from now as (" +
                        "select ts, val, count(*) over (partition by val order by ts rows between 1 preceding and current row) rn from lvg_base" +
                        ") owned by 'sarah'", sqlExecutionContext);
                Assert.assertEquals("sarah", compiler.ownedBy);

                try {
                    execute(compiler, "create live view lvg2 flush every 1s start from now as (" +
                            "select ts, val, count(*) over (partition by val order by ts rows between 1 preceding and current row) rn from lvg_base" +
                            ") owned by 'sarah' foobar", sqlExecutionContext);
                    Assert.fail();
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "unexpected token [foobar]");
                }
            }

            // The emitted DDL round-trips through the default (OSS) hook.
            printSql("SHOW CREATE LIVE VIEW lvg;");
            final String ddl = sink.toString().replace("ddl\n", "");
            execute("DROP LIVE VIEW lvg");
            execute(ddl);
            printSql("SHOW CREATE LIVE VIEW lvg;");
            TestUtils.assertEquals(ddl, sink.toString().replace("ddl\n", ""));
            execute("DROP LIVE VIEW lvg");
        });
    }

    @Test
    public void testUseExpireRowsBoundaryExtensionGrammar() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table erb_base (k symbol, owned int, v double, ts timestamp) " +
                    "timestamp(ts) partition by day wal");

            final String[][] cases = {
                    {"when_v", "WHEN v < 2", "v < 2", "1h", " OWNED BY 'group'"},
                    {"latest", "KEEP LATEST PARTITION BY k", "KEEP LATEST PARTITION BY k", "1h", " OWNED BY 'group'"},
                    {"latest_on", "KEEP LATEST ON ts PARTITION BY k", "KEEP LATEST ON ts PARTITION BY k", "1h", " OWNED BY 'group'"},
                    {"highest", "KEEP HIGHEST ON v PARTITION BY k", "KEEP HIGHEST ON v PARTITION BY k", "1h", " OWNED BY 'group'"},
                    {"lowest", "KEEP LOWEST ON v PARTITION BY k", "KEEP LOWEST ON v PARTITION BY k", "1h", " OWNED BY 'group'"},
                    {"top_n", "KEEP 2 HIGHEST ON v PARTITION BY k", "KEEP 2 HIGHEST ON v PARTITION BY k", "1h", " OWNED BY 'group'"},
                    {"no_keys", "KEEP HIGHEST ON v", "KEEP HIGHEST ON v", "1h", " OWNED BY 'group'"},
                    {"owned_col", "WHEN owned < 2", "owned < 2", "1h", " OWNED BY 'group'"},
                    {"owned_key", "KEEP LATEST PARTITION BY owned", "KEEP LATEST PARTITION BY owned", "1h", " OWNED BY 'group'"},
                    {"owned_first_key", "KEEP LATEST PARTITION BY owned, k", "KEEP LATEST PARTITION BY owned, k", "1h", " OWNED BY 'group'"},
                    {"owned_when_eof", "WHEN v < owned", "v < owned", "1h", ""},
                    {"owned_last_key_eof", "KEEP LATEST PARTITION BY k, owned", "KEEP LATEST PARTITION BY k, owned", "1h", ""},
                    {"cleanup", "WHEN v < 2 CLEANUP EVERY 30m", "v < 2", "30m", " OWNED BY 'group'"}
            };

            try (OwnedByExpireRowsCompilerWrapper compiler = new OwnedByExpireRowsCompilerWrapper(engine)) {
                for (String[] testCase : cases) {
                    compiler.ownedBy = null;
                    execute(
                            compiler,
                            "create materialized view " + testCase[0] + " as (select * from erb_base) " +
                                    "expire rows " + testCase[1] + testCase[4],
                            sqlExecutionContext
                    );
                    Assert.assertEquals(testCase[0], testCase[4].isEmpty() ? null : "group", compiler.ownedBy);
                    assertQuery("select expire_clause, expire_cleanup_every from tables() where table_name = '" +
                            testCase[0] + "'")
                            .noRandomAccess()
                            .noLeakCheck()
                            .returns("expire_clause\texpire_cleanup_every\n" + testCase[2] + "\t" + testCase[3] + "\n");
                }

                if (!Os.isWindows()) {
                    compiler.ownedBy = null;
                    final ExecutionModel model = compiler.generateExecutionModel(
                            "create materialized view in_volume as (select * from erb_base) " +
                                    "expire rows when v < 2 in volume vol1 owned by 'group'",
                            sqlExecutionContext
                    );
                    Assert.assertEquals(ExecutionModel.CREATE_MAT_VIEW, model.getModelType());
                    Assert.assertEquals("group", compiler.ownedBy);
                }

                assertExpireRowsExtensionRejected(
                        compiler,
                        "create materialized view malformed as (select * from erb_base) " +
                                "expire rows when v < 2 owned something",
                        "invalid EXPIRE ROWS predicate"
                );
                assertExpireRowsExtensionRejected(
                        compiler,
                        "create materialized view injected as (select * from erb_base) " +
                                "expire rows keep highest on v partition by k) and (1=0 owned by 'group'",
                        "',' expected"
                );

                execute(
                        compiler,
                        "create materialized view alter_control as (select * from erb_base) owned by 'group'",
                        sqlExecutionContext
                );
                assertExpireRowsExtensionRejected(
                        compiler,
                        "alter materialized view alter_control set expire rows when v < 2 owned by 'group'",
                        "invalid EXPIRE ROWS predicate"
                );
            }
        });
    }

    private void assertExpireRowsExtensionRejected(
            OwnedByExpireRowsCompilerWrapper compiler,
            String sql,
            String expectedMessage
    ) throws Exception {
        try {
            execute(compiler, sql, sqlExecutionContext);
            Assert.fail();
        } catch (SqlException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
        }
    }

    private void assertCast(String expectedData, String expectedMeta, String ddl) throws Exception {
        assertMemoryLeak(() -> {
            execute(ddl);
            try (TableReader reader = getReader("y")) {
                sink.clear();
                reader.getMetadata().toJson(sink);
                TestUtils.assertEquals(expectedMeta, sink);
                TestUtils.assertReader(expectedData, reader, sink);
            }
        });
    }

    private void assertCastByte(String expectedData, int castTo) throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(castTo) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select rnd_byte(33, 119) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")";

        assertCast(expectedData, expectedMeta, sql);
    }

    private void assertCastByteFail(int castTo) throws Exception {
        assertQuery("create table y as (" +
                "select * from (select rnd_byte(2,50) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")")
                .fails(89, "unsupported cast");
    }

    private void assertCastDate(String expectedData, int castTo) throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(castTo) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")";

        assertCast(expectedData, expectedMeta, sql);
    }

    private void assertCastDecimalFail(int castTo) throws Exception {
        String prefix = "create table y as (select 1.5::decimal(10,2) a from long_sequence(2)), cast(";
        assertQuery(prefix + "a as " + ColumnType.nameOf(castTo) + ")")
                .fails(prefix.length(), "unsupported cast");
    }

    private void assertCastDouble(String expectedData, int castTo) throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(castTo) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select 100 * rnd_double(2) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")";

        assertCast(expectedData, expectedMeta, sql);
    }

    private void assertCastDoubleFail(int castTo) throws Exception {
        assertQuery("create table y as (" +
                "select * from (select rnd_double(2) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")")
                .fails(88, "unsupported cast");
    }

    private void assertCastFloat(String expectedData, int castTo) throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(castTo) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select 100 * rnd_float(2) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")";

        assertCast(expectedData, expectedMeta, sql);
    }

    private void assertCastFloatFail(int castTo) throws Exception {
        assertQuery("create table y as (" +
                "select * from (select rnd_float(2) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")")
                .fails(87, "unsupported cast");
    }

    private void assertCastInt(String expectedData, int castTo) throws Exception {
        assertCastInt(expectedData, castTo, 2);
    }

    private void assertCastInt(String expectedData, int castTo, int nanRate) throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(castTo) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select rnd_int(0, 30, " + nanRate + ") a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")";

        assertCast(expectedData, expectedMeta, sql);
    }

    private void assertCastIntFail(int castTo) throws Exception {
        assertQuery("create table y as (" +
                "select * from (select rnd_int(0, 30, 2) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")")
                .fails(92, "unsupported cast");
    }

    private void assertCastLong(String expectedData, int castTo) throws Exception {
        assertCastLong(expectedData, castTo, 2);
    }

    private void assertCastLong(String expectedData, int castTo, int nanRate) throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(castTo) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select rnd_long(0, 30, " + nanRate + ") a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")";

        assertCast(expectedData, expectedMeta, sql);
    }

    private void assertCastLongFail(int castTo) throws Exception {
        assertQuery("create table y as (" +
                "select * from (select rnd_long(0, 30, 2) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")")
                .fails(93, "unsupported cast");
    }

    private void assertCastShort(String expectedData, int castTo) throws Exception {
        assertCastShort(expectedData, castTo, 1024, 2048);
    }

    private void assertCastShort(String expectedData, int castTo, int min, int max) throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(castTo) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select rnd_short(" + min + ", " + max + ") a from long_sequence(20))), cast(a as " + ColumnType.nameOf(castTo) + ")";

        assertCast(expectedData, expectedMeta, sql);
    }

    private void assertCastShortFail(int castTo) throws Exception {
        assertQuery("create table y as (" +
                "select * from (select rnd_short(2,10) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")")
                .fails(90, "unsupported cast");
    }

    private void assertCastStringFail(int castTo) throws Exception {
        assertQuery("create table y as (" +
                "select * from (select rnd_str(5,10,2) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")")
                .fails(90, "unsupported cast");
    }

    private void assertCastSymbolFail(int castTo) throws Exception {
        assertQuery("create table y as (" +
                "select rnd_symbol(4,6,10,2) a from long_sequence(20)" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")")
                .fails(79, "unsupported cast");
    }

    private void assertCastTimestamp(String expectedData, int castTo) throws Exception {
        String expectedMeta = "{\"columnCount\":1,\"columns\":[{\"index\":0,\"name\":\"a\",\"type\":\"" + ColumnType.nameOf(castTo) + "\"}],\"timestampIndex\":-1}";

        String sql = "create table y as (" +
                "select * from (select rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2) a from long_sequence(20))" +
                "), cast(a as " + ColumnType.nameOf(castTo) + ")";

        assertCast(expectedData, expectedMeta, sql);
    }

    private void assertCastToDecimalFail(String sourceExpr, int sourceType) throws Exception {
        String prefix = "create table y as (select " + sourceExpr + " a from long_sequence(2)), cast(";
        assertQuery(prefix + "a as decimal(20,2))")
                .fails(prefix.length(), "unsupported cast [column=a, from=" + ColumnType.nameOf(sourceType) + ", to=DECIMAL(20,2)]");
    }

    private void assertCreateTableAsSelect(CharSequence expectedMetadata, CharSequence sql, Fiddler fiddler) throws Exception {
        // create source table
        execute("create table X (a int, b int, t timestamp) timestamp(t)");
        engine.releaseAllWriters();

        try (CairoEngine engine = new CairoEngine(configuration) {
            @Override
            public TableReader getReader(TableToken tableToken, ResourcePoolSupervisor<TableReader> readerPoolSupervisor) {
                fiddler.run(this);
                return super.getReader(tableToken, readerPoolSupervisor);
            }

            @Override
            public TableReader getReader(TableToken tableToken, long metadataVersion, ResourcePoolSupervisor<TableReader> readerPoolSupervisor) {
                fiddler.run(this);
                return super.getReader(tableToken, metadataVersion, readerPoolSupervisor);
            }
        }) {
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine)
            ) {
                execute(compiler, sql, sqlExecutionContext);
                Assert.assertTrue(fiddler.isHappy());
                try (TableReader reader = engine.getReader("Y")) {
                    sink.clear();
                    reader.getMetadata().toJson(sink);
                    TestUtils.assertEquals(expectedMetadata, sink);
                }

                Assert.assertEquals(0, engine.getBusyReaderCount());
            }
        }
    }

    private void assertException(FilesFacade ff, CharSequence sql, CharSequence message) throws Exception {
        assertMemoryLeak(ff, () -> assertQuery(sql)
                .noLeakCheck()
                .fails(13, message));
    }

    private void assertFirstLastTimestampOutOfDateAfterDropColumn(String walMode, String query, String expectedTs) throws Exception {
        createFirstLastTimestampTable(walMode);
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()
        ) {
            assertFirstLastTimestampCursor(factory, expectedTs);
            assertFirstLastTimestampCursor(factory, expectedTs);

            execute("ALTER TABLE tab DROP COLUMN a");
            drainWalQueue();
            assertFirstLastTimestampPlanOutOfDate(factory);
        }
        final String column = query.substring(7, query.indexOf('('));
        assertQuery(query)
                .noLeakCheck()
                .expectSize()
                .returns(column + '\n' + expectedTs + '\n');
        execute("DROP TABLE tab");
    }

    private void assertInsertAsSelectIOError(AtomicBoolean inError, FilesFacade ff) throws Exception {
        assertMemoryLeak(
                ff,
                () -> {
                    execute("create table x (a INT, b INT)");
                    try {
                        execute("insert into x select rnd_int() int1, rnd_int() int2 from long_sequence(1000000)");
                        Assert.fail();
                    } catch (CairoException | CairoError ignore) {
                    }

                    inError.set(false);

                    try (TableWriter w = getWriter("x")) {
                        Assert.assertEquals(0, w.size());
                    }

                    execute("insert into x select rnd_int() int1, rnd_int() int2 from long_sequence(1000000)");
                    try (TableWriter w = getWriter("x")) {
                        Assert.assertEquals(1000000, w.size());
                    }

                    try (TableReader reader = getReader("x")) {
                        Assert.assertEquals(1000000, reader.size());
                    }
                }
        );
    }

    private void assertWithReorder(String expected, String setOperation) throws Exception {
        assertQuery("select avg(event) from ict " + " " + setOperation + " " + "select distinct avg(event) from ict")
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns(expected);
        assertQuery("select distinct avg(event) from ict" + " " + setOperation + " " + "select avg(event) from ict ")
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns(expected);
    }

    private void selectDoubleInListWithBindVariable() throws Exception {
        assertQuery("select * from x where c in (:val)")
                .returns("c\n1.0\n");

        bindVariableService.clear();
    }

    private void selectLongInListWithBindVariable() throws Exception {
        assertQuery("select * from x where c in (:val)")
                .returns("c\n1\n");

        bindVariableService.clear();
    }

    private void testGeoHashWithBits(String columnSize, String geoHash, String expected) throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select geohash from geohash")
                    .ddl(String.format("create table geohash (geohash geohash(%s))", columnSize))
                    .expectSize()
                    .returns("geohash\n");
            execute(String.format("insert into geohash values(%s)", geoHash));
            assertQuery("geohash")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns(expected);
        });
    }

    private void testInsertAsSelect(CharSequence expectedData, CharSequence ddl, CharSequence insert, CharSequence select) throws Exception {
        execute(ddl);
        execute(insert);
        assertQuery(select)
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns(expectedData);
    }

    private void testInsertAsSelectError(
            CharSequence ddl,
            CharSequence insert,
            int errorPosition,
            CharSequence errorMessage
    ) throws Exception {
        if (ddl != null) {
            execute(ddl);
        }
        assertExceptionNoLeakCheck(insert, errorPosition, errorMessage);
    }

    private void testInsertAsSelectError(
            CharSequence ddl,
            CharSequence insert,
            CharSequence errorMessage
    ) throws Exception {
        if (ddl != null) {
            execute(ddl);
        }
        try {
            assertExceptionNoLeakCheck(insert);
        } catch (Throwable e) {
            Assert.assertSame(ImplicitCastException.class, e.getClass());
            if (e instanceof FlyweightMessageContainer) {
                TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), errorMessage);
            } else {
                Assert.fail();
            }
        }
    }

    private interface Fiddler {
        boolean isHappy();

        void run(CairoEngine engine);
    }

    // Records what compileBatch() passes to its callback: every statement's text, and the rows of
    // each SELECT. Runs every other statement, so that the next one sees its effect. Before the
    // given postCompile() call, the callback runs the given DDL, as a concurrent client would
    // between the compile of a statement and its execution.
    private static class RecordingBatchCallback implements BatchCallback {
        private final SqlExecutionContext executionContext;
        private final StringSink log = new StringSink();
        private final StringSink preCompileLog = new StringSink();
        private final int schemaChangePostCompile;
        private final String schemaChangeSql;
        private int postCompileCount;

        private RecordingBatchCallback(SqlExecutionContext executionContext, int schemaChangePostCompile, @Nullable String schemaChangeSql) {
            this.executionContext = executionContext;
            this.schemaChangePostCompile = schemaChangePostCompile;
            this.schemaChangeSql = schemaChangeSql;
        }

        @Override
        public void postCompile(SqlCompiler compiler, CompiledQuery cq, CharSequence queryText) throws Exception {
            log.put('[').put(queryText).put("]\n");
            if (++postCompileCount == schemaChangePostCompile) {
                engine.execute(schemaChangeSql, executionContext);
            }
            switch (cq.getType()) {
                case SELECT -> {
                    try (
                            RecordCursorFactory factory = cq.getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(executionContext)
                    ) {
                        final RecordMetadata metadata = factory.getMetadata();
                        CursorPrinter.println(metadata, log);
                        final Record record = cursor.getRecord();
                        while (cursor.hasNext()) {
                            CursorPrinter.println(record, metadata, log);
                        }
                    } catch (TableReferenceOutOfDateException e) {
                        log.put("out of date\n");
                        throw e;
                    }
                }
                case CREATE_TABLE -> {
                    try (Operation op = cq.getOperation(); OperationFuture future = op.execute(executionContext, null)) {
                        future.await();
                    }
                }
                default -> {
                    try (OperationFuture future = cq.execute(null)) {
                        future.await();
                    }
                }
            }
        }

        @Override
        public boolean preCompile(SqlCompiler compiler, CharSequence sqlText) {
            preCompileLog.put(sqlText).put('\n');
            return true;
        }
    }

    // Runs the given DDL just before the given code generation of a SELECT plan, as a concurrent
    // client would between binding recording a table's metadata version and the generation
    // checking the table's reader against that version.
    private static class SchemaChangingCompiler extends SqlCompilerImpl {
        private final int schemaChangeGeneration;
        private final String schemaChangeSql;
        private int generationCount;

        private SchemaChangingCompiler(CairoEngine engine, int schemaChangeGeneration, @Nullable String schemaChangeSql) {
            super(engine);
            this.schemaChangeGeneration = schemaChangeGeneration;
            this.schemaChangeSql = schemaChangeSql;
        }

        @Override
        protected RecordCursorFactory generateSelectOneShot(
                QueryModel selectQueryModel,
                @Nullable Subquery subquery,
                SqlExecutionContext executionContext,
                boolean generateProgressLogger
        ) throws SqlException {
            if (++generationCount == schemaChangeGeneration) {
                engine.execute(schemaChangeSql, executionContext);
            }
            return super.generateSelectOneShot(selectQueryModel, subquery, executionContext, generateProgressLogger);
        }
    }

    // Emulates an edition compiler that consumes OWNED BY '<principal>' after the
    // CREATE LIVE VIEW statement body, the way enterprise does: read the clause off
    // the lexer, record it, and hand whatever follows to the default hook, which
    // rejects any leftover token.
    static class OwnedByLiveViewCompilerWrapper extends SqlCompilerImpl {
        String ownedBy;

        OwnedByLiveViewCompilerWrapper(CairoEngine engine) {
            super(engine);
        }

        @Override
        public CreateLiveViewOperationBuilder parseCreateLiveViewExt(
                GenericLexer lexer,
                SqlExecutionContext executionContext,
                CreateLiveViewOperationBuilderImpl builder,
                @Nullable CharSequence tok
        ) throws SqlException {
            if (tok != null && Chars.equalsLowerCaseAscii(tok, "owned")) {
                final CharSequence by = SqlUtil.fetchNext(lexer);
                if (by == null || !SqlKeywords.isByKeyword(by)) {
                    throw SqlException.$(lexer.lastTokenPosition(), "BY expected");
                }
                final CharSequence principal = SqlUtil.fetchNext(lexer);
                if (principal == null) {
                    throw SqlException.$(lexer.getPosition(), "principal expected");
                }
                ownedBy = Chars.toString(GenericLexer.unquote(principal));
                return super.parseCreateLiveViewExt(lexer, executionContext, builder, SqlUtil.fetchNext(lexer));
            }
            return super.parseCreateLiveViewExt(lexer, executionContext, builder, tok);
        }
    }

    // Emulates an edition whose CREATE MATERIALIZED VIEW suffix is OWNED BY '<principal>'. The boundary
    // callback deliberately recognizes the complete two-token prefix so a projected column called owned
    // remains ordinary EXPIRE ROWS predicate content.
    static class OwnedByExpireRowsCompilerWrapper extends SqlCompilerImpl {
        String ownedBy;

        OwnedByExpireRowsCompilerWrapper(CairoEngine engine) {
            super(engine);
        }

        @Override
        public boolean isExpireRowsClauseBoundary(GenericLexer lexer, CharSequence tok) throws SqlException {
            if (!Chars.equalsLowerCaseAscii(tok, "owned")) {
                return false;
            }
            final CharSequence next = SqlUtil.fetchNext(lexer);
            if (next == null) {
                return false;
            }
            final boolean ownedBy = SqlKeywords.isByKeyword(next);
            lexer.unparseLast();
            return ownedBy;
        }

        @Override
        public CreateMatViewOperationBuilder parseCreateMatViewExt(
                GenericLexer lexer,
                SqlExecutionContext executionContext,
                CreateMatViewOperationBuilder builder,
                @Nullable CharSequence tok
        ) throws SqlException {
            if (tok != null && Chars.equalsLowerCaseAscii(tok, "owned")) {
                final CharSequence by = SqlUtil.fetchNext(lexer);
                if (by == null || !SqlKeywords.isByKeyword(by)) {
                    throw SqlException.$(lexer.lastTokenPosition(), "BY expected");
                }
                final CharSequence principal = SqlUtil.fetchNext(lexer);
                if (principal == null) {
                    throw SqlException.$(lexer.getPosition(), "principal expected");
                }
                ownedBy = Chars.toString(GenericLexer.unquote(principal));
                return super.parseCreateMatViewExt(lexer, executionContext, builder, SqlUtil.fetchNext(lexer));
            }
            return super.parseCreateMatViewExt(lexer, executionContext, builder, tok);
        }
    }

    static class SqlCompilerWrapper extends SqlCompilerImpl {
        boolean addColumnSuffixCalled;
        boolean compileDropOtherCalled;
        boolean createLiveViewSuffixCalled;
        boolean createMatViewSuffixCalled;
        boolean createTableSuffixCalled;
        boolean createViewSuffixCalled;
        boolean dropTableCalled;
        boolean parseShowSqlCalled;
        boolean unknownAlterStatementCalled;

        SqlCompilerWrapper(CairoEngine engine) {
            super(engine);
        }

        @Override
        public CreateLiveViewOperationBuilder parseCreateLiveViewExt(
                GenericLexer lexer,
                SqlExecutionContext executionContext,
                CreateLiveViewOperationBuilderImpl builder,
                @Nullable CharSequence tok
        ) throws SqlException {
            createLiveViewSuffixCalled = true;
            return super.parseCreateLiveViewExt(lexer, executionContext, builder, tok);
        }

        @Override
        public CreateMatViewOperationBuilder parseCreateMatViewExt(
                GenericLexer lexer,
                SqlExecutionContext executionContext,
                CreateMatViewOperationBuilder builder,
                @Nullable CharSequence tok
        ) throws SqlException {
            createMatViewSuffixCalled = true;
            return super.parseCreateMatViewExt(lexer, executionContext, builder, tok);
        }

        @Override
        public CreateTableOperationBuilder parseCreateTableExt(
                GenericLexer lexer,
                SqlExecutionContext executionContext,
                CreateTableOperationBuilder builder,
                @Nullable CharSequence tok
        ) throws SqlException {
            createTableSuffixCalled = true;
            return super.parseCreateTableExt(lexer, executionContext, builder, tok);
        }

        @Override
        public CreateViewOperationBuilder parseCreateViewExt(
                GenericLexer lexer,
                SqlExecutionContext executionContext,
                CreateViewOperationBuilder builder,
                @Nullable CharSequence tok
        ) throws SqlException {
            createViewSuffixCalled = true;
            return super.parseCreateViewExt(lexer, executionContext, builder, tok);
        }

        @Override
        public int parseShowSql(GenericLexer lexer, QueryModel model, CharSequence tok, ObjectPool<ExpressionNode> expressionNodePool) throws SqlException {
            parseShowSqlCalled = true;
            return super.parseShowSql(lexer, model, tok, expressionNodePool);
        }

        @Override
        protected void addColumnSuffix(
                SqlExecutionContext executionContext,
                CharSequence tok,
                TableToken tableToken,
                AlterOperationBuilder alterOperationBuilder
        ) throws SqlException {
            addColumnSuffixCalled = true;
            super.addColumnSuffix(executionContext, tok, tableToken, alterOperationBuilder);
        }

        @Override
        protected void compileAlterExt(SqlExecutionContext executionContext, CharSequence tok) throws SqlException {
            unknownAlterStatementCalled = true;
            super.compileAlterExt(executionContext, tok);
        }

        @Override
        protected void compileDropOther(@NotNull SqlExecutionContext executionContext, @NotNull CharSequence tok, int position) throws SqlException {
            compileDropOtherCalled = true;
            super.compileDropOther(executionContext, tok, position);
        }
    }

    private static class StaleOnceContext extends SqlExecutionContextImpl {
        private boolean hasInjected;

        private StaleOnceContext() {
            super(engine, 1);
            with(AllowAllSecurityContext.INSTANCE);
        }

        @Override
        public TableReader getReader(TableToken token) {
            if (!hasInjected && token.getTableName().equals("t")) {
                hasInjected = true;
                throw TableReferenceOutOfDateException.of(token);
            }
            return super.getReader(token);
        }
    }
}

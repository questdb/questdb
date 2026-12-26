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

package io.questdb.test.cairo.mv;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultDdlListener;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.security.ReadOnlySecurityContext;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.RecordToRowCopierUtils;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.ObjList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * ALTER MATERIALIZED VIEW ... ADD COLUMN and DROP COLUMN change a view's columns in place, one column per
 * statement, and RENAME COLUMN fails with the workaround in its message. The view's refresh maps the columns of
 * its SQL to the view's by name, so a column the SQL does not produce reads NULL, and a column of the SQL the view
 * lacks is ignored; materialized_views() reports both in unmapped_view_columns and ignored_query_columns.
 * <p>
 * Expected rows come from the base rows each test inserts: a view bucket holds the last price and amount of its
 * symbol's base rows within the hour.
 */
public class MatViewColumnDdlTest extends AbstractCairoTest {
    // VIEW_SQL and the highest price of the bucket, hi
    private static final String HI_VIEW_SQL = "SELECT ts, sym, last(price) AS price, last(amount) AS amount, max(price) AS hi FROM base SAMPLE BY 1h";
    private static final String RENAME_HINT = "cannot modify materialized view: renaming materialized view columns is not supported; "
            + "add the new column, change the view SQL with ALTER MATERIALIZED VIEW ... AS, then drop the old column";
    // the columns of the view that VIEW_SQL creates, as assertColumns() prints them
    private static final String VIEW_COLUMNS = """
            column\ttype
            ts\tTIMESTAMP
            sym\tSYMBOL
            price\tDOUBLE
            amount\tDOUBLE
            """;
    private static final String VIEW_SQL = "SELECT ts, sym, last(price) AS price, last(amount) AS amount FROM base SAMPLE BY 1h";

    @Override
    @Before
    public void setUp() {
        // The tests assert INFO lines of these classes, which the async log drops while its ring is full.
        LogFactory.enableGuaranteedLogging(MatViewRefreshJob.class, SqlCompilerImpl.class);
        super.setUp();
    }

    @Override
    @After
    public void tearDown() throws Exception {
        try {
            super.tearDown();
        } finally {
            LogFactory.disableGuaranteedLogging(MatViewRefreshJob.class, SqlCompilerImpl.class);
        }
    }

    @Test
    public void testAddColumnAuthorizationErrorFailsStatement() throws Exception {
        // ADD COLUMN compiles the view's SQL under the caller's context. A caller who may not read the base gets the
        // authorization error, and the statement fails instead of skipping the cast check as for a SQL that does
        // not compile. DROP COLUMN only parses the SQL, which reads no table.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            final TableToken baseToken = engine.verifyTableName("base");
            final AllowAllSecurityContext noBaseSelect = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    denySelectOnBase(tableToken, baseToken);
                }

                @Override
                public void authorizeSelectOnAnyColumn(TableToken tableToken) {
                    denySelectOnBase(tableToken, baseToken);
                }
            };
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(noBaseSelect)) {
                try {
                    execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT", context);
                    Assert.fail("ADD COLUMN must fail without SELECT on the base table");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isAuthorizationError());
                    TestUtils.assertContains(e.getFlyweightMessage(), "no SELECT on base");
                }
                execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN amount", context);
            }
            drainWalAndMatViewQueues();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    """);
        });
    }

    @Test
    public void testAddColumnAfterViewStateRemoved() throws Exception {
        // A concurrent DROP MATERIALIZED VIEW can remove the view's state after ADD COLUMN resolved the view: the
        // check then has nowhere to keep the mapping, and materialized_views() reports it unknown.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            final TableToken viewToken = engine.verifyTableName("price_1h");
            engine.getMatViewStateStore().removeViewState(viewToken);
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
            assertMappingUnknown("price_1h");
            drainWalQueue();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    amount\tDOUBLE
                    extra\tINT
                    """);
            execute("DROP MATERIALIZED VIEW price_1h");
            drainWalQueue();
            Assert.assertNull(engine.getTableTokenIfExists("price_1h"));
        });
    }

    @Test
    public void testAddColumnCheckCancelled() throws Exception {
        // A statement cancelled while ADD COLUMN's check compiles the view's SQL fails, and adds nothing.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            final TableToken baseToken = engine.verifyTableName("base");
            final AllowAllSecurityContext cancelOnBaseRead = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    if (tableToken.equals(baseToken)) {
                        throw CairoException.queryCancelled();
                    }
                }
            };
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(cancelOnBaseRead)) {
                try {
                    execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT", context);
                    Assert.fail("a cancelled ADD COLUMN must fail");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isCancellation());
                    TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                }
            }
            drainWalQueue();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    amount\tDOUBLE
                    """);
            assertMapping("price_1h", "", "");
        });
    }

    @Test
    public void testAddColumnCheckSkippedWhenQueryFails() throws Exception {
        // A query that compiles but cannot open its cursor gives ADD COLUMN's check no columns either, so the check
        // is skipped and logged as for a SQL that does not compile.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            final TableToken baseToken = engine.verifyTableName("base");
            final AllowAllSecurityContext failOnBaseRead = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    if (tableToken.equals(baseToken)) {
                        throw CairoException.nonCritical().put("could not open base");
                    }
                }
            };
            final LogCapture logCapture = new LogCapture();
            logCapture.start();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(failOnBaseRead)) {
                execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT", context);
                logCapture.waitForRegex("could not compile materialized view SQL, skipping the type check of the new column \\[view=price_1h~\\d+, column=extra, error=could not open base\\]");
            } finally {
                logCapture.stop();
            }
            assertMappingUnknown("price_1h");
            drainWalQueue();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    amount\tDOUBLE
                    extra\tINT
                    """);
        });
    }

    @Test
    public void testAddColumnOptions() throws Exception {
        // ADD COLUMN takes the column options of ALTER TABLE: SYMBOL CAPACITY, CACHE or NOCACHE, and INDEX.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN tag SYMBOL CAPACITY 512 NOCACHE INDEX");
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN IF NOT EXISTS tag SYMBOL");
            drainWalAndMatViewQueues();
            assertQuery("SELECT \"column\", type, indexed, symbolCached, symbolCapacity FROM table_columns('price_1h') WHERE \"column\" = 'tag'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            column\ttype\tindexed\tsymbolCached\tsymbolCapacity
                            tag\tSYMBOL\ttrue\tfalse\t512
                            """);
            final String sql = "ALTER MATERIALIZED VIEW price_1h ADD COLUMN IF NOT EXISTS tag INT";
            assertExceptionNoLeakCheck(
                    sql,
                    sql.indexOf("INT"),
                    "column already exists with a different column type [current type=SYMBOL, requested type=INT]"
            );
            assertMapping("price_1h", "tag", "");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testAddColumnReadsNullUntilSqlProducesIt() throws Exception {
        // A passthrough view's SQL, SELECT *, produces every base column, also one the base gains later. The view
        // ignores such a column until view ADD COLUMN adds it; from then on, refresh writes it in the rows it
        // recomputes. A passthrough view refreshes the microseconds that base rows touch, so the rows refreshed
        // before the view had the column read NULL until RANGE recomputes them. A column the SQL does not produce
        // reads NULL in every row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW trades_copy AS (SELECT * FROM trades) PARTITION BY DAY");
            execute("INSERT INTO trades VALUES ('a', 1.5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("trades_copy", "", "");

            execute("ALTER TABLE trades ADD COLUMN qty INT");
            execute("INSERT INTO trades VALUES ('b', 2.5, '2024-01-01T00:20:00.000000Z', 2)");
            drainWalAndMatViewQueues();
            assertMapping("trades_copy", "", "qty");
            assertQuery("trades_copy").timestamp("ts").noLeakCheck().expectSize().returns("""
                    sym\tprice\tts
                    a\t1.5\t2024-01-01T00:10:00.000000Z
                    b\t2.5\t2024-01-01T00:20:00.000000Z
                    """);

            execute("ALTER MATERIALIZED VIEW trades_copy ADD COLUMN qty INT");
            // the check that ADD COLUMN runs maps the SQL's qty to the new column
            assertMapping("trades_copy", "", "");
            drainWalAndMatViewQueues();
            assertQuery("trades_copy").timestamp("ts").noLeakCheck().expectSize().returns("""
                    sym\tprice\tts\tqty
                    a\t1.5\t2024-01-01T00:10:00.000000Z\tnull
                    b\t2.5\t2024-01-01T00:20:00.000000Z\tnull
                    """);

            execute("INSERT INTO trades VALUES ('c', 3.5, '2024-01-01T00:30:00.000000Z', 3)");
            drainWalAndMatViewQueues();
            assertQuery("trades_copy").timestamp("ts").noLeakCheck().expectSize().returns("""
                    sym\tprice\tts\tqty
                    a\t1.5\t2024-01-01T00:10:00.000000Z\tnull
                    b\t2.5\t2024-01-01T00:20:00.000000Z\tnull
                    c\t3.5\t2024-01-01T00:30:00.000000Z\t3
                    """);

            // RANGE recomputes the rows from the base, which holds no qty for the row written before the base had it
            execute("REFRESH MATERIALIZED VIEW trades_copy RANGE FROM '2024-01-01T00:00' TO '2024-01-01T00:59'");
            drainWalAndMatViewQueues();
            assertQuery("trades_copy").timestamp("ts").noLeakCheck().expectSize().returns("""
                    sym\tprice\tts\tqty
                    a\t1.5\t2024-01-01T00:10:00.000000Z\tnull
                    b\t2.5\t2024-01-01T00:20:00.000000Z\t2
                    c\t3.5\t2024-01-01T00:30:00.000000Z\t3
                    """);

            // the SQL produces no note: the column stays NULL, also in the rows refreshed after it was added
            execute("ALTER MATERIALIZED VIEW trades_copy ADD COLUMN note INT");
            assertMapping("trades_copy", "note", "");
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW trades_copy RANGE FROM '2024-01-01T00:00' TO '2024-01-01T00:59'");
            drainWalAndMatViewQueues();
            // a RANGE refresh reports its status at the next refresh
            execute("INSERT INTO trades VALUES ('d', 4.5, '2024-01-01T00:40:00.000000Z', 4)");
            drainWalAndMatViewQueues();
            assertQuery("trades_copy").timestamp("ts").noLeakCheck().expectSize().returns("""
                    sym\tprice\tts\tqty\tnote
                    a\t1.5\t2024-01-01T00:10:00.000000Z\tnull\tnull
                    b\t2.5\t2024-01-01T00:20:00.000000Z\t2\tnull
                    c\t3.5\t2024-01-01T00:30:00.000000Z\t3\tnull
                    d\t4.5\t2024-01-01T00:40:00.000000Z\t4\tnull
                    """);
            assertMapping("trades_copy", "note", "");
            assertViewValid("trades_copy");
        });
    }

    @Test
    public void testAlterMatViewForms() throws Exception {
        // The forms ALTER MATERIALIZED VIEW has besides the column DDL keep their grammar. A statement of no known
        // form lists them all, AS and WITH BASE included, which AlterMatViewAsTest covers.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            final String expected = "'add', 'alter', 'as', 'convert', 'drop', 'rename', 'resume', 'set', 'suspend' or 'with' expected";
            for (String sql : new String[]{
                    "ALTER MATERIALIZED VIEW price_1h",
                    "ALTER MATERIALIZED VIEW price_1h;"
            }) {
                final int semicolon = sql.indexOf(';');
                assertExceptionNoLeakCheck(sql, semicolon > -1 ? semicolon : sql.length(), expected);
            }
            for (String form : new String[]{"foobar"}) {
                final String sql = "ALTER MATERIALIZED VIEW price_1h " + form;
                assertExceptionNoLeakCheck(sql, sql.indexOf(form), expected);
            }
            final String rebase = "ALTER MATERIALIZED VIEW price_1h REBASE foo";
            assertExceptionNoLeakCheck(rebase, rebase.indexOf("foo"), "'wal' expected");

            execute("ALTER MATERIALIZED VIEW price_1h ALTER COLUMN sym ADD INDEX");
            execute("ALTER MATERIALIZED VIEW price_1h SET TTL 2 WEEKS");
            execute("ALTER MATERIALIZED VIEW price_1h SET EXPIRE ROWS WHEN price < 2.0");
            drainWalQueue();
            assertQuery("SELECT expire_clause IS NULL no_policy FROM materialized_views()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("no_policy\nfalse\n");
            execute("ALTER MATERIALIZED VIEW price_1h DROP EXPIRE");
            drainWalQueue();
            assertQuery("SELECT expire_clause IS NULL no_policy FROM materialized_views()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("no_policy\ntrue\n");
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("price_1h")));
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("price_1h")));
            assertQuery("SELECT \"column\", indexed FROM table_columns('price_1h') WHERE \"column\" = 'sym'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("column\tindexed\nsym\ttrue\n");
            assertQuery("SELECT ttlValue, ttlUnit FROM tables() WHERE table_name = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("ttlValue\tttlUnit\n2\tWEEK\n");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testAddColumnValidationOnlyKeepsMapping() throws Exception {
        // A statement that is only validated reports what the check finds, and changes nothing.
        Assert.assertFalse(RecordToRowCopierUtils.isCopierConvertible(ColumnType.SYMBOL, ColumnType.LONG));
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN sym");
            drainWalQueue();
            try (
                    SqlExecutionContextImpl validationContext = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE);
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                validationContext.setValidationOnly(true);
                compiler.compile("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT", validationContext);
                final String sql = "ALTER MATERIALIZED VIEW price_1h ADD COLUMN sym LONG";
                try {
                    compiler.compile(sql, validationContext);
                    Assert.fail("the cast check must run on validation too");
                } catch (SqlException e) {
                    TestUtils.assertEquals("inconvertible types: SYMBOL -> LONG [from=sym, to=sym]", e.getFlyweightMessage());
                    Assert.assertEquals(sql.indexOf("sym LONG"), e.getPosition());
                }
            }
            // the mapping the last refresh built, without the view column sym that DROP COLUMN took out
            assertMapping("price_1h", "", "sym");
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    price\tDOUBLE
                    amount\tDOUBLE
                    """);
        });
    }

    @Test
    public void testCastCheckRightAfterAlterAsAcceptsNewSqlType() throws Exception {
        // ADD COLUMN right after ALTER ... AS checks the cast from the column of the new SQL, which it waits for: a
        // DOUBLE column takes the DOUBLE that replaces the SYMBOL the old SQL produced, as when the view's WAL applies
        // between the statements.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (SELECT ts, sym, last(price) AS price, last(sym) AS tag FROM base SAMPLE BY 1h) PARTITION BY DAY");
            insertBaseRows();
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN tag");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT ts, sym, last(price) AS price, avg(price) AS tag FROM base SAMPLE BY 1h)");
            final AtomicBoolean isWaitSeen = armSeamDrain("price_1h");
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN tag DOUBLE");
            Assert.assertTrue(isWaitSeen.get());
            drainWalQueue();
            execute("INSERT INTO base VALUES ('a', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
            drainWalAndMatViewQueues();
            // the refresh recomputes the 01:00 bucket only: avg(4.5, 5.5) = 5.0
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns("""
                    ts\tsym\tprice\ttag
                    2024-01-01T00:00:00.000000Z\ta\t3.5\tnull
                    2024-01-01T00:00:00.000000Z\tb\t2.5\tnull
                    2024-01-01T01:00:00.000000Z\ta\t5.5\t5.0
                    """);
            assertMapping("price_1h", "", "");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testCastCheckRightAfterAlterAsChecksNewSql() throws Exception {
        // ADD COLUMN right after ALTER ... AS waits until the view's WAL applies the new SQL, and checks the cast from
        // the column the new SQL produces, as when the WAL applies between the statements: a CHAR column cannot take
        // its DOUBLE, and a DOUBLE column can.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT ts, sym, last(price) AS price, last(amount) AS amount, avg(price) AS x FROM base SAMPLE BY 1h)");
            final TableToken viewToken = engine.verifyTableName("price_1h");
            final long viewSeqTxn = engine.getTableSequencerAPI().getTxnTracker(viewToken).getSeqTxn();
            final AtomicBoolean isWaitSeen = armSeamDrain("price_1h");
            final String addChar = "ALTER MATERIALIZED VIEW price_1h ADD COLUMN x CHAR";
            try {
                execute(addChar);
                Assert.fail("ADD COLUMN must refuse a CHAR column for the DOUBLE of the new SQL");
            } catch (SqlException e) {
                TestUtils.assertEquals("inconvertible types: DOUBLE -> CHAR [from=x, to=x]", e.getFlyweightMessage());
                Assert.assertEquals(addChar.indexOf("x CHAR"), e.getPosition());
            }
            Assert.assertTrue(isWaitSeen.get());
            Assert.assertEquals(viewSeqTxn, engine.getTableSequencerAPI().getTxnTracker(viewToken).getSeqTxn());
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    amount\tDOUBLE
                    """);

            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN x DOUBLE");
            drainWalQueue();
            execute("INSERT INTO base VALUES ('a', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
            drainWalAndMatViewQueues();
            // the refresh recomputes the 01:00 bucket only: avg(4.5, 5.5) = 5.0
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns("""
                    ts\tsym\tprice\tamount\tx
                    2024-01-01T00:00:00.000000Z\ta\t3.5\t30.0\tnull
                    2024-01-01T00:00:00.000000Z\tb\t2.5\t20.0\tnull
                    2024-01-01T01:00:00.000000Z\ta\t5.5\t50.0\t5.0
                    """);
            // FULL computes x for every bucket: avg(1.5, 3.5) = 2.5 for a at 00:00
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns("""
                    ts\tsym\tprice\tamount\tx
                    2024-01-01T00:00:00.000000Z\ta\t3.5\t30.0\t2.5
                    2024-01-01T00:00:00.000000Z\tb\t2.5\t20.0\t2.5
                    2024-01-01T01:00:00.000000Z\ta\t5.5\t50.0\t5.0
                    """);
            assertMapping("price_1h", "", "");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testCastRefusal() throws Exception {
        // When the view's SQL produces the added column's name, refresh writes that column into the new one, so ADD
        // COLUMN refuses a type that has no copier conversion from the SQL's, with the error refresh would give.
        Assert.assertFalse(RecordToRowCopierUtils.isCopierConvertible(ColumnType.SYMBOL, ColumnType.LONG));
        Assert.assertTrue(RecordToRowCopierUtils.isCopierConvertible(ColumnType.SYMBOL, ColumnType.VARCHAR));
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, tag SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW trades_copy AS (SELECT ts, sym, tag, price FROM trades) PARTITION BY DAY");
            execute("INSERT INTO trades VALUES ('a', 'x', 1.5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW trades_copy DROP COLUMN tag");
            drainWalAndMatViewQueues();

            final String addLong = "ALTER MATERIALIZED VIEW trades_copy ADD COLUMN tag LONG";
            assertExceptionNoLeakCheck(addLong, addLong.indexOf("tag LONG"), "inconvertible types: SYMBOL -> LONG [from=tag, to=tag]");
            // the names compare ignoring case, and the error names each column as its side spells it
            final String addUpperLong = "ALTER MATERIALIZED VIEW trades_copy ADD COLUMN TAG LONG";
            assertExceptionNoLeakCheck(addUpperLong, addUpperLong.indexOf("TAG LONG"), "inconvertible types: SYMBOL -> LONG [from=tag, to=TAG]");
            assertColumns("trades_copy", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    """);

            // a type with a conversion takes the SQL's values from the next refresh on
            execute("ALTER MATERIALIZED VIEW trades_copy ADD COLUMN tag VARCHAR");
            drainWalAndMatViewQueues();
            execute("INSERT INTO trades VALUES ('b', 'y', 2.5, '2024-01-01T00:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQuery("trades_copy").timestamp("ts").noLeakCheck().expectSize().returns("""
                    ts\tsym\tprice\ttag
                    2024-01-01T00:10:00.000000Z\ta\t1.5\t
                    2024-01-01T00:20:00.000000Z\tb\t2.5\ty
                    """);
            assertMapping("trades_copy", "", "");
            assertViewValid("trades_copy");
        });
    }

    @Test
    public void testCastRefusalSkippedWhenSqlDoesNotCompile() throws Exception {
        // A view whose SQL a base table change broke can still take new columns: the cast check needs the SQL's
        // columns, so it is skipped and logged, and the column mapping reads NULL, as after any failed compile.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, tag SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW trades_copy AS (SELECT ts, sym, tag, price FROM trades) PARTITION BY DAY");
            execute("INSERT INTO trades VALUES ('a', 'x', 1.5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW trades_copy DROP COLUMN tag");
            drainWalAndMatViewQueues();
            assertMapping("trades_copy", "", "tag");

            // the view's SQL reads price, so it no longer compiles
            execute("ALTER TABLE trades DROP COLUMN price");
            drainWalAndMatViewQueues();

            final LogCapture logCapture = new LogCapture();
            logCapture.start();
            try {
                execute("ALTER MATERIALIZED VIEW trades_copy ADD COLUMN tag LONG");
                logCapture.waitForRegex("could not compile materialized view SQL, skipping the type check of the new column \\[view=trades_copy~\\d+, column=tag, error=Invalid column: price\\]");
            } finally {
                logCapture.stop();
            }
            assertMappingUnknown("trades_copy");
            drainWalQueue();
            assertColumns("trades_copy", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    tag\tLONG
                    """);
        });
    }

    @Test
    public void testColumnsDifferFromSqlAfterAddAndDrop() throws Exception {
        // After ADD and DROP COLUMN, the view's columns no longer match its SQL's output one to one: refresh copies
        // the matched columns through a projection, leaves the added column NULL and ignores the dropped one.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            Assert.assertNull(getViewState("price_1h").getRecordProjectionForTesting());

            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price");
            drainWalQueue();
            execute("INSERT INTO base VALUES ('b', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
            drainWalAndMatViewQueues();
            // only the 01:00 bucket is recomputed; the 00:00 one keeps the amounts it had
            final String expected = """
                    ts\tsym\tamount\textra
                    2024-01-01T00:00:00.000000Z\ta\t30.0\tnull
                    2024-01-01T00:00:00.000000Z\tb\t20.0\tnull
                    2024-01-01T01:00:00.000000Z\ta\t40.0\tnull
                    2024-01-01T01:00:00.000000Z\tb\t50.0\tnull
                    """;
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(expected);
            Assert.assertNotNull(getViewState("price_1h").getRecordProjectionForTesting());
            assertMapping("price_1h", "extra", "price");

            // FULL rebuilds every bucket through the same mapping
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(expected);
            assertViewValid("price_1h");
            // SHOW CREATE prints the view's columns, which its SQL no longer builds, as a column list
            assertQuery("SHOW CREATE MATERIALIZED VIEW price_1h").noLeakCheck().noRandomAccess().returns(
                    "ddl\nCREATE MATERIALIZED VIEW 'price_1h' (\n"
                            + "\tts TIMESTAMP,\n\tsym SYMBOL NOCACHE,\n\tamount DOUBLE,\n\textra INT\n"
                            + ") WITH BASE 'base' REFRESH IMMEDIATE AS (\n"
                            + VIEW_SQL + "\n) TIMESTAMP(ts) PARTITION BY DAY;\n"
            );
        });
    }

    @Test
    public void testDropColumnBetweenBatchCommits() throws Exception {
        // A view DROP COLUMN that lands between two batch commits of a running refresh reaches the refresh's WAL
        // writer at its next commit, which frees the column's buffer. The refresh rebuilds its copier for the
        // view's new columns and writes the rest of its rows without the dropped column.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 10);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 2);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym VARCHAR, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY MONTH WAL");
            execute("CREATE MATERIALIZED VIEW price_1h AS (SELECT sym, last(price) AS price, ts FROM trades SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            execute("INSERT INTO trades SELECT concat('sym', x), x, timestamp_sequence('2022-02-24', 1000000L*60*60*2) FROM long_sequence(30)");
            drainWalQueue();

            final AtomicInteger batchCommits = new AtomicInteger();
            final LogCapture logCapture = new LogCapture();
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnBatchCommittedForTesting(() -> {
                    if (batchCommits.getAndIncrement() == 0) {
                        try {
                            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price");
                        } catch (SqlException e) {
                            throw new AssertionError(e);
                        }
                    }
                });
                logCapture.start();
                drainMatViewQueue(job);
                logCapture.drain();
            } finally {
                logCapture.stop();
            }
            drainWalQueue();
            Assert.assertTrue(batchCommits.get() > 1);
            logCapture.assertOnlyOnce("view schema changed during refresh, rebuilding record copier \\[view=price_1h~\\d+");

            assertViewValid("price_1h");
            // one base row every 2 hours from 2022-02-24, one view bucket each
            final StringBuilder expected = new StringBuilder("sym\tts\n");
            final DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'");
            for (int i = 1; i <= 30; i++) {
                expected.append("sym").append(i).append('\t')
                        .append(LocalDateTime.of(2022, 2, 24, 0, 0).plusHours(2L * (i - 1)).format(formatter))
                        .append('\n');
            }
            assertQuery("price_1h ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(expected.toString());
            assertMapping("price_1h", "", "price");
        });
    }

    @Test
    public void testDropColumnAtIntervalGapCommit() throws Exception {
        // A refresh commits the rows of one refresh interval before it moves to the next, across a gap. A view DROP
        // COLUMN right after that commit reaches the refresh's WAL writer at its next commit; the copier built for
        // the next interval's rows, and the mapping the view reports, follow the view's new columns.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            // Pins the cost model's gap threshold to 5 seconds, far below the 2-day gaps below, so the refresh keeps
            // the intervals apart whatever the machine's commit and scan speeds.
            final MatViewState state = getViewState("price_1h");
            Assert.assertTrue(state.tryLock());
            try {
                state.setRefreshMetricsForTesting(5_000_000L, 1L, 1L);
            } finally {
                state.unlock();
            }
            execute("INSERT INTO base VALUES ('b', 5.5, 50.0, '2024-01-01T05:10:00.000000Z')");
            execute("INSERT INTO base VALUES ('b', 6.5, 60.0, '2024-01-03T05:10:00.000000Z')");
            execute("INSERT INTO base VALUES ('b', 7.5, 70.0, '2024-01-05T05:10:00.000000Z')");
            drainWalQueue();

            final AtomicInteger gapCommits = new AtomicInteger();
            final LogCapture logCapture = new LogCapture();
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnBatchCommittedForTesting(() -> {
                    if (gapCommits.getAndIncrement() == 0) {
                        try {
                            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price");
                        } catch (SqlException e) {
                            throw new AssertionError(e);
                        }
                    }
                });
                logCapture.start();
                drainMatViewQueue(job);
                logCapture.drain();
            } finally {
                logCapture.stop();
            }
            drainWalQueue();
            Assert.assertEquals(2, gapCommits.get());
            logCapture.assertOnlyOnce("view schema changed during refresh, rebuilding record copier \\[view=price_1h~\\d+");

            assertViewValid("price_1h");
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns("""
                    ts\tsym\tamount
                    2024-01-01T00:00:00.000000Z\ta\t30.0
                    2024-01-01T00:00:00.000000Z\tb\t20.0
                    2024-01-01T01:00:00.000000Z\ta\t40.0
                    2024-01-01T05:00:00.000000Z\tb\t50.0
                    2024-01-03T05:00:00.000000Z\tb\t60.0
                    2024-01-05T05:00:00.000000Z\tb\t70.0
                    """);
            assertMapping("price_1h", "", "price");
        });
    }

    @Test
    public void testDropColumnRightAfterAlterAs() throws Exception {
        // DROP COLUMN right after ALTER ... AS waits until the view's WAL applies the new SQL: the column the new SQL no
        // longer produces drops, and so does one it still produces, which refresh then ignores, as when the WAL applies
        // between the statements.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h)");
            final AtomicBoolean isWaitSeen = armSeamDrain("price_1h");
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN amount");
            Assert.assertTrue(isWaitSeen.get());
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price");
            drainWalQueue();
            execute("INSERT INTO base VALUES ('a', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    """);
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns("""
                    ts\tsym
                    2024-01-01T00:00:00.000000Z\ta
                    2024-01-01T00:00:00.000000Z\tb
                    2024-01-01T01:00:00.000000Z\ta
                    """);
            assertMapping("price_1h", "", "price");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testDropColumnOfPendingAddColumn() throws Exception {
        // ADD and DROP COLUMN read the view's columns from its sequencer, which holds the changes still in the view's
        // WAL: a column added but not yet applied can be dropped, and cannot be added twice.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
            final String addAgain = "ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT";
            assertExceptionNoLeakCheck(addAgain, addAgain.indexOf("extra"), "column 'extra' already exists");
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN extra");
            final String dropAgain = "ALTER MATERIALIZED VIEW price_1h DROP COLUMN extra";
            assertExceptionNoLeakCheck(dropAgain, dropAgain.indexOf("extra"), "Invalid column: extra");
            drainWalAndMatViewQueues();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    amount\tDOUBLE
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testDropProducedColumnAndTimestamp() throws Exception {
        // Dropping a column the SQL produces makes refresh ignore it. The designated timestamp cannot go.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();

            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price");
            drainWalQueue();
            execute("INSERT INTO base VALUES ('a', 5.5, 50.0, '2024-01-01T00:50:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns("""
                    ts\tsym\tamount
                    2024-01-01T00:00:00.000000Z\ta\t50.0
                    2024-01-01T00:00:00.000000Z\tb\t20.0
                    2024-01-01T01:00:00.000000Z\ta\t40.0
                    """);
            assertMapping("price_1h", "", "price");
            assertViewValid("price_1h");

            for (String timestamp : new String[]{"ts", "\"ts\"", "TS"}) {
                final String sql = "ALTER MATERIALIZED VIEW price_1h DROP COLUMN " + timestamp;
                assertExceptionNoLeakCheck(sql, sql.lastIndexOf(timestamp), "cannot drop the designated timestamp column of a materialized view");
            }
            final String dropMissing = "ALTER MATERIALIZED VIEW price_1h DROP COLUMN no_such";
            assertExceptionNoLeakCheck(dropMissing, dropMissing.indexOf("no_such"), "Invalid column: no_such");
            final String dropDropped = "ALTER MATERIALIZED VIEW price_1h DROP COLUMN price";
            assertExceptionNoLeakCheck(dropDropped, dropDropped.lastIndexOf("price"), "Invalid column: price");
            final String dropNothing = "ALTER MATERIALIZED VIEW price_1h DROP COLUMN";
            assertExceptionNoLeakCheck(dropNothing, dropNothing.length(), "column name expected");
            drainWalQueue();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    amount\tDOUBLE
                    """);
        });
    }

    @Test
    public void testFrozenZoneInsertFillsAddedColumn() throws Exception {
        // Below a view's REFRESH LIMIT, where refresh no longer writes, INSERT can fill a column the view gained
        // with ADD COLUMN.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO trades VALUES ('a', 2.0, '2024-09-10T11:00')");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS SELECT sym, last(price) AS price, ts FROM trades SAMPLE BY 1h");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN note INT");
            drainWalAndMatViewQueues();

            // the anchor is min(11:00, now) = 11:00, so rows up to 10:00 lie in the frozen zone
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            execute("INSERT INTO price_1h (sym, price, ts, note) VALUES ('a', 1.5, '2024-09-10T09:00:00.000000Z', 7)");
            drainWalAndMatViewQueues();
            assertQuery("price_1h").timestamp("ts").noLeakCheck().expectSize().returns("""
                    sym\tprice\tts\tnote
                    a\t1.5\t2024-09-10T09:00:00.000000Z\t7
                    """);
        });
    }

    @Test
    public void testGeneratedNameRefusal() throws Exception {
        // A view created before CREATE required explicit column names, whose SQL relies on generated names, copies
        // its SQL's columns by position, which a column added or dropped would shift. ADD and DROP COLUMN refuse it
        // until ALTER ... AS gives its columns explicit names. The check parses the SQL only, so it holds after a
        // base table change breaks the SQL's compile.
        assertMemoryLeak(() -> {
            createBase();
            executeWithoutExplicitNamesCheck("CREATE MATERIALIZED VIEW older AS (SELECT ts, sym, avg(price), avg(amount) FROM base SAMPLE BY 1h) PARTITION BY DAY");
            insertBaseRows();
            drainWalAndMatViewQueues();
            final String columns = """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    avg\tDOUBLE
                    avg1\tDOUBLE
                    """;
            assertColumns("older", columns);
            assertGeneratedNamesRefused("older", "sym");

            // the SQL reads amount, so it no longer compiles
            execute("ALTER TABLE base DROP COLUMN amount");
            drainWalAndMatViewQueues();
            assertGeneratedNamesRefused("older", "sym");
            drainWalQueue();
            assertColumns("older", columns);

            // an unaliased reference to a column whose name is longer than 64 characters has a generated name too
            final String longName = "c".repeat(65);
            execute("CREATE TABLE wide (" + longName + " DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW wide_copy AS (SELECT ts, " + longName + " FROM wide) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            assertGeneratedNamesRefused("wide_copy", longName);
        });
    }

    @Test
    public void testGeneratedNameRefusalLiftedRightAfterNamingAlterAs() throws Exception {
        // DROP and ADD COLUMN right after the ALTER ... AS that names the columns of a SQL relying on generated names
        // wait until the view's WAL applies the new SQL, and take the column change, as when the WAL applies between
        // the statements. Refresh then maps the columns by name.
        assertMemoryLeak(() -> {
            createBase();
            final String namedSql = "SELECT ts, sym, avg(price) AS avg, avg(amount) AS avg1 FROM base SAMPLE BY 1h";
            executeWithoutExplicitNamesCheck("CREATE MATERIALIZED VIEW older AS (SELECT ts, sym, avg(price), avg(amount) FROM base SAMPLE BY 1h) PARTITION BY DAY");
            executeWithoutExplicitNamesCheck("CREATE MATERIALIZED VIEW older2 AS (SELECT ts, sym, avg(price), avg(amount) FROM base SAMPLE BY 1h) PARTITION BY DAY");
            insertBaseRows();
            drainWalAndMatViewQueues();

            execute("ALTER MATERIALIZED VIEW older AS (" + namedSql + ")");
            AtomicBoolean isWaitSeen = armSeamDrain("older");
            execute("ALTER MATERIALIZED VIEW older DROP COLUMN avg1");
            Assert.assertTrue(isWaitSeen.get());
            execute("ALTER MATERIALIZED VIEW older2 AS (" + namedSql + ")");
            isWaitSeen = armSeamDrain("older2");
            execute("ALTER MATERIALIZED VIEW older2 ADD COLUMN extra INT");
            Assert.assertTrue(isWaitSeen.get());
            drainWalQueue();
            execute("INSERT INTO base VALUES ('a', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
            drainWalAndMatViewQueues();
            Assert.assertFalse(getViewState("older").isRecordCopyPositional());
            Assert.assertFalse(getViewState("older2").isRecordCopyPositional());
            // the refresh recomputes the 01:00 bucket only: avg(4.5, 5.5) = 5.0, avg(40.0, 50.0) = 45.0
            assertQuery("older ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns("""
                    ts\tsym\tavg
                    2024-01-01T00:00:00.000000Z\ta\t2.5
                    2024-01-01T00:00:00.000000Z\tb\t2.5
                    2024-01-01T01:00:00.000000Z\ta\t5.0
                    """);
            assertQuery("older2 ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns("""
                    ts\tsym\tavg\tavg1\textra
                    2024-01-01T00:00:00.000000Z\ta\t2.5\t20.0\tnull
                    2024-01-01T00:00:00.000000Z\tb\t2.5\t20.0\tnull
                    2024-01-01T01:00:00.000000Z\ta\t5.0\t45.0\tnull
                    """);
            assertMapping("older", "", "avg1");
            assertMapping("older2", "extra", "");
            assertViewValid("older");
            assertViewValid("older2");
        });
    }

    @Test
    public void testMappingColumnsAfterAddColumn() throws Exception {
        // The mapping is unknown until the view's SQL compiles in this process. ADD COLUMN's check maps the SQL's
        // columns to the view's columns and the new one as soon as the statement returns.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            assertMappingUnknown("price_1h");
            insertBaseRows();
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "", "");

            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
            assertMapping("price_1h", "extra", "");
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN note INT");
            assertMapping("price_1h", "extra,note", "");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('b', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "extra,note", "");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testMappingColumnsAfterDropColumn() throws Exception {
        // DROP COLUMN only parses the view's SQL, and takes the dropped column out of the mapping of the SQL's last
        // compile as soon as the statement returns: the SQL's column of the name is then ignored. The next refresh,
        // which compiles the SQL for the view's new columns, builds the same mapping.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "", "");
            // the statement names the column in another letter case, the mapping names the SQL's column
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN AMOUNT");
            assertMapping("price_1h", "", "amount");
            drainWalQueue();
            assertMapping("price_1h", "", "amount");
            execute("INSERT INTO base VALUES ('b', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "", "amount");
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price");
            // in the order of the SQL's columns, not in the order of the drops
            assertMapping("price_1h", "", "price,amount");
            drainWalQueue();
            execute("INSERT INTO base VALUES ('b', 6.5, 60.0, '2024-01-01T01:30:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "", "price,amount");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testMappingColumnsAfterDropOfColumnSqlLacks() throws Exception {
        // A view column the SQL does not produce leaves the mapping with the column, also one whose ADD COLUMN still
        // waits in the view's WAL, and the SQL's columns keep their verdict.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN note INT");
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN amount");
            assertMapping("price_1h", "extra,note", "amount");
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN tag INT");
            assertMapping("price_1h", "extra,note,tag", "amount");
            // tag's ADD COLUMN has not applied yet
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN Tag");
            assertMapping("price_1h", "extra,note", "amount");
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN extra");
            assertMapping("price_1h", "note", "amount");
            drainWalQueue();
            execute("INSERT INTO base VALUES ('b', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
            drainWalAndMatViewQueues();
            // the refresh's compile agrees
            assertMapping("price_1h", "note", "amount");
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    note\tINT
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testMappingColumnsAfterDropColumnWithoutCompiledMapping() throws Exception {
        // DROP COLUMN compiles nothing, so a mapping that no compile built in this process stays unknown, as does one
        // that a concurrent DROP MATERIALIZED VIEW removed with the view's state. A statement that is only validated
        // changes nothing.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            assertMappingUnknown("price_1h");
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN amount");
            assertMappingUnknown("price_1h");
            insertBaseRows();
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "", "amount");

            try (
                    SqlExecutionContextImpl validationContext = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE);
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                validationContext.setValidationOnly(true);
                compiler.compile("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price", validationContext);
            }
            assertMapping("price_1h", "", "amount");

            final TableToken viewToken = engine.verifyTableName("price_1h");
            engine.getMatViewStateStore().removeViewState(viewToken);
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price");
            assertMappingUnknown("price_1h");
            drainWalQueue();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    """);
            execute("DROP MATERIALIZED VIEW price_1h");
            drainWalQueue();
            Assert.assertNull(engine.getTableTokenIfExists("price_1h"));
        });
    }

    @Test
    public void testMappingColumnsRightAfterAlterAsAndAddColumn() throws Exception {
        // ADD COLUMN right after ALTER ... AS maps the columns of the new SQL, which it waits for: the new SQL produces
        // the added column, so the mapping leaves nothing out before any refresh compiles the new SQL.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT ts, sym, last(price) AS price, last(amount) AS amount, avg(price) AS x FROM base SAMPLE BY 1h)");
            assertMapping("price_1h", "", "x");
            final AtomicBoolean isWaitSeen = armSeamDrain("price_1h");
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN x DOUBLE");
            Assert.assertTrue(isWaitSeen.get());
            assertMapping("price_1h", "", "");
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "", "");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testMappingColumnsNullAfterFailedCompile() throws Exception {
        // A refresh whose compile fails leaves the mapping unknown.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "", "");

            // the view's SQL reads amount, so it no longer compiles; FULL compiles it before it truncates
            execute("ALTER TABLE base DROP COLUMN amount");
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertMappingUnknown("price_1h");
            // the compile error points at amount in the view's SQL
            assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_status\tinvalidation_reason\ninvalid\t[" + VIEW_SQL.indexOf("amount") + "]: Invalid column: amount\n");
        });
    }

    @Test
    public void testMappingColumnsNullAfterRestart() throws Exception {
        // The mapping lives in memory only: a restarted server knows it again only once the view's SQL compiles.
        assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration conf = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getCommitMode() {
                    return configuration.getCommitMode();
                }
            };
            try (CairoEngine first = new CairoEngine(conf)) {
                first.load();
                first.execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                first.execute("CREATE MATERIALIZED VIEW price_1h AS (SELECT ts, sym, last(price) AS price, last(amount) AS amount FROM base SAMPLE BY 1h) PARTITION BY DAY");
                first.execute("INSERT INTO base VALUES ('a', 1.5, 10.0, '2024-01-01T00:10:00.000000Z')");
                drainWalAndMatViewQueues(first);
                first.execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
                drainWalAndMatViewQueues(first);
                assertMapping(first, "price_1h", "extra", "");
            }
            try (CairoEngine second = new CairoEngine(conf)) {
                second.load();
                second.hydrateMatViewStateStore();
                assertMapping(second, "price_1h", null, null);
                second.execute("INSERT INTO base VALUES ('b', 2.5, 20.0, '2024-01-01T01:10:00.000000Z')");
                drainWalAndMatViewQueues(second);
                assertMapping(second, "price_1h", "extra", "");
            }
        });
    }

    @Test
    public void testMappingColumnsOnPositionalView() throws Exception {
        // A view whose SQL relies on generated names copies by position, which leaves no column out.
        assertMemoryLeak(() -> {
            createBase();
            executeWithoutExplicitNamesCheck("CREATE MATERIALIZED VIEW older AS (SELECT ts, sym, avg(price), avg(amount) FROM base SAMPLE BY 1h) PARTITION BY DAY");
            insertBaseRows();
            drainWalAndMatViewQueues();
            Assert.assertTrue(getViewState("older").isRecordCopyPositional());
            assertMapping("older", "", "");
        });
    }

    @Test
    public void testMappingAfterRestartIgnoresOnlyCompiledColumnChange() throws Exception {
        // A column change that compiled and never executed leaves nothing behind: the restarted server maps the view's
        // columns, which do not have the column, once the view's SQL compiles.
        assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration conf = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getCommitMode() {
                    return configuration.getCommitMode();
                }
            };
            try (CairoEngine first = new CairoEngine(conf)) {
                first.load();
                first.execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                first.execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
                first.execute("INSERT INTO base VALUES ('a', 1.5, 10.0, '2024-01-01T00:10:00.000000Z')");
                drainWalAndMatViewQueues(first);
                first.execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
                drainWalAndMatViewQueues(first);
                assertMapping(first, "price_1h", "extra", "");
                try (
                        SqlCompiler compiler = first.getSqlCompiler();
                        SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(first, 1)
                ) {
                    compiler.compile("ALTER MATERIALIZED VIEW price_1h ADD COLUMN note INT", context);
                }
                assertMapping(first, "price_1h", "extra", "");
            }
            try (CairoEngine second = new CairoEngine(conf)) {
                second.load();
                second.hydrateMatViewStateStore();
                assertMapping(second, "price_1h", null, null);
                second.execute("INSERT INTO base VALUES ('b', 2.5, 20.0, '2024-01-01T01:10:00.000000Z')");
                drainWalAndMatViewQueues(second);
                assertMapping(second, "price_1h", "extra", "");
                assertColumns(second, "price_1h", VIEW_COLUMNS + "extra\tINT\n");
            }
        });
    }

    @Test
    public void testMappingKeptWhenAddColumnOnlyCompiledOverFailingSql() throws Exception {
        // An ADD COLUMN whose check could not compile the view's SQL leaves the mapping unknown once it executes, and
        // as it is before.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            final TableToken baseToken = engine.verifyTableName("base");
            final AllowAllSecurityContext failOnBaseRead = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    if (tableToken.equals(baseToken)) {
                        throw CairoException.nonCritical().put("could not open base");
                    }
                }
            };
            try (
                    SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(failOnBaseRead);
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                final CompiledQuery addColumn = compiler.compile("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT", context);
                assertMapping("price_1h", "", "");
                executeCompiled(addColumn, context);
            }
            assertMappingUnknown("price_1h");
            drainWalQueue();
            assertColumns("price_1h", VIEW_COLUMNS + "extra\tINT\n");
            // FULL compiles the view's SQL itself
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "extra", "");
        });
    }

    @Test
    public void testMappingKeptWhenColumnChangeOnlyCompiled() throws Exception {
        // A view ADD or DROP COLUMN that compiles and does not execute, as pg-wire Parse and Describe compile a
        // statement, leaves the mapping as it is, also through an incremental refresh, which keeps its copier while the
        // view's columns stay. The mapping changes when the compiled statement executes, and a FULL refresh, which
        // compiles the view's SQL for the view's columns, agrees. Each case has a view of its own.
        assertMemoryLeak(() -> {
            createBase();
            insertBaseRows();
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW add_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW drop_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW hi_1h AS (" + HI_VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            // the SQL of hi_1h produces hi, which the view drops; the refresh after builds the copier for the view's
            // new columns
            execute("ALTER MATERIALIZED VIEW hi_1h DROP COLUMN hi");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('b', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
            drainWalAndMatViewQueues();

            assertColumnChangeOnlyCompiled("add_1h", "ADD COLUMN extra INT", "", "", "extra", "", VIEW_COLUMNS, VIEW_COLUMNS + "extra\tINT\n");
            assertColumnChangeOnlyCompiled("drop_1h", "DROP COLUMN price", "", "", "", "price", VIEW_COLUMNS, """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    amount\tDOUBLE
                    """);
            // the SQL's hi maps to the column again
            assertColumnChangeOnlyCompiled("hi_1h", "ADD COLUMN hi DOUBLE", "", "hi", "", "", VIEW_COLUMNS, VIEW_COLUMNS + "hi\tDOUBLE\n");
        });
    }

    @Test
    public void testMappingKeptWhenColumnChangeRefusedOnReadOnlyNode() throws Exception {
        // A node that turned read-only between a statement's compile and its execution refuses the execution, which
        // writes nothing and leaves the mapping as it is. Executed once the node takes writes again, the statement
        // publishes its mapping.
        assertMemoryLeak(() -> {
            final AtomicBoolean isReadOnly = new AtomicBoolean();
            final DefaultTestCairoConfiguration conf = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getCommitMode() {
                    return configuration.getCommitMode();
                }
            };
            try (
                    CairoEngine node = new CairoEngine(conf) {
                        @Override
                        public boolean isReadOnlyMode() {
                            return isReadOnly.get();
                        }
                    };
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(node, 1);
                    SqlCompiler compiler = node.getSqlCompiler()
            ) {
                node.load();
                node.execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
                node.execute("INSERT INTO base VALUES ('a', 1.5, 10.0, '2024-01-01T00:10:00.000000Z')");
                drainWalAndMatViewQueues(node);
                assertMapping(node, "price_1h", "", "");
                final TableToken viewToken = node.verifyTableName("price_1h");
                final long seqTxn = node.getTableSequencerAPI().lastTxn(viewToken);

                final CompiledQuery addColumn = compiler.compile("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT", context);
                isReadOnly.set(true);
                try {
                    executeCompiled(addColumn, context);
                    Assert.fail("a read-only node must refuse the statement");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isReadOnlyAccessRefusal());
                    TestUtils.assertEquals("replica access is read-only", e.getFlyweightMessage());
                } finally {
                    isReadOnly.set(false);
                }
                Assert.assertEquals(seqTxn, node.getTableSequencerAPI().lastTxn(viewToken));
                assertMapping(node, "price_1h", "", "");

                executeCompiled(addColumn, context);
                assertMapping(node, "price_1h", "extra", "");
                drainWalAndMatViewQueues(node);
                assertColumns(node, "price_1h", VIEW_COLUMNS + "extra\tINT\n");
            }
        });
    }

    @Test
    public void testMappingKeptWhenColumnChangeUnauthorizedAtExecution() throws Exception {
        // The view's WAL writer authorizes a compiled statement again when it executes it, so a context that may not
        // change the view's columns fails the statement there: nothing reaches the view's WAL, and the mapping stays as
        // it is. The same statement executed under a context that may change them publishes its mapping.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            final AllowAllSecurityContext noColumnChange = new AllowAllSecurityContext() {
                @Override
                public void authorizeAlterTableAddColumn(TableToken tableToken) {
                    throw CairoException.authorization().put("no ADD COLUMN");
                }

                @Override
                public void authorizeAlterTableDropColumn(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    throw CairoException.authorization().put("no DROP COLUMN");
                }
            };
            try (SqlExecutionContext denied = new SqlExecutionContextImpl(engine, 1).with(noColumnChange)) {
                assertColumnChangeUnauthorizedAtExecution(denied, "ADD COLUMN extra INT", "no ADD COLUMN", "extra", "", VIEW_COLUMNS + "extra\tINT\n");
                recreateView();
                assertColumnChangeUnauthorizedAtExecution(denied, "DROP COLUMN price", "no DROP COLUMN", "", "price", """
                        column\ttype
                        ts\tTIMESTAMP
                        sym\tSYMBOL
                        amount\tDOUBLE
                        """);
            }
        });
    }

    @Test
    public void testMappingKeptWhenDropColumnRefusedAfterWriterCatchUp() throws Exception {
        // A WAL writer that other writers' column changes left behind learns of them when the view's sequencer turns its
        // own change down, and catches up with the view's columns. Its DROP COLUMN of the column that another writer
        // dropped then fails the writer's check against those columns and never reaches the sequencer: the view's
        // columns and the mapping stay as the other writers left them.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            final String sql = "ALTER MATERIALIZED VIEW price_1h DROP COLUMN price";
            final TableToken viewToken = engine.verifyTableName("price_1h");
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    WalWriter staleWriter = engine.getWalWriter(viewToken)
            ) {
                final AlterOperation dropColumn = compiler.compile(sql, sqlExecutionContext).getAlterOperation();
                assertMapping("price_1h", "", "");
                // the statements take other writers of the view, as this one is checked out
                execute(sql);
                assertMapping("price_1h", "", "price");
                // x sets the view's columns apart from the stale writer's, which still have price and lack x
                execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN x INT");
                assertMapping("price_1h", "x", "price");
                final long seqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
                dropColumn.withContext(sqlExecutionContext);
                dropColumn.withSqlStatement(sql);
                try {
                    staleWriter.apply(dropColumn, true);
                    Assert.fail("the view no longer has the column that the stale writer's change drops");
                } catch (CairoException e) {
                    TestUtils.assertEquals("cannot remove, column does not exist [table=price_1h, column=price]", e.getFlyweightMessage());
                }
                Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(viewToken));
                assertMapping("price_1h", "x", "price");
            }
            drainWalQueue();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    amount\tDOUBLE
                    x\tINT
                    """);
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "x", "price");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testMappingKeptWhenDropColumnRefusedByExpiryPolicyChange() throws Exception {
        // A compiled DROP COLUMN that executes after the view's EXPIRE ROWS policy changed asks for a fresh compile,
        // and drops nothing: the mapping keeps the column. Once the policy is the one the statement compiled against,
        // the statement executes and publishes its mapping.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra DOUBLE");
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "extra", "");
            final TableToken viewToken = engine.verifyTableName("price_1h");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery dropColumn = compiler.compile("ALTER MATERIALIZED VIEW price_1h DROP COLUMN extra", sqlExecutionContext);
                execute("ALTER MATERIALIZED VIEW price_1h SET EXPIRE ROWS WHEN extra > 100.0");
                drainWalAndMatViewQueues();
                final long seqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
                try {
                    executeCompiled(dropColumn, sqlExecutionContext);
                    Assert.fail("the compiled DROP COLUMN must ask for a fresh compile after the policy changed");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertEquals(
                            "cached statement cannot be used because the EXPIRE ROWS policy of the materialized view has changed [view=price_1h]",
                            e.getFlyweightMessage()
                    );
                }
                Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(viewToken));
                assertMapping("price_1h", "extra", "");
                drainWalQueue();
                assertColumns("price_1h", VIEW_COLUMNS + "extra\tDOUBLE\n");

                execute("ALTER MATERIALIZED VIEW price_1h DROP EXPIRE");
                drainWalAndMatViewQueues();
                executeCompiled(dropColumn, sqlExecutionContext);
                assertMapping("price_1h", "", "");
            }
            drainWalQueue();
            assertColumns("price_1h", VIEW_COLUMNS);
        });
    }

    @Test
    public void testMappingKeptWhenStaleWriterFailsToCatchUpBeforeSequencing() throws Exception {
        // A pooled WAL writer of the view that another writer's ADD COLUMN left behind catches up with the view's
        // columns when a statement takes it from the pool. A catch-up that fails, here to open the column file of the
        // other writer's column, fails the statement before it reaches the view's sequencer: the view does not gain the
        // column, and the mapping stays as it is. The statement executed again publishes its mapping.
        final AtomicBoolean isColumnFileFailureArmed = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (isWalSegmentFile(name, "extra.d") && isColumnFileFailureArmed.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            engine.releaseIdleWalWriters();
            try (WalWriter heldWriter = engine.getWalWriter(engine.verifyTableName("price_1h"))) {
                // the statement takes another writer of the view, as this one is checked out
                Assert.assertEquals(0, heldWriter.getSegmentRowCount());
                execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
                assertMapping("price_1h", "extra", "");
            }
            // back in the pool, the first writer has the view's columns before extra, and the next statement takes it
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery addColumn = compiler.compile("ALTER MATERIALIZED VIEW price_1h ADD COLUMN note INT", sqlExecutionContext);
                assertMapping("price_1h", "extra", "");
                isColumnFileFailureArmed.set(true);
                assertExecutionFails(addColumn, "could not open read-write", Files.SEPARATOR + "0" + Files.SEPARATOR + "extra.d");
                Assert.assertFalse(isColumnFileFailureArmed.get());
                assertMapping("price_1h", "extra", "");
                drainWalAndMatViewQueues();
                assertColumns("price_1h", VIEW_COLUMNS + "extra\tINT\n");

                executeCompiled(addColumn, sqlExecutionContext);
                assertMapping("price_1h", "extra,note", "");
            }
            drainWalAndMatViewQueues();
            assertColumns("price_1h", VIEW_COLUMNS + "extra\tINT\nnote\tINT\n");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "extra,note", "");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testMappingKeptWhenViewRecreatedBeforeExecution() throws Exception {
        // A statement compiled for a view that DROP and CREATE replaced since fails as it executes, and leaves the new
        // view's mapping and columns as they are.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery addColumn = compiler.compile("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT", sqlExecutionContext);
                execute("DROP MATERIALIZED VIEW price_1h");
                drainWalAndMatViewQueues();
                createView();
                drainWalAndMatViewQueues();
                assertMapping("price_1h", "", "");
                try {
                    executeCompiled(addColumn, sqlExecutionContext);
                    Assert.fail("the statement compiled for the dropped view must not change the new one");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cached query plan cannot be used because table schema has changed [table=price_1h");
                }
            }
            assertMapping("price_1h", "", "");
            drainWalQueue();
            assertColumns("price_1h", VIEW_COLUMNS);
        });
    }

    @Test
    public void testMappingOfColumnChangeCompiledBeforeAlterAs() throws Exception {
        // A view column change compiled before ALTER ... AS replaced the view's SQL executes after it. Both DROP
        // COLUMN and ADD COLUMN transform the mapping that the view's state holds for the newer ALTER ... AS
        // definition instead of clobbering it with the older SQL that ADD COLUMN compiled before the ALTER.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery dropColumn = compiler.compile("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price", sqlExecutionContext);
                assertMapping("price_1h", "", "");
                execute("ALTER MATERIALIZED VIEW price_1h AS (" + HI_VIEW_SQL + ")");
                // the new SQL produces hi, which the view lacks
                assertMapping("price_1h", "", "hi");
                executeCompiled(dropColumn, sqlExecutionContext);
                assertMapping("price_1h", "", "price,hi");
            }
            drainWalAndMatViewQueues();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    amount\tDOUBLE
                    """);
            execute("INSERT INTO base VALUES ('b', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "", "price,hi");

            recreateView();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery addColumn = compiler.compile("ALTER MATERIALIZED VIEW price_1h ADD COLUMN note INT", sqlExecutionContext);
                assertMapping("price_1h", "", "");
                execute("ALTER MATERIALIZED VIEW price_1h AS (" + HI_VIEW_SQL + ")");
                assertMapping("price_1h", "", "hi");
                executeCompiled(addColumn, sqlExecutionContext);
                assertMapping("price_1h", "note", "hi");
            }
            drainWalAndMatViewQueues();
            assertColumns("price_1h", VIEW_COLUMNS + "note\tINT\n");
            execute("INSERT INTO base VALUES ('b', 6.5, 60.0, '2024-01-01T01:30:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "note", "hi");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testMappingOfColumnChangeExecutedAfterRefresh() throws Exception {
        // A FULL refresh between a column change's compile and its execution maps the view's columns without the
        // change; the change publishes its mapping as it executes.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            assertColumnChangeExecutedAfterRefresh("ADD COLUMN extra INT", "extra", "", VIEW_COLUMNS + "extra\tINT\n");
            recreateView();
            assertColumnChangeExecutedAfterRefresh("DROP COLUMN price", "", "price", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    amount\tDOUBLE
                    """);
        });
    }

    @Test
    public void testMappingOfColumnChangeSequencedAfterWriterCatchUp() throws Exception {
        // A WAL writer that another writer's column change left behind learns of it when the view's sequencer turns its
        // own change down, catches up with the view's columns and sequences the change again: the mapping counts the
        // column that the other writer added.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            assertColumnChangeSequencedAfterWriterCatchUp("ADD COLUMN y INT", "x,y", "", VIEW_COLUMNS + "x\tINT\ny\tINT\n");
            recreateView();
            assertColumnChangeSequencedAfterWriterCatchUp("DROP COLUMN price", "x", "price", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    amount\tDOUBLE
                    x\tINT
                    """);
        });
    }

    @Test
    public void testMappingOfColumnChangesCompiledBeforeEitherExecutes() throws Exception {
        // Two column changes compiled before either executes map the view's columns as each change applies to them,
        // not as they were when it compiled: the second change counts the first one's column.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();
            assertColumnChangesCompiledBeforeEitherExecutes(
                    "ADD COLUMN x INT",
                    "ADD COLUMN y INT",
                    "x",
                    "",
                    "x,y",
                    "",
                    VIEW_COLUMNS + "x\tINT\ny\tINT\n"
            );
            recreateView();
            assertColumnChangesCompiledBeforeEitherExecutes(
                    "DROP COLUMN price",
                    "DROP COLUMN amount",
                    "",
                    "price",
                    "",
                    "price,amount",
                    """
                            column\ttype
                            ts\tTIMESTAMP
                            sym\tSYMBOL
                            """
            );
        });
    }

    @Test
    public void testMappingStaysUnknownWhenColumnChangeOnlyCompiled() throws Exception {
        // Before the first compile of the view's SQL in this process, the mapping is unknown, and a column change that
        // only compiles leaves it so. The first refresh maps the view's columns, which the changes did not touch.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            assertMappingUnknown("price_1h");
            compileOnly("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
            assertMappingUnknown("price_1h");
            compileOnly("ALTER MATERIALIZED VIEW price_1h DROP COLUMN amount");
            assertMappingUnknown("price_1h");
            insertBaseRows();
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "", "");
            assertColumns("price_1h", VIEW_COLUMNS);
        });
    }

    @Test
    public void testMappingUpdatedWhenDdlListenerFailsAfterSequencing() throws Exception {
        // The engine's DDL listener, with which Enterprise keeps column permissions, runs when the statement's WAL
        // writer applies a column change to itself, after the view's sequencer took the change. A listener that fails
        // there fails the statement, and the change still applies: the mapping follows it.
        assertMemoryLeak(() -> {
            final AtomicReference<Thread> addFailureThread = new AtomicReference<>();
            final AtomicReference<Thread> dropFailureThread = new AtomicReference<>();
            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName) {
                    if (addFailureThread.compareAndSet(Thread.currentThread(), null)) {
                        throw CairoException.nonCritical().put("listener failure");
                    }
                }

                @Override
                public void onColumnDropped(TableToken tableToken, CharSequence columnName) {
                    if (dropFailureThread.compareAndSet(Thread.currentThread(), null)) {
                        throw CairoException.nonCritical().put("listener failure");
                    }
                }
            });
            try {
                createBase();
                createView();
                insertBaseRows();
                drainWalAndMatViewQueues();

                // a WAL writer takes the engine's listener when it is built
                freshIdleViewWriter();
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final CompiledQuery addColumn = compiler.compile("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT", sqlExecutionContext);
                    assertMapping("price_1h", "", "");
                    addFailureThread.set(Thread.currentThread());
                    // The statement reports the listener's failure although the change applies, as any structural WAL
                    // ALTER does when its writer fails after the sequencer took the change; this turns into a success
                    // once such an ALTER reports the committed change instead.
                    assertExecutionFails(addColumn, "listener failure");
                }
                Assert.assertNull(addFailureThread.get());
                assertMapping("price_1h", "extra", "");
                assertSequencedColumnChangeApplied(VIEW_COLUMNS + "extra\tINT\n", "extra", "");
                execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra2 INT");
                assertMapping("price_1h", "extra,extra2", "");

                recreateView();
                freshIdleViewWriter();
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final CompiledQuery dropColumn = compiler.compile("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price", sqlExecutionContext);
                    assertMapping("price_1h", "", "");
                    dropFailureThread.set(Thread.currentThread());
                    // as for ADD COLUMN above
                    assertExecutionFails(dropColumn, "listener failure");
                }
                Assert.assertNull(dropFailureThread.get());
                assertMapping("price_1h", "", "price");
                assertSequencedColumnChangeApplied("""
                        column\ttype
                        ts\tTIMESTAMP
                        sym\tSYMBOL
                        amount\tDOUBLE
                        """, "", "price");
                execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN price DOUBLE");
                assertMapping("price_1h", "", "");
            } finally {
                engine.setDdlListener(DefaultDdlListener.INSTANCE);
            }
        });
    }

    @Test
    public void testMappingUpdatedWhenWriterFailsToApplySequencedColumnChange() throws Exception {
        // A view ADD or DROP COLUMN applies to the view once the view's sequencer took it, also when the statement's WAL
        // writer then fails to apply the change to itself: here to open the new column's file in its segment, or to
        // write the segment's _meta without the dropped column. The mapping follows the change from then on.
        final AtomicBoolean isColumnFileFailureArmed = new AtomicBoolean();
        final AtomicBoolean isSegmentMetaFailureArmed = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if ((isWalSegmentFile(name, "extra.d") && isColumnFileFailureArmed.compareAndSet(true, false))
                        || (isWalSegmentFile(name, "_meta") && isSegmentMetaFailureArmed.compareAndSet(true, false))) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase();
            createView();
            insertBaseRows();
            drainWalAndMatViewQueues();

            freshIdleViewWriter();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery addColumn = compiler.compile("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT", sqlExecutionContext);
                assertMapping("price_1h", "", "");
                isColumnFileFailureArmed.set(true);
                // The statement reports the writer's failure although the change applies, as any structural WAL ALTER
                // does when its writer fails after the sequencer took the change; this turns into a success once such
                // an ALTER reports the committed change instead.
                assertExecutionFails(addColumn, "could not open read-write", "extra.d");
            }
            Assert.assertFalse(isColumnFileFailureArmed.get());
            // the view has extra, which its SQL does not produce
            assertMapping("price_1h", "extra", "");
            assertSequencedColumnChangeApplied(VIEW_COLUMNS + "extra\tINT\n", "extra", "");
            // the view takes the next column change
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra2 INT");
            assertMapping("price_1h", "extra,extra2", "");

            recreateView();
            freshIdleViewWriter();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery dropColumn = compiler.compile("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price", sqlExecutionContext);
                assertMapping("price_1h", "", "");
                // the idle writer opened its segment's _meta when it was built, so the next open is the apply's rewrite
                isSegmentMetaFailureArmed.set(true);
                // as for ADD COLUMN above
                assertExecutionFails(dropColumn, "could not open read-write", "_meta");
            }
            Assert.assertFalse(isSegmentMetaFailureArmed.get());
            // the SQL's price goes to no view column
            assertMapping("price_1h", "", "price");
            assertSequencedColumnChangeApplied("""
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    amount\tDOUBLE
                    """, "", "price");
            // the SQL's price maps to the column again
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN price DOUBLE");
            assertMapping("price_1h", "", "");
        });
    }

    @Test
    public void testOneColumnPerStatement() throws Exception {
        // A materialized view is a WAL table, and a WAL table takes one structural change per statement.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            drainWalAndMatViewQueues();
            final TableToken viewToken = engine.verifyTableName("price_1h");
            final long seqTxn = engine.getTableSequencerAPI().getTxnTracker(viewToken).getSeqTxn();
            for (String sql : new String[]{
                    "ALTER MATERIALIZED VIEW price_1h ADD COLUMN a INT, b INT",
                    "ALTER MATERIALIZED VIEW price_1h ADD COLUMN IF NOT EXISTS sym SYMBOL, b INT",
                    "ALTER MATERIALIZED VIEW price_1h ADD a INT, b INT",
                    "ALTER MATERIALIZED VIEW price_1h DROP COLUMN price, amount"
            }) {
                assertExceptionNoLeakCheck(sql, sql.indexOf(','), "materialized views accept one column per statement");
            }
            Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().getTxnTracker(viewToken).getSeqTxn());

            // a statement may end with a semicolon
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN a INT;");
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price;");
            // IF NOT EXISTS of a column the view has changes nothing
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN IF NOT EXISTS sym SYMBOL");
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN IF NOT EXISTS sym SYMBOL;");
            drainWalQueue();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    amount\tDOUBLE
                    a\tINT
                    """);

            // a table takes several columns per statement
            execute("CREATE TABLE plain (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("ALTER TABLE plain ADD COLUMN b INT, c INT");
            execute("ALTER TABLE plain ADD COLUMN IF NOT EXISTS a INT, d INT");
            execute("ALTER TABLE plain DROP COLUMN b, c");
            assertColumns("plain", """
                    column\ttype
                    a\tINT
                    ts\tTIMESTAMP
                    d\tINT
                    """);
        });
    }

    @Test
    public void testReadOnlyContextRefused() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createView();
            drainWalAndMatViewQueues();
            try (SqlExecutionContext readOnly = new SqlExecutionContextImpl(engine, 1).with(ReadOnlySecurityContext.INSTANCE)) {
                for (String sql : new String[]{
                        "ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT",
                        "ALTER MATERIALIZED VIEW price_1h DROP COLUMN price"
                }) {
                    try {
                        execute(sql, readOnly);
                        Assert.fail("a read-only context must not change a view's columns: " + sql);
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isAuthorizationError());
                        TestUtils.assertContains(e.getFlyweightMessage(), "Write permission denied");
                    }
                }
            }
            drainWalQueue();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    amount\tDOUBLE
                    """);
        });
    }

    @Test
    public void testRenameColumnHint() throws Exception {
        // A view's columns follow its SQL by name, so a view column cannot be renamed in place; the error describes
        // the add, alter, drop workaround. ALTER TABLE on the view fails the same way for RENAME COLUMN, and with
        // the usual error for anything else.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            drainWalAndMatViewQueues();
            for (String sql : new String[]{
                    "ALTER MATERIALIZED VIEW price_1h RENAME COLUMN sym TO sym2",
                    "ALTER MATERIALIZED VIEW price_1h rename column sym TO sym2",
                    "ALTER TABLE price_1h RENAME COLUMN sym TO sym2",
                    "ALTER TABLE price_1h RENAME COLUMN no_such TO x"
            }) {
                assertExceptionNoLeakCheck(sql, sql.toUpperCase().indexOf("RENAME"), RENAME_HINT);
            }
            final String renameTo = "ALTER MATERIALIZED VIEW price_1h RENAME TO price_2h";
            assertExceptionNoLeakCheck(renameTo, renameTo.indexOf("TO"), "'column' expected");
            final String renameNothing = "ALTER MATERIALIZED VIEW price_1h RENAME";
            assertExceptionNoLeakCheck(renameNothing, renameNothing.length(), "'column' expected");
            for (String sql : new String[]{
                    "ALTER TABLE price_1h RENAME TO price_2h",
                    "ALTER TABLE price_1h RENAME",
                    "ALTER TABLE price_1h ADD COLUMN extra INT",
                    "ALTER TABLE price_1h"
            }) {
                assertExceptionNoLeakCheck(sql, sql.indexOf("price_1h"), "cannot modify materialized view [view=price_1h]");
            }
            drainWalQueue();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    amount\tDOUBLE
                    """);
        });
    }

    @Test
    public void testUnparsableSqlRefused() throws Exception {
        // A SQL that does not parse may rely on generated names too, so ADD and DROP COLUMN refuse it. No CREATE
        // stores such a SQL; the test puts one in the view's definition.
        assertMemoryLeak(() -> {
            createBase();
            createView();
            drainWalAndMatViewQueues();
            final MatViewDefinition definition = engine.getDependentViewGraph().getViewDefinition(engine.verifyTableName("price_1h"));
            Assert.assertNotNull(definition);
            final String viewSql = definition.getMatViewSql();
            try {
                definition.setMatViewSqlForTesting("SELECT ts, sym, last(price) AS price FROM base SAMPLE BY");
                assertSqlRefused("could not parse materialized view SQL, replace it with ALTER MATERIALIZED VIEW ... AS first [error=");
                definition.setMatViewSqlForTesting("INSERT INTO base VALUES ('a', 1.5, 10.0, '2024-01-01T00:10:00.000000Z')");
                assertSqlRefused("could not parse materialized view SQL, replace it with ALTER MATERIALIZED VIEW ... AS first "
                        + "[error=materialized view SQL is not a query]");
            } finally {
                definition.setMatViewSqlForTesting(viewSql);
            }
            drainWalQueue();
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    amount\tDOUBLE
                    """);
            assertQuery("SELECT count() FROM base").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    // Arms the definition wait seam of the view to apply the WAL of every table, and returns the flag the seam sets when
    // it runs.
    private static AtomicBoolean armSeamDrain(String viewName) {
        final AtomicBoolean isWaitSeen = new AtomicBoolean();
        getViewState(viewName).setOnDefinitionWaitForTesting(() -> {
            isWaitSeen.set(true);
            drainWalQueue();
        });
        return isWaitSeen;
    }

    // Compiles the column change of the view and holds the statement without executing it, as pg-wire Parse and
    // Describe do, through an incremental refresh, which keeps its copier while the view's columns stay. Then executes
    // the statement, and runs a FULL refresh, whose own compile of the view's SQL agrees with the mapping the statement
    // published.
    private void assertColumnChangeOnlyCompiled(
            String viewName,
            String columnChange,
            String unmappedBefore,
            String ignoredBefore,
            String unmappedAfter,
            String ignoredAfter,
            String columnsBefore,
            String columnsAfter
    ) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final CompiledQuery compiledQuery = compiler.compile("ALTER MATERIALIZED VIEW " + viewName + ' ' + columnChange, sqlExecutionContext);
            assertMapping(viewName, unmappedBefore, ignoredBefore);
            execute("INSERT INTO base VALUES ('a', 6.5, 60.0, '2024-01-01T01:30:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping(viewName, unmappedBefore, ignoredBefore);
            assertColumns(viewName, columnsBefore);
            executeCompiled(compiledQuery, sqlExecutionContext);
            assertMapping(viewName, unmappedAfter, ignoredAfter);
        }
        drainWalAndMatViewQueues();
        assertColumns(viewName, columnsAfter);
        assertMapping(viewName, unmappedAfter, ignoredAfter);
        execute("REFRESH MATERIALIZED VIEW " + viewName + " FULL");
        drainWalAndMatViewQueues();
        assertMapping(viewName, unmappedAfter, ignoredAfter);
        assertViewValid(viewName);
    }

    // Compiles the column change of price_1h, runs a FULL refresh, which maps the view's columns without the change,
    // then executes the change.
    private void assertColumnChangeExecutedAfterRefresh(
            String columnChange,
            String unmappedViewColumns,
            String ignoredQueryColumns,
            String columnsAfter
    ) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final CompiledQuery compiledQuery = compiler.compile("ALTER MATERIALIZED VIEW price_1h " + columnChange, sqlExecutionContext);
            execute("INSERT INTO base VALUES ('b', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertMapping("price_1h", "", "");
            executeCompiled(compiledQuery, sqlExecutionContext);
            assertMapping("price_1h", unmappedViewColumns, ignoredQueryColumns);
        }
        drainWalQueue();
        assertColumns("price_1h", columnsAfter);
    }

    // Holds a WAL writer of price_1h while another writer adds the column x, then applies the compiled column change
    // with the held writer, whose column structure version the view's sequencer has moved past. A FULL refresh agrees
    // with the mapping the change published.
    private void assertColumnChangeSequencedAfterWriterCatchUp(
            String columnChange,
            String unmappedViewColumns,
            String ignoredQueryColumns,
            String columnsAfter
    ) throws Exception {
        final String sql = "ALTER MATERIALIZED VIEW price_1h " + columnChange;
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                WalWriter staleWriter = engine.getWalWriter(engine.verifyTableName("price_1h"))
        ) {
            final AlterOperation alterOperation = compiler.compile(sql, sqlExecutionContext).getAlterOperation();
            assertMapping("price_1h", "", "");
            // the statement takes another writer of the view, as this one is checked out
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN x INT");
            assertMapping("price_1h", "x", "");
            alterOperation.withContext(sqlExecutionContext);
            alterOperation.withSqlStatement(sql);
            staleWriter.apply(alterOperation, true);
            assertMapping("price_1h", unmappedViewColumns, ignoredQueryColumns);
        }
        drainWalQueue();
        assertColumns("price_1h", columnsAfter);
        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
        drainWalAndMatViewQueues();
        assertMapping("price_1h", unmappedViewColumns, ignoredQueryColumns);
    }

    // Compiles the column change of price_1h, executes it under a context that may not change the view's columns, which
    // fails, then under one that may.
    private void assertColumnChangeUnauthorizedAtExecution(
            SqlExecutionContext deniedContext,
            String columnChange,
            String refusal,
            String unmappedViewColumns,
            String ignoredQueryColumns,
            String columnsAfter
    ) throws Exception {
        final TableToken viewToken = engine.verifyTableName("price_1h");
        final long seqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final CompiledQuery compiledQuery = compiler.compile("ALTER MATERIALIZED VIEW price_1h " + columnChange, sqlExecutionContext);
            try {
                executeCompiled(compiledQuery, deniedContext);
                Assert.fail("the view's WAL writer must authorize the statement: " + columnChange);
            } catch (CairoException e) {
                Assert.assertTrue(e.isAuthorizationError());
                TestUtils.assertEquals(refusal, e.getFlyweightMessage());
            }
            Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(viewToken));
            assertMapping("price_1h", "", "");
            executeCompiled(compiledQuery, sqlExecutionContext);
            assertMapping("price_1h", unmappedViewColumns, ignoredQueryColumns);
        }
        drainWalQueue();
        assertColumns("price_1h", columnsAfter);
    }

    // Compiles two column changes of price_1h, each with a compiler of its own, before either executes, then executes
    // them in order. A FULL refresh agrees with the mapping the second change published.
    private void assertColumnChangesCompiledBeforeEitherExecutes(
            String firstChange,
            String secondChange,
            String unmappedAfterFirst,
            String ignoredAfterFirst,
            String unmappedAfterBoth,
            String ignoredAfterBoth,
            String columnsAfterBoth
    ) throws Exception {
        try (SqlCompiler firstCompiler = engine.getSqlCompiler(); SqlCompiler secondCompiler = engine.getSqlCompiler()) {
            final CompiledQuery first = firstCompiler.compile("ALTER MATERIALIZED VIEW price_1h " + firstChange, sqlExecutionContext);
            final CompiledQuery second = secondCompiler.compile("ALTER MATERIALIZED VIEW price_1h " + secondChange, sqlExecutionContext);
            assertMapping("price_1h", "", "");
            executeCompiled(first, sqlExecutionContext);
            assertMapping("price_1h", unmappedAfterFirst, ignoredAfterFirst);
            executeCompiled(second, sqlExecutionContext);
            assertMapping("price_1h", unmappedAfterBoth, ignoredAfterBoth);
        }
        drainWalQueue();
        assertColumns("price_1h", columnsAfterBoth);
        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
        drainWalAndMatViewQueues();
        assertMapping("price_1h", unmappedAfterBoth, ignoredAfterBoth);
    }

    private void assertColumns(String viewName, String expected) throws Exception {
        assertQuery("SELECT \"column\", type FROM table_columns('" + viewName + "')")
                .noLeakCheck()
                .noRandomAccess()
                .returns(expected);
    }

    private void assertColumns(CairoEngine engine, String viewName, String expected) throws Exception {
        try (SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 1)) {
            assertQuery("SELECT \"column\", type FROM table_columns('" + viewName + "')")
                    .withEngine(engine)
                    .withContext(context)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expected);
        }
    }

    // Executes the compiled statement, which must fail with a CairoException whose message holds each of the texts.
    private static void assertExecutionFails(CompiledQuery compiledQuery, String... texts) throws SqlException {
        try {
            executeCompiled(compiledQuery, sqlExecutionContext);
            Assert.fail("the statement must fail");
        } catch (CairoException e) {
            for (String text : texts) {
                TestUtils.assertContains(e.getFlyweightMessage(), text);
            }
        }
    }

    private void assertGeneratedNamesRefused(String viewName, String dropColumnName) throws Exception {
        final String message = "materialized view SQL relies on generated column names, "
                + "give its columns explicit names with ALTER MATERIALIZED VIEW ... AS first";
        final String add = "ALTER MATERIALIZED VIEW " + viewName + " ADD COLUMN extra INT";
        assertExceptionNoLeakCheck(add, add.indexOf(viewName), message);
        final String drop = "ALTER MATERIALIZED VIEW " + viewName + " DROP COLUMN " + dropColumnName;
        assertExceptionNoLeakCheck(drop, drop.indexOf(viewName), message);
    }

    private void assertMapping(String viewName, String unmappedViewColumns, String ignoredQueryColumns) throws Exception {
        assertMapping(engine, viewName, unmappedViewColumns, ignoredQueryColumns);
    }

    // Asserts the column mapping materialized_views() reports for the view; null stands for NULL.
    private void assertMapping(CairoEngine engine, String viewName, String unmappedViewColumns, String ignoredQueryColumns) throws Exception {
        final String expected = "unmapped_view_columns\tignored_query_columns\tunmapped_is_null\tignored_is_null\n"
                + (unmappedViewColumns != null ? unmappedViewColumns : "") + '\t'
                + (ignoredQueryColumns != null ? ignoredQueryColumns : "") + '\t'
                + (unmappedViewColumns == null) + '\t'
                + (ignoredQueryColumns == null) + '\n';
        try (SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 1)) {
            assertQuery("SELECT unmapped_view_columns, ignored_query_columns, unmapped_view_columns IS NULL unmapped_is_null, "
                    + "ignored_query_columns IS NULL ignored_is_null FROM materialized_views() WHERE view_name = '" + viewName + "'")
                    .withEngine(engine)
                    .withContext(context)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expected);
        }
    }

    private void assertMappingUnknown(String viewName) throws Exception {
        assertMapping(viewName, null, null);
    }

    // Asserts that ADD and DROP COLUMN fail on the view price_1h with a message that starts with the given prefix.
    private static void assertSqlRefused(String messagePrefix) throws Exception {
        for (String sql : new String[]{
                "ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT",
                "ALTER MATERIALIZED VIEW price_1h DROP COLUMN amount"
        }) {
            try {
                execute(sql);
                Assert.fail("the statement must fail: " + sql);
            } catch (SqlException e) {
                Assert.assertEquals(sql, sql.indexOf("price_1h"), e.getPosition());
                Assert.assertTrue(e.getFlyweightMessage().toString(), Chars.startsWith(e.getFlyweightMessage(), messagePrefix));
            }
        }
    }

    // Asserts what a column change that the view's sequencer took leaves once the view's WAL applies it, after the
    // statement failed: the view's columns, a valid view whose WAL is not suspended, and the mapping, also after an
    // incremental and a FULL refresh, which compile the view's SQL for the view's columns.
    private void assertSequencedColumnChangeApplied(
            String columns,
            String unmappedViewColumns,
            String ignoredQueryColumns
    ) throws Exception {
        drainWalAndMatViewQueues();
        assertColumns("price_1h", columns);
        assertViewValid("price_1h");
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("price_1h")));
        assertMapping("price_1h", unmappedViewColumns, ignoredQueryColumns);
        execute("INSERT INTO base VALUES ('b', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
        drainWalAndMatViewQueues();
        assertMapping("price_1h", unmappedViewColumns, ignoredQueryColumns);
        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
        drainWalAndMatViewQueues();
        assertMapping("price_1h", unmappedViewColumns, ignoredQueryColumns);
        assertViewValid("price_1h");
    }

    private void assertViewValid(String viewName) throws Exception {
        assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = '" + viewName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tinvalidation_reason\nvalid\t\n");
    }

    // Compiles the statement and closes it without executing it, as pg-wire Parse and Describe do.
    private static void compileOnly(String sql) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.compile(sql, sqlExecutionContext);
        }
    }

    private static void createBase() throws SqlException {
        execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    private static void createView() throws SqlException {
        execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
    }

    private static void denySelectOnBase(TableToken tableToken, TableToken baseToken) {
        if (tableToken.equals(baseToken)) {
            throw CairoException.authorization().put("no SELECT on base");
        }
    }

    // Executes the compiled statement, and keeps it for another execution.
    private static void executeCompiled(CompiledQuery compiledQuery, SqlExecutionContext context) throws SqlException {
        try (OperationFuture future = compiledQuery.execute(context, null, false)) {
            future.await();
        }
    }

    // Leaves one WAL writer of price_1h idle in the pool, which the next statement takes: its segment holds no rows, so
    // it applies a column change to its segment files at once.
    private static void freshIdleViewWriter() {
        engine.releaseIdleWalWriters();
        try (WalWriter writer = engine.getWalWriter(engine.verifyTableName("price_1h"))) {
            Assert.assertEquals(0, writer.getSegmentRowCount());
        }
    }

    private static MatViewState getViewState(String viewName) {
        final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName(viewName));
        Assert.assertNotNull(state);
        return state;
    }

    private static void insertBaseRows() throws SqlException {
        execute("""
                INSERT INTO base VALUES
                ('a', 1.5, 10.0, '2024-01-01T00:10:00.000000Z'),
                ('b', 2.5, 20.0, '2024-01-01T00:20:00.000000Z'),
                ('a', 3.5, 30.0, '2024-01-01T00:40:00.000000Z'),
                ('a', 4.5, 40.0, '2024-01-01T01:10:00.000000Z')
                """);
    }

    // Whether the path names the file of a WAL segment, wal<N>/<segment>/<fileName>.
    private static boolean isWalSegmentFile(LPSZ path, String fileName) {
        return Utf8s.containsAscii(path, Files.SEPARATOR + "wal") && Utf8s.endsWithAscii(path, Files.SEPARATOR + fileName);
    }

    // Drops price_1h and creates it again over the base rows, which its first refresh maps in full.
    private void recreateView() throws Exception {
        execute("DROP MATERIALIZED VIEW price_1h");
        drainWalAndMatViewQueues();
        createView();
        drainWalAndMatViewQueues();
        assertMapping("price_1h", "", "");
        assertColumns("price_1h", VIEW_COLUMNS);
    }
}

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

import io.questdb.DefaultFactoryProvider;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CreateTableResult;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TickCalendarServiceFactory;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.ops.CreateViewOperation;
import io.questdb.griffin.model.DateExpressionEvaluator;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestTickCalendarService;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * A materialized view refreshes on the engine's behalf, with no caller to report a failure to. A
 * value of a row that does not parse as a tick expression acts as a null value there, rather than
 * invalidating the view, while the query of the view keeps failing on it when a user runs it.
 * <p>
 * View DDL checks and compiles the query of a view without running it for anyone (and
 * {@code CREATE VIEW}/{@code ALTER VIEW} open no cursor of the view body), so a tick expression
 * fails nothing there and those statements succeed before the range from 09:30 to "now" starts,
 * when it starts after it ends.
 */
public class MatViewTickExprTest extends AbstractCairoTest {
    // 2024-01-02, before the range from 09:30 to "now" starts, and after
    private static final long NOW_0300 = MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z");
    private static final long NOW_1200 = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");
    private static final String RANGE_ORDER_ERROR = "Invalid date range: start is after end";
    // makes the next view that the engine creates publish a row-expiry policy update, as a policy
    // that changes while CREATE VIEW creates the view does
    private static volatile boolean isExpiryPolicyUpdateArmed;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractCairoTest.engineFactory = conf -> new CairoEngine(conf) {
            @Override
            public @NotNull CreateTableResult createView(
                    SecurityContext securityContext,
                    MemoryMARW mem,
                    BlockFileWriter blockFileWriter,
                    Path path,
                    boolean ifNotExists,
                    CreateViewOperation operation,
                    @Nullable RecordMetadata metadata
            ) {
                final CreateTableResult result = super.createView(securityContext, mem, blockFileWriter, path, ifNotExists, operation, metadata);
                if (isExpiryPolicyUpdateArmed) {
                    isExpiryPolicyUpdateArmed = false;
                    getMetadataCache().publishExpiryPolicyUpdate();
                }
                return result;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testBareDateVariableTickCalendarDurationInViews() throws Exception {
        // A view filtered by a bare date variable expression with a tick calendar and a duration
        // that SQL parses when the query runs, the time list slot at 15:00 with a timezone of its
        // own, selects what the tick calendar keeps of the minute at 15:00, an hour longer: the
        // half hours from 15:00 to 16:00 of Friday 2025-01-24, which XNYS trades on from 14:30 to
        // 21:00Z. A materialized view rejects date-variable literals as non-deterministic, while
        // the static-date equivalent refreshes to the same rows.
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z"));
            execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 1_800_000_000L), 1 FROM long_sequence(48)");
            drainWalQueue();
            final String dateVarMv = "CREATE MATERIALIZED VIEW mv_bad AS (SELECT ts, count() c FROM base WHERE ts IN '$todayT[15:00@UTC]#XNYS;1h' SAMPLE BY 30m)";
            assertExceptionNoLeakCheck(dateVarMv, dateVarMv.indexOf('\''), "non-deterministic function cannot be used in materialized view: $today");
            Assert.assertNull(engine.getTableTokenIfExists("mv_bad"));

            execute("CREATE VIEW v AS (SELECT ts, count() c FROM base WHERE ts IN '$todayT[15:00@UTC]#XNYS;1h' SAMPLE BY 30m)");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, count() c FROM base WHERE ts IN '2025-01-24T[15:00@UTC]#XNYS;1h' SAMPLE BY 30m)");
            drainWalAndMatViewQueues();
            drainViewQueue();
            final String expected = """
                    ts\tc
                    2025-01-24T15:00:00.000000Z\t1
                    2025-01-24T15:30:00.000000Z\t1
                    2025-01-24T16:00:00.000000Z\t1
                    """;
            assertQuery("v")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns(expected);
            assertQuery("mv")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns(expected);
        });
    }

    @Test
    public void testBusinessDayRangeWithoutDayWithMalformedElementSuffixFailsCreate() throws Exception {
        // SQL rejects a view and a materialized view whose literal holds a range of business days
        // with a timezone of its element that does not parse as it creates them, at the literal,
        // on a Saturday too, when the range holds no business day and adds no interval, and
        // creates neither of them. With a timezone that parses, both are created on the Saturday,
        // and the view selects no row, not even the one on the Saturday.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-06T10:00:00.000000Z"));
            execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('2024-01-06T09:00:00.000000Z', 1)");
            drainWalQueue();
            // ? stands for the literal
            final String[] creates = {
                    "CREATE VIEW v AS (SELECT ts, v FROM base WHERE ts IN '?')",
                    "CREATE MATERIALIZED VIEW mv AS (SELECT ts, count() c FROM base WHERE ts IN '?' SAMPLE BY 1h)"
            };
            for (String sql : creates) {
                final String create = sql.replace("?", "[$today..$today + 0bd@Bogus/Zone]");
                assertExceptionNoLeakCheck(create, create.indexOf('\''), "invalid timezone: Bogus/Zone");
            }
            Assert.assertNull(engine.getTableTokenIfExists("v"));
            Assert.assertNull(engine.getTableTokenIfExists("mv"));

            final String validMv = creates[1].replace("?", "[$today..$today + 0bd@+00:00]");
            assertExceptionNoLeakCheck(validMv, validMv.indexOf('\''), "non-deterministic function cannot be used in materialized view: $today");
            Assert.assertNull(engine.getTableTokenIfExists("mv"));

            execute(creates[0].replace("?", "[$today..$today + 0bd@+00:00]"));
            drainViewQueue();
            Assert.assertNotNull(engine.getTableTokenIfExists("v"));
            assertQuery("v")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns("ts\tv\n");
        });
    }

    @Test
    public void testDateVariableRangeAddingNoIntervalWithMalformedElementSuffixFailsCreate() throws Exception {
        // SQL rejects a view and a materialized view whose literal holds a date variable range
        // with a timezone or day filter of its element that does not parse as it creates them, at
        // the literal, even when the range adds no interval then: at 03:00 the range from 09:30 to
        // "now" starts after it ends, and so does the range from tomorrow to today at any time.
        // With a timezone that parses, CREATE creates both views at 03:00 too: it opens the query
        // of a view to check it, without running it for anyone, and the range fails nothing there.
        // Both load after a restart, the materialized view stays valid after a refresh, and the
        // view selects the row at 10:00 at 12:00.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-02T08:00:00.000000Z', 1),
                    ('2024-01-02T10:00:00.000000Z', 1),
                    ('2024-01-03T09:00:00.000000Z', 1)
                    """);
            drainWalQueue();
            // ? stands for the literal
            final String viewSql = "SELECT ts, v FROM base WHERE ts IN '?'";
            final String matViewSql = "SELECT ts, count() c FROM base WHERE ts IN '?' SAMPLE BY 1h";
            for (String[] literal : new String[][]{
                    {"[$today + 570m..$now@Bogus/Zone]", "invalid timezone: Bogus/Zone"},
                    {"[$tomorrow..$today#Xyz]", "Invalid day name: Xyz"}
            }) {
                for (String sql : new String[]{"CREATE VIEW v AS (" + viewSql + ")", "CREATE MATERIALIZED VIEW mv AS (" + matViewSql + ")"}) {
                    final String create = sql.replace("?", literal[0]);
                    assertExceptionNoLeakCheck(create, create.indexOf('\''), literal[1]);
                }
            }

            final String wellFormed = "[$today + 570m..$now@+00:00]";
            final String mvCreate = "CREATE MATERIALIZED VIEW mv AS (" + matViewSql.replace("?", wellFormed) + ")";
            assertExceptionNoLeakCheck(mvCreate, mvCreate.indexOf('\''), "non-deterministic function cannot be used in materialized view: $today");
            Assert.assertNull(engine.getTableTokenIfExists("mv"));

            execute("CREATE VIEW v AS (" + viewSql.replace("?", wellFormed) + ")");
            drainViewQueue();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
            engine.releaseInactive();
            engine.releaseAllWriters();

            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                drainViewQueue(restarted);
                // the query of the view runs at 12:00
                restartedContext.initNow();
                assertQuery("v")
                        .withEngine(restarted)
                        .withContext(restartedContext)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .returns("""
                                ts\tv
                                2024-01-02T10:00:00.000000Z\t1
                                """);
                restarted.releaseInactive();
            }
        });
    }

    @Test
    public void testLiteralWithElementTimePartUnderListTimeFailsCreateAndActsAsNullInRefresh() throws Exception {
        // SQL rejects a view and a materialized view with a literal that has a static element with
        // a time part of its own that starts with a bracket, under a time of the list, as it creates
        // them. An older build created them, so a stored definition can hold such a literal: the
        // database starts with it, a refresh runs it as a null value and keeps the materialized view
        // valid, and a query of the view fails on it. The literal selected 10:00 on every day of
        // January. A month element without a time part of its own selects that too, which holds the
        // first row whatever day $today is in a refresh.
        assertLiteralFailsCreateAndActsAsNullInRefresh(
                """
                        ('2024-01-05T10:00:00.000000Z', 1),
                        ('2024-01-05T11:00:00.000000Z', 1),
                        ('2024-02-01T10:00:00.000000Z', 1)
                        """,
                new String[]{"[2024-01T[09:00,10:00], $today]T10:00"},
                "[2024-01, $today]T10:00",
                "2024-01-05T10:00:00.000000Z\t1",
                new String[]{"[2024-01T[09:00,10:00], $today]T10:00"},
                "Invalid date: 2024-01-01T09:00T10:00"
        );
    }

    @Test
    public void testLiteralWithUnknownDurationUnitFailsCreateAndActsAsNullInRefresh() throws Exception {
        // SQL rejects a view and a materialized view with a literal that has a duration unit that
        // the timestamp drivers do not add as it creates them. An older build created them, so a
        // stored definition can hold such a literal: the database starts with it, a refresh runs it
        // as a null value and keeps the materialized view valid, and a query of the view fails on
        // it, the same as with [$tomorrow@+00:00];1x, a literal without IR that does not parse. The
        // literal selected every row before $tomorrow. A refresh resolves $tomorrow against the
        // "now" of its context, see testRowValueDateVariableResolvesLikeLiteral, so each day that
        // it can resolve to, the day after the clock and the second day of the epoch, has a row in
        // its first hour and one before it. With a unit that the drivers add, the views hold the
        // first hour of $tomorrow.
        assertLiteralFailsCreateAndActsAsNullInRefresh(
                """
                        ('1970-01-01T09:00:00.000000Z', 1),
                        ('1970-01-02T00:30:00.000000Z', 1),
                        ('2024-01-02T09:00:00.000000Z', 1),
                        ('2024-01-03T00:30:00.000000Z', 1),
                        ('2024-01-03T09:00:00.000000Z', 1)
                        """,
                new String[]{"$tomorrow;1x", "$today;1x"},
                "$tomorrow;1h",
                "2024-01-03T00:30:00.000000Z\t1",
                new String[]{"$tomorrow;1x", "[$tomorrow@+00:00];1x"},
                "Invalid duration unit: x"
        );
    }

    @Test
    public void testLiteralWithUnknownOffsetUnitFailsCreateAndActsAsNullInRefresh() throws Exception {
        // SQL rejects a view, a materialized view, and a row-expiry policy with a literal that has a
        // date variable offset unit that the timestamp drivers do not add as it creates them. An older
        // build created them, so a stored definition can hold such a literal: the database starts with
        // it, a refresh runs it as a null value and keeps the materialized view valid, and a query of
        // the view fails on it, the same as with [$tomorrow + 1x@+00:00], a literal without IR that
        // does not parse. With the known unit D, $today + 1D selects the row on 2024-01-03, and a
        // refresh at epoch resolves $today + 1D to 1970-01-02.
        assertLiteralFailsCreateAndActsAsNullInRefresh(
                """
                        ('1970-01-01T09:00:00.000000Z', 1),
                        ('1970-01-02T00:30:00.000000Z', 1),
                        ('2024-01-02T09:00:00.000000Z', 1),
                        ('2024-01-03T00:30:00.000000Z', 1)
                        """,
                new String[]{"$tomorrow + 1x", "$now - 1x"},
                new int[]{13, 8},
                "$today + 1D",
                "2024-01-03T00:30:00.000000Z\t1",
                new String[]{"$tomorrow + 1x", "[$tomorrow + 1x@+00:00]"},
                "Invalid time unit: x"
        );
    }

    @Test
    public void testMatViewFailingCheckBeforeRangeStart() throws Exception {
        // CREATE MATERIALIZED VIEW opens the query of the view to check it. At 03:00, when the range
        // from 09:30 to "now" starts after it ends, a query whose scalar sub-query returns both rows
        // of base fails as CREATE opens it: CREATE fails with its error and creates no view, and a
        // query fails on the range when it runs at 03:00 after that.
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_0300);
            createRangeTables();
            assertStatementFails(
                    "CREATE MATERIALIZED VIEW mvx AS (SELECT ts, count() c FROM base WHERE ts > (SELECT ts FROM base) SAMPLE BY 1h)",
                    "scalar sub-query returned more than one row"
            );
            Assert.assertNull(engine.getTableTokenIfExists("mvx"));
            assertCompileProbeDown();
        });
    }

    @Test
    public void testMonotonicChainLiteralRejectedInMatViewAndWorksInView() throws Exception {
        // A view filtered by a function of the timestamp IN a date variable literal selects the
        // same rows as the same literal on the timestamp itself; a materialized view rejects all
        // three as non-deterministic at the literal.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (String expr : new String[]{"ts", "timestamp_floor('h', ts)", "to_timezone(ts, 'UTC')"}) {
                final String mvSql = "CREATE MATERIALIZED VIEW mv_bad AS (SELECT ts, count() c FROM base WHERE " + expr + " IN '$today' SAMPLE BY 1h)";
                assertExceptionNoLeakCheck(mvSql, mvSql.indexOf("'$today'"), "non-deterministic function cannot be used in materialized view: $today");
            }
            Assert.assertNull(engine.getTableTokenIfExists("mv_bad"));

            execute("CREATE VIEW literal_view AS (SELECT ts, count() c FROM base WHERE ts IN '$today' SAMPLE BY 1h)");
            execute("CREATE VIEW floor_view AS (SELECT ts, count() c FROM base WHERE timestamp_floor('h', ts) IN '$today' SAMPLE BY 1h)");
            execute("CREATE VIEW zone_view AS (SELECT ts, count() c FROM base WHERE to_timezone(ts, 'UTC') IN '$today' SAMPLE BY 1h)");
            // a row on the first day of the epoch, on the day before the clock, and on the day of the clock
            execute("""
                    INSERT INTO base VALUES
                    ('1970-01-01T01:00:00.000000Z', 1),
                    ('2024-01-01T23:00:00.000000Z', 1),
                    ('2024-01-02T08:00:00.000000Z', 1)
                    """);
            drainWalQueue();
            drainViewQueue();
            assertQuery("literal_view")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns("""
                            ts\tc
                            2024-01-02T08:00:00.000000Z\t1
                            """);
            assertSqlCursors("literal_view", "floor_view");
            assertSqlCursors("literal_view", "zone_view");
        });
    }

    @Test
    public void testPointInTimeLiteralWithMalformedTimeFailsCreateAndActsAsNullInRefresh() throws Exception {
        // An element that keeps its own time ignores the time part of the list, which still has to
        // parse: SQL rejects a view and a materialized view whose literal, one that it parses on
        // every evaluation, has a time part that does not parse, as it creates them. An older build
        // created them, so a stored definition can hold such a literal: the database starts with it,
        // a refresh runs it as a null value and keeps the materialized view valid, where it selected
        // the rows of the element, and a query of the view fails on it. A refresh resolves $now
        // against the "now" of its context, see testRowValueDateVariableResolvesLikeLiteral, so the
        // hour after each "now" that it can resolve to, the clock and the start of the epoch, has a
        // row. With a time part that parses, the views hold the hour after "now".
        assertLiteralFailsCreateAndActsAsNullInRefresh(
                """
                        ('1970-01-01T00:30:00.000000Z', 1),
                        ('2024-01-02T03:30:00.000000Z', 1),
                        ('2024-01-02T09:00:00.000000Z', 1)
                        """,
                new String[]{"[$now..$now + 1h@+00:00]T[25:00]", "[$now@+00:00, $now..$now + 1h]T25:00"},
                "[$now..$now + 1h@+00:00]T[10:00]",
                "2024-01-02T03:30:00.000000Z\t1",
                new String[]{"[$now..$now + 1h@+00:00]T[25:00]", "[$now@+00:00, $now..$now + 1h]T25:00"},
                "Invalid date: 2024-01-02T25:00"
        );
    }

    @Test
    public void testPointInTimeRangeElementDayFilterInViewsAcrossRestart() throws Exception {
        // A range between two points in time keeps its interval only when it starts on a day of the
        // day filter of its element: on Sunday 2025-01-19 at 12:00, v_sun holds the row at 13:00
        // and v_thu none, before and after a restart. Materialized views reject date-variable
        // literals as non-deterministic.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-19T12:00:00.000000Z"));
            execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('1970-01-01T01:00:00.000000Z', 1),
                    ('2025-01-19T13:00:00.000000Z', 1)
                    """);
            drainWalQueue();
            for (String day : new String[]{"Thu", "Sun"}) {
                final String mvSql = "CREATE MATERIALIZED VIEW mv_" + day + " AS (SELECT ts, count() c FROM base WHERE ts IN '[$now..$now + 2h#" + day + "]' SAMPLE BY 1h)";
                assertExceptionNoLeakCheck(mvSql, mvSql.indexOf('\''), "non-deterministic function cannot be used in materialized view: $now");
            }
            execute("CREATE VIEW v_thu AS (SELECT ts, count() c FROM base WHERE ts IN '[$now..$now + 2h#Thu]' SAMPLE BY 1h)");
            execute("CREATE VIEW v_sun AS (SELECT ts, count() c FROM base WHERE ts IN '[$now..$now + 2h#Sun]' SAMPLE BY 1h)");
            drainViewQueue();
            final String rowsByFilterDay = """
                    SELECT day_of_week(ts) = filter_day is_on_filter_day, count(), sum(c)
                    FROM (
                        SELECT ts, c, 4 filter_day FROM v_thu
                        UNION ALL
                        SELECT ts, c, 7 filter_day FROM v_sun
                    )
                    """;
            final String oneRowOnFilterDay = """
                    is_on_filter_day\tcount\tsum
                    true\t1\t1
                    """;
            assertQuery(rowsByFilterDay)
                    .noLeakCheck()
                    .expectSize()
                    .returns(oneRowOnFilterDay);
            engine.releaseInactive();
            engine.releaseAllWriters();

            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                drainViewQueue(restarted);
                restartedContext.initNow();
                assertQuery(rowsByFilterDay)
                        .withEngine(restarted)
                        .withContext(restartedContext)
                        .noLeakCheck()
                        .expectSize()
                        .returns(oneRowOnFilterDay);
                restarted.releaseInactive();
            }
        });
    }

    @Test
    public void testPointInTimeRangeLiteralWithUnknownElementDayFilterFailsCreateAndActsAsNullInRefresh() throws Exception {
        // A day filter of the element of a range between two points in time that does not parse,
        // also after a timezone of the element, fails CREATE VIEW and CREATE MATERIALIZED VIEW at
        // the literal. An older build created them, so a stored definition can hold such a
        // literal: the database starts with it, a refresh runs it as a null value and keeps the
        // materialized view valid, where it selected the rows of the range, and a query of the
        // view fails on it. A refresh resolves $now against the "now" of its context, see
        // testRowValueDateVariableResolvesLikeLiteral, so the hour after each "now" that it can
        // resolve to, the clock on Tuesday 2024-01-02 and the start of the epoch on a Thursday,
        // has a row. With a day filter of workdays, the views hold the hour after "now".
        assertLiteralFailsCreateAndActsAsNullInRefresh(
                """
                        ('1970-01-01T00:30:00.000000Z', 1),
                        ('2024-01-02T03:30:00.000000Z', 1),
                        ('2024-01-02T09:00:00.000000Z', 1)
                        """,
                new String[]{"[$now..$now + 1h#Xyz]", "[$now..$now + 1h@UTC+05#Xyz]"},
                "[$now..$now + 1h#wd]",
                "2024-01-02T03:30:00.000000Z\t1",
                new String[]{"[$now..$now + 1h#Xyz]"},
                "Invalid day name: Xyz"
        );
    }

    @Test
    public void testPointInTimeRangeLiteralWithMalformedDurationFailsCreateAndActsAsNullInRefresh() throws Exception {
        // A range between two points in time ignores its duration, which still has to parse: SQL
        // rejects a view and a materialized view whose literal has a duration that does not parse as
        // it creates them. An older build created them, so a stored definition can hold such a
        // literal: the database starts with it, a refresh runs it as a null value and keeps the
        // materialized view valid, where it selected the rows of the range, and a query of the view
        // fails on it. A refresh resolves $now against the "now" of its context, see
        // testRowValueDateVariableResolvesLikeLiteral, so the hour after each "now" that it can
        // resolve to, the clock and the start of the epoch, has a row. With a duration that parses,
        // the views hold the hour after "now".
        assertLiteralFailsCreateAndActsAsNullInRefresh(
                """
                        ('1970-01-01T00:30:00.000000Z', 1),
                        ('2024-01-02T03:30:00.000000Z', 1),
                        ('2024-01-02T09:00:00.000000Z', 1)
                        """,
                new String[]{"$now..$now + 1h;1x"},
                "$now..$now + 1h;1h",
                "2024-01-02T03:30:00.000000Z\t1",
                new String[]{"$now..$now + 1h;1x"},
                "Invalid duration unit: x"
        );
    }

    @Test
    public void testRangeElementSuffixInViewsAcrossRestart() throws Exception {
        // A view and a materialized view store the text of their query, which the database parses
        // again after a restart. A range between two points in time with a day filter, or a
        // timezone and a day filter, of its element, and a range of days with a timezone of its
        // element before its day filter, select the same rows before the restart and after it, when
        // the materialized views refresh and stay valid. A view runs at the clock: on Sunday
        // 2025-01-19 at 12:00, [$now - 2h..$now#Sun] holds the rows from 10:00 to 12:00,
        // [$now - 2h..$now#Mon] none, and the Sunday at UTC+05 runs from 2025-01-18T19:00Z to
        // 2025-01-19T19:00Z. A refresh resolves $now against the "now" of its context, the start of
        // the epoch, Thursday 1970-01-01 at 00:00, see testRowValueDateVariableResolvesLikeLiteral,
        // so each materialized view holds the rows of that Thursday that the suffix of its element
        // selects, as does its twin, which has the suffix on the list:
        // [$now..$now + 2h#Thu, $now + 24h..$now + 26h#Thu] keeps 00:00 to 02:00 and drops those
        // hours of the Friday, 00:00 to 02:00 at UTC-05 is 05:00 to 07:00Z, and the Thursday at
        // UTC+05 ends at 19:00Z, before the row at 20:00Z. A timezone read as UTC would select
        // 00:00 to 02:00Z instead, and keep the row at 20:00Z.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-19T12:00:00.000000Z"));
            execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('1970-01-01T01:00:00.000000Z', 1),
                    ('1970-01-01T06:00:00.000000Z', 1),
                    ('1970-01-01T20:00:00.000000Z', 1),
                    ('1970-01-02T01:00:00.000000Z', 1),
                    ('2025-01-18T18:00:00.000000Z', 1),
                    ('2025-01-18T19:00:00.000000Z', 1),
                    ('2025-01-19T05:00:00.000000Z', 1),
                    ('2025-01-19T10:00:00.000000Z', 1),
                    ('2025-01-19T11:00:00.000000Z', 1),
                    ('2025-01-19T19:00:00.000000Z', 1)
                    """);
            drainWalQueue();
            // the literal of a view and its rows on the Sunday
            final String[][] views = {
                    {"[$now - 2h..$now#Sun]", "2025-01-19T10:00:00.000000Z\t1\n2025-01-19T11:00:00.000000Z\t1\n"},
                    {"[$now - 2h..$now#Mon]", ""},
                    {
                            "[$today..$tomorrow@UTC+05#Sun]",
                            "2025-01-18T19:00:00.000000Z\t1\n2025-01-19T05:00:00.000000Z\t1\n2025-01-19T10:00:00.000000Z\t1\n2025-01-19T11:00:00.000000Z\t1\n"
                    }
            };
            // date-variable literals are rejected in materialized views, while static-date
            // equivalents refresh identically across a restart
            final String[][] rejectedMatViews = {
                    {"[$now..$now + 2h#Thu, $now + 24h..$now + 26h#Thu]", "$now"},
                    {"[$now..$now + 2h@UTC-05#Thu]", "$now"},
                    {"[$today..$tomorrow@UTC+05#Thu]", "$today"}
            };
            for (String[] mv : rejectedMatViews) {
                final String sql = "CREATE MATERIALIZED VIEW mv_bad AS (SELECT ts, count() c FROM base WHERE ts IN '" + mv[0] + "' SAMPLE BY 1h)";
                assertExceptionNoLeakCheck(sql, sql.indexOf('\''), "non-deterministic function cannot be used in materialized view: " + mv[1]);
            }
            final String[][] matViews = {
                    {
                            "[2025-01-19@UTC+05#Sun]",
                            "2025-01-18T19:00:00.000000Z\t1\n2025-01-19T05:00:00.000000Z\t1\n2025-01-19T10:00:00.000000Z\t1\n2025-01-19T11:00:00.000000Z\t1\n",
                            "[2025-01-19]@UTC+05#Sun"
                    }
            };
            for (int i = 0; i < views.length; i++) {
                execute("CREATE VIEW v" + i + " AS (SELECT ts, v FROM base WHERE ts IN '" + views[i][0] + "')");
            }
            for (int i = 0; i < matViews.length; i++) {
                execute("CREATE MATERIALIZED VIEW mv" + i + " AS (SELECT ts, count() c FROM base WHERE ts IN '" + matViews[i][0] + "' SAMPLE BY 1h)");
                execute("CREATE MATERIALIZED VIEW lmv" + i + " AS (SELECT ts, count() c FROM base WHERE ts IN '" + matViews[i][2] + "' SAMPLE BY 1h)");
            }
            drainWalAndMatViewQueues();
            drainViewQueue();
            for (int i = 0; i < views.length; i++) {
                assertQuery("v" + i)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .returns("ts\tv\n" + views[i][1]);
            }
            for (int i = 0; i < matViews.length; i++) {
                assertQuery("mv" + i)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .returns("ts\tc\n" + matViews[i][1]);
                assertSqlCursors("lmv" + i, "mv" + i);
            }
            engine.releaseInactive();
            engine.releaseAllWriters();

            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                drainWalAndMatViewQueues(restarted);
                drainViewQueue(restarted);
                final StringBuilder statuses = new StringBuilder("view_name\tview_status\n");
                for (int i = 0; i < matViews.length; i++) {
                    restarted.execute("REFRESH MATERIALIZED VIEW lmv" + i + " FULL", restartedContext);
                    restarted.execute("REFRESH MATERIALIZED VIEW mv" + i + " FULL", restartedContext);
                    statuses.append("lmv").append(i).append("\tvalid\n");
                }
                for (int i = 0; i < matViews.length; i++) {
                    statuses.append("mv").append(i).append("\tvalid\n");
                }
                drainWalAndMatViewQueues(restarted);
                assertQuery("SELECT view_name, view_status FROM materialized_views() ORDER BY view_name")
                        .withEngine(restarted)
                        .withContext(restartedContext)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(statuses);
                // the queries of the views run at 12:00
                restartedContext.initNow();
                for (int i = 0; i < views.length; i++) {
                    assertQuery("v" + i)
                            .withEngine(restarted)
                            .withContext(restartedContext)
                            .noLeakCheck()
                            .inferRandomAccess()
                            .inferTimestamp()
                            .sizeMayVary()
                            .returns("ts\tv\n" + views[i][1]);
                }
                final StringSink expected = new StringSink();
                final StringSink actual = new StringSink();
                for (int i = 0; i < matViews.length; i++) {
                    assertQuery("mv" + i)
                            .withEngine(restarted)
                            .withContext(restartedContext)
                            .noLeakCheck()
                            .inferRandomAccess()
                            .inferTimestamp()
                            .sizeMayVary()
                            .returns("ts\tc\n" + matViews[i][1]);
                    TestUtils.printSql(restarted, restartedContext, "lmv" + i, expected);
                    TestUtils.printSql(restarted, restartedContext, "mv" + i, actual);
                    TestUtils.assertEquals("mv" + i, expected, actual);
                }
                restarted.releaseInactive();
            }
        });
    }

    @Test
    public void testRowValueDateVariableActsAsNullInMatViewRefresh() throws Exception {
        // Materialized views forbid clock-dependent functions (including date-variable TICK
        // literals). When a row value supplies a TICK expression at refresh time, static dates
        // match normally while date variables ($today, $now, $yesterday, $tomorrow) are disallowed
        // under the refresh context's non-determinism guard and treated leniently as NULL (matching
        // unparseable row values): IN matches no row (never fabricating 1970-01-01 matches), NOT IN
        // matches the row, and the view stays valid. A user's own SELECT resolves date variables
        // against the query's "now".
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
            execute("CREATE TABLE base (ts TIMESTAMP, ts2 TIMESTAMP, s STRING, vc VARCHAR, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE base_ns (ts TIMESTAMP_NS, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");

            // Every literal date-variable form is rejected at CREATE MATERIALIZED VIEW.
            final String[][] rejectedMvs = {
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts IN '$today' SAMPLE BY 1h)", "$today"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts NOT IN '$yesterday' SAMPLE BY 1h)", "$yesterday"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts != '$tomorrow' SAMPLE BY 1h)", "$tomorrow"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts IN '$TODAY' SAMPLE BY 1h)", "$today"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts IN concat('$', 'today') SAMPLE BY 1h)", "$today"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts IN '$today' OR ts IN '$yesterday' SAMPLE BY 1h)", "$today"},
                    // Cover both AND orderings: WhereClauseParser walks left-associative AND right-to-left,
                    // so leading predicates reach RuntimeIntervalModelBuilder after the trailing disjoint days empty it.
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts IN '2024-01-01' AND ts IN '2024-01-02' AND ts IN '$now' SAMPLE BY 1h)", "$now"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts IN '$now' AND ts IN '2024-01-01' AND ts IN '2024-01-02' SAMPLE BY 1h)", "$now"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts NOT IN '$now' AND ts IN '2024-01-01' AND ts IN '2024-01-02' SAMPLE BY 1h)", "$now"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts != '$tomorrow' AND ts IN '2024-01-01' AND ts IN '2024-01-02' SAMPLE BY 1h)", "$tomorrow"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts2 IN '$today' SAMPLE BY 1h)", "$today"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts IN '$now - 1h..$now' OR v < 0 SAMPLE BY 1h)", "$now"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE timestamp_floor('h', ts) IN '$today' SAMPLE BY 1h)", "$today"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, count() c FROM base WHERE ts IN (SELECT ts FROM base WHERE ts2 IN '$today') SAMPLE BY 1h)", "$today"},
                    {"CREATE MATERIALIZED VIEW bad AS (SELECT ts, ts IN '$today' matched FROM base)", "$today"}
            };
            for (String[] mv : rejectedMvs) {
                final String sql = mv[0];
                final int pos = sql.contains("concat(") ? sql.indexOf("concat(") : sql.indexOf("'$");
                assertExceptionNoLeakCheck(sql, pos, "non-deterministic function cannot be used in materialized view: " + mv[1]);
            }
            Assert.assertNull(engine.getTableTokenIfExists("bad"));

            // Row-value forms stay accepted for deterministic static values.
            execute("CREATE MATERIALIZED VIEW mv_in AS (SELECT ts, count() c FROM base WHERE ts IN s SAMPLE BY 1h)");
            execute("CREATE MATERIALIZED VIEW mv_not_in AS (SELECT ts, count() c FROM base WHERE ts NOT IN s SAMPLE BY 1h)");
            execute("CREATE MATERIALIZED VIEW mv_vc AS (SELECT ts, count() c FROM base WHERE ts IN vc SAMPLE BY 1h)");
            execute("CREATE MATERIALIZED VIEW mv_pass AS (SELECT ts, s FROM base WHERE ts IN s)");
            execute("CREATE MATERIALIZED VIEW mv_ts2 AS (SELECT ts, count() c FROM base WHERE ts2 IN s SAMPLE BY 1h)");
            execute("CREATE MATERIALIZED VIEW mv_ts2_not_in AS (SELECT ts, count() c FROM base WHERE ts2 NOT IN s SAMPLE BY 1h)");
            execute("CREATE MATERIALIZED VIEW mv_ns AS (SELECT ts, count() c FROM base_ns WHERE ts IN s SAMPLE BY 1h)");

            execute("""
                    INSERT INTO base VALUES
                    ('1970-01-01T01:00:00.000000Z', '1970-01-01T01:00:00.000000Z', '$today', '$today', 1),
                    ('1970-01-01T02:00:00.000000Z', '1970-01-01T02:00:00.000000Z', '$now - 1h..$now', '$now - 1h..$now', 1),
                    ('2024-01-02T01:00:00.000000Z', '2024-01-02T01:00:00.000000Z', '$today', '$today', 1),
                    ('2024-01-02T02:00:00.000000Z', '2024-01-02T02:00:00.000000Z', '[2024-01-02, $today]', '[2024-01-02, $today]', 1),
                    ('2024-01-02T03:00:00.000000Z', '2024-01-02T03:00:00.000000Z', '2024-01-02', '2024-01-02', 1)
                    """);
            execute("""
                    INSERT INTO base_ns VALUES
                    ('1970-01-01T01:00:00.000000000Z', '$today'),
                    ('2024-01-02T01:00:00.000000000Z', '$today'),
                    ('2024-01-02T03:00:00.000000000Z', '2024-01-02')
                    """);
            drainWalAndMatViewQueues();

            assertQuery("SELECT view_name, view_status FROM materialized_views() ORDER BY view_name")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            view_name\tview_status
                            mv_in\tvalid
                            mv_not_in\tvalid
                            mv_ns\tvalid
                            mv_pass\tvalid
                            mv_ts2\tvalid
                            mv_ts2_not_in\tvalid
                            mv_vc\tvalid
                            """);

            // Only the static '2024-01-02' row matches; no 1970-01-01 fabrication.
            final String expectedStatic = """
                    ts\tc
                    2024-01-02T03:00:00.000000Z\t1
                    """;
            assertQuery("mv_in").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(expectedStatic);
            assertQuery("mv_vc").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(expectedStatic);
            assertQuery("mv_ts2").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(expectedStatic);
            assertQuery("mv_pass").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns("""
                    ts\ts
                    2024-01-02T03:00:00.000000Z\t2024-01-02
                    """);
            assertQuery("mv_ns").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns("""
                    ts\tc
                    2024-01-02T03:00:00.000000000Z\t1
                    """);
            // NOT IN is the exact negation of IN: all date-variable rows match, static match excluded.
            final String expectedNotIn = """
                    ts\tc
                    1970-01-01T01:00:00.000000Z\t1
                    1970-01-01T02:00:00.000000Z\t1
                    2024-01-02T01:00:00.000000Z\t1
                    2024-01-02T02:00:00.000000Z\t1
                    """;
            assertQuery("mv_not_in").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(expectedNotIn);
            assertQuery("mv_ts2_not_in").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(expectedNotIn);

            // Incremental insert + full refresh preserve the same deterministic result.
            execute("""
                    INSERT INTO base VALUES
                    ('1970-01-01T04:00:00.000000Z', '1970-01-01T04:00:00.000000Z', '$today', '$today', 1),
                    ('2024-01-02T04:00:00.000000Z', '2024-01-02T04:00:00.000000Z', '2024-01-02', '2024-01-02', 1)
                    """);
            drainWalAndMatViewQueues();
            final String expectedAfterInc = """
                    ts\tc
                    2024-01-02T03:00:00.000000Z\t1
                    2024-01-02T04:00:00.000000Z\t1
                    """;
            assertQuery("mv_in").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(expectedAfterInc);
            execute("REFRESH MATERIALIZED VIEW mv_in FULL");
            drainWalAndMatViewQueues();
            assertQuery("mv_in").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(expectedAfterInc);

            // User's own SELECT still resolves '$today' against the query clock (2024-01-02).
            assertQuery("SELECT ts, count() c FROM base WHERE ts IN s SAMPLE BY 1h")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns("""
                            ts\tc
                            2024-01-02T01:00:00.000000Z\t1
                            2024-01-02T02:00:00.000000Z\t1
                            2024-01-02T03:00:00.000000Z\t1
                            2024-01-02T04:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testRowValueThatDoesNotParseKeepsViewValid() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            execute("CREATE TABLE base (ts TIMESTAMP, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW in_view AS (SELECT ts, count() c FROM base WHERE ts IN s SAMPLE BY 1h)");
            execute("CREATE MATERIALIZED VIEW not_in_view AS (SELECT ts, count() c FROM base WHERE ts NOT IN s SAMPLE BY 1h)");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-02T08:00:00.000000Z', '2024-01-02'),
                    ('2024-01-02T09:00:00.000000Z', 'garbage'),
                    ('2024-01-02T10:00:00.000000Z', '2024-01-02T10:00'),
                    ('2024-01-02T11:00:00.000000Z', '2024-01-03')
                    """);
            drainWalAndMatViewQueues();
            assertQuery("SELECT view_name, view_status FROM materialized_views() ORDER BY view_name")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            view_name\tview_status
                            in_view\tvalid
                            not_in_view\tvalid
                            """);
            // the value that does not parse acts as null: no timestamp is in it
            assertQuery("in_view")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns("""
                            ts\tc
                            2024-01-02T08:00:00.000000Z\t1
                            2024-01-02T10:00:00.000000Z\t1
                            """);
            assertQuery("not_in_view")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns("""
                            ts\tc
                            2024-01-02T09:00:00.000000Z\t1
                            2024-01-02T11:00:00.000000Z\t1
                            """);
            // the query of the view fails on the value when a user runs it
            final String query = "SELECT ts, count() c FROM base WHERE ts IN s SAMPLE BY 1h";
            assertExceptionNoLeakCheck(query, query.indexOf(" s ") + 1, "Invalid date: garbage");
        });
    }

    @Test
    public void testStaticDateTickCalendarDurationInViews() throws Exception {
        // A view filtered by a literal with a fixed date, a date variable, a tick calendar and a
        // duration selects the 30 half hours of both 2025-01-24 and $today (2025-01-27). A
        // materialized view rejects the date-variable literal as non-deterministic, while the
        // static-date equivalent refreshes to the same 30 half hours.
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z"));
            execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 1_800_000_000L), 1 FROM long_sequence(192)");
            drainWalQueue();
            final String dateVarMv = "CREATE MATERIALIZED VIEW mv_bad AS (SELECT ts, count() c FROM base WHERE ts IN '[$today, 2025-01-24]#XNYS;1h' SAMPLE BY 30m)";
            assertExceptionNoLeakCheck(dateVarMv, dateVarMv.indexOf('\''), "non-deterministic function cannot be used in materialized view: $today");
            Assert.assertNull(engine.getTableTokenIfExists("mv_bad"));

            execute("CREATE VIEW v AS (SELECT ts, count() c FROM base WHERE ts IN '[$today, 2025-01-24]#XNYS;1h' SAMPLE BY 30m)");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, count() c FROM base WHERE ts IN '[2025-01-27, 2025-01-24]#XNYS;1h' SAMPLE BY 30m)");
            drainWalAndMatViewQueues();
            drainViewQueue();
            final String expected = """
                    count\tmin\tmax\tsum
                    30\t2025-01-24T14:30:00.000000Z\t2025-01-27T21:30:00.000000Z\t30
                    """;
            assertQuery("SELECT count(), min(ts), max(ts), sum(c) FROM v")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT count(), min(ts), max(ts), sum(c) FROM mv")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testStructuralExpiryPolicyFailingCheckBeforeRangeStart() throws Exception {
        // SQL checks a row-expiry policy with a window function as it sets it, by opening the query
        // that a read of the view runs with the policy. At 03:00, when the range from 09:30 to "now"
        // starts after it ends, a policy whose scalar sub-query returns both rows of the view fails
        // as ALTER opens that query: ALTER rejects the policy, the view keeps showing both rows, and
        // a query fails on the range when it runs at 03:00 after that.
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_0300);
            createRangeTables();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM pbase)");
            drainWalAndMatViewQueues();
            final String policy = "v < max(v) OVER (PARTITION BY k) AND ts > (SELECT ts FROM mv)";
            final String sql = "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN " + policy;
            assertExceptionNoLeakCheck(sql, sql.indexOf(policy), "invalid EXPIRE ROWS policy: scalar sub-query returned more than one row");
            assertCompileProbeDown();
            assertQuery("SELECT count() FROM mv")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            2
                            """);
        });
    }

    @Test
    public void testStructuralExpiryPolicySetBeforeRangeStart() throws Exception {
        // SQL checks a row-expiry policy with a window function as it sets it, by opening the query
        // that a read of the view runs with the policy, which evaluates the range of the policy. At
        // 03:00, when the range from 09:30 to "now" starts after it ends, ALTER and CREATE set such
        // policies, which the views keep after a restart.
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_0300);
            createRangeTables();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM pbase)");
            drainWalAndMatViewQueues();
            final String orPolicy = "ts IN '$today + 570m..$now' OR v < max(v) OVER (PARTITION BY k)";
            for (String policy : new String[]{"v < max(v) OVER (PARTITION BY k) AND ts IN '$today + 570m..$now'", orPolicy}) {
                execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN " + policy);
                drainWalAndMatViewQueues();
                assertCompileProbeDown();
                assertExpiryPolicy(engine, sqlExecutionContext, "mv", policy);
            }
            execute("CREATE MATERIALIZED VIEW mv2 AS (SELECT * FROM pbase) EXPIRE ROWS WHEN " + orPolicy);
            drainWalAndMatViewQueues();
            assertCompileProbeDown();
            assertExpiryPolicy(engine, sqlExecutionContext, "mv2", orPolicy);
            engine.releaseInactive();
            engine.releaseAllWriters();

            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                drainWalAndMatViewQueues(restarted);
                assertExpiryPolicy(restarted, restartedContext, "mv", orPolicy);
                assertExpiryPolicy(restarted, restartedContext, "mv2", orPolicy);
                restarted.releaseInactive();
            }
        });
    }

    @Test
    public void testViewOverLazilyBoundJoinsCreatedAndAlteredBeforeRangeStart() throws Exception {
        // A parallel HORIZON JOIN binds the filter of the table it joins, and a parallel WINDOW JOIN
        // its join filter, when it reads its first row, and a serial one when it opens. CREATE VIEW
        // and ALTER VIEW compile the query of the view without opening a cursor of its body. At
        // 03:00, when the range from 09:30 to "now" starts after it ends, both succeed either way.
        // The query of the view fails on the range when it runs at 03:00, and returns the rows of
        // the range at 12:00. A body whose scalar sub-query fails when read is also recorded by
        // ALTER VIEW and fails when read, leaving the compile probe flag down.
        final boolean isParallelHorizonJoinEnabled = sqlExecutionContext.isParallelHorizonJoinEnabled();
        final boolean isParallelWindowJoinEnabled = sqlExecutionContext.isParallelWindowJoinEnabled();
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_0300);
            createRangeTables();
            // the query of the view, and its rows at 12:00: of q, only the rows at 10:00 and 11:00
            // are in the range, and no bid is negative
            final String[][] queries = {
                    {
                            "SELECT avg(q.bid) a FROM t HORIZON JOIN (SELECT * FROM q WHERE ts IN '$today + 570m..$now' OR bid < 0) q ON (t.sym = q.sym) RANGE FROM 0s TO 0s STEP 1s AS h",
                            "a\n2.5\n"
                    },
                    {
                            "SELECT avg(q.bid) a FROM t HORIZON JOIN q ON (t.sym = q.sym AND (q.ts IN '$today + 570m..$now' OR q.bid < 0)) RANGE FROM 0s TO 0s STEP 1s AS h",
                            "a\n2.5\n"
                    },
                    // at offset 0, each row of t gets the row of q at its time
                    {
                            "SELECT t.ts, h.offset, q.bid FROM t HORIZON JOIN (SELECT * FROM q WHERE ts IN '$today + 570m..$now' OR bid < 0) q ON (t.sym = q.sym) LIST (0s) AS h",
                            "ts\toffset\tbid\n2024-01-02T10:00:00.000000Z\t0\t2.0\n2024-01-02T11:00:00.000000Z\t0\t3.0\n"
                    },
                    // the 3 hours around each row of t hold both rows of q in the range
                    {
                            "SELECT t.ts, sum(q.bid) s FROM t WINDOW JOIN q ON (t.sym = q.sym AND (q.ts IN '$today + 570m..$now' OR q.bid < 0)) RANGE BETWEEN 3 hours PRECEDING AND 3 hours FOLLOWING",
                            "ts\ts\n2024-01-02T10:00:00.000000Z\t5.0\n2024-01-02T11:00:00.000000Z\t5.0\n"
                    }
            };
            try {
                for (boolean isParallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                    sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                    for (int i = 0; i < queries.length; i++) {
                        final String view = (isParallel ? "parallel" : "serial") + i;
                        setCurrentMicros(NOW_0300);
                        execute("CREATE VIEW " + view + " AS (" + queries[i][0] + ")");
                        execute("ALTER VIEW " + view + " AS (" + queries[i][0] + ")");
                        drainViewQueue();
                        Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                        assertViewFails(view, RANGE_ORDER_ERROR);
                        setCurrentMicros(NOW_1200);
                        assertQuery(view)
                                .noLeakCheck()
                                .inferRandomAccess()
                                .inferTimestamp()
                                .sizeMayVary()
                                .returns(queries[i][1]);
                    }
                }

                sqlExecutionContext.setParallelHorizonJoinEnabled(true);
                setCurrentMicros(NOW_0300);
                execute("ALTER VIEW parallel0 AS (SELECT avg(q.bid) a FROM t HORIZON JOIN (SELECT * FROM q WHERE bid > (SELECT bid FROM q) OR bid < 0) q ON (t.sym = q.sym) RANGE FROM 0s TO 0s STEP 1s AS h)");
                drainViewQueue();
                assertViewFails("parallel0", "scalar sub-query returned more than one row");
                assertCompileProbeDown();
            } finally {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallelHorizonJoinEnabled);
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallelWindowJoinEnabled);
            }
        });
    }

    @Test
    public void testViewReprobedAfterExpiryChangeBeforeRangeStart() throws Exception {
        // CREATE VIEW compiles the query of the view again, without opening a cursor of its body,
        // when a row-expiry policy changes while it creates the view. At 03:00, when the range from
        // 09:30 to "now" starts after it ends, that check succeeds too: over a parallel HORIZON JOIN
        // and over a filter that the JIT compiles. A body whose scalar sub-query fails when read is
        // also recorded and fails when read, leaving the compile probe flag down.
        final boolean isParallelHorizonJoinEnabled = sqlExecutionContext.isParallelHorizonJoinEnabled();
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_0300);
            createRangeTables();
            try {
                sqlExecutionContext.setParallelHorizonJoinEnabled(true);
                for (String[] view : new String[][]{
                        {"w1", "SELECT avg(q.bid) a FROM t HORIZON JOIN (SELECT * FROM q WHERE ts IN '$today + 570m..$now' OR bid < 0) q ON (t.sym = q.sym) RANGE FROM 0s TO 0s STEP 1s AS h"},
                        {"w2", "SELECT ts, v FROM base WHERE ts IN '$today + 570m..$now' AND v > 0"}
                }) {
                    isExpiryPolicyUpdateArmed = true;
                    execute("CREATE VIEW " + view[0] + " AS (" + view[1] + ")");
                    // the engine published the update as it created the view
                    Assert.assertFalse(isExpiryPolicyUpdateArmed);
                    assertCompileProbeDown();
                }
                drainViewQueue();
                setCurrentMicros(NOW_1200);
                // of q, only the rows at 10:00 and 11:00 are in the range, and no bid is negative
                assertQuery("w1")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .returns("a\n2.5\n");
                assertQuery("w2")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .returns("""
                                ts\tv
                                2024-01-02T10:00:00.000000Z\t1
                                """);

                setCurrentMicros(NOW_0300);
                isExpiryPolicyUpdateArmed = true;
                execute("CREATE VIEW w3 AS (SELECT avg(q.bid) a FROM t HORIZON JOIN (SELECT * FROM q WHERE bid > (SELECT bid FROM q) OR bid < 0) q ON (t.sym = q.sym) RANGE FROM 0s TO 0s STEP 1s AS h)");
                Assert.assertFalse(isExpiryPolicyUpdateArmed);
                assertCompileProbeDown();
                execute("CREATE VIEW w4 AS (SELECT * FROM t WHERE ts > (SELECT ts FROM t))");
                assertCompileProbeDown();
                drainViewQueue();
                assertViewFails("w3", "scalar sub-query returned more than one row");
                assertViewFails("w4", "scalar sub-query returned more than one row");
                assertCompileProbeDown();
            } finally {
                isExpiryPolicyUpdateArmed = false;
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallelHorizonJoinEnabled);
            }
        });
    }

    @Test
    public void testViewsCreatedBeforeRangeStartRunAfterIt() throws Exception {
        // At 03:00 the range from 09:30 to "now" starts after it ends. CREATE VIEW and ALTER VIEW
        // compile the query of the view (including JIT-compiled filters) without running it for
        // anyone, so they succeed even when the range starts after it ends or a row value does not
        // parse. The query of a view fails on the range or on the value when it runs at 03:00, and
        // returns the rows of the range at 12:00, also after a restart.
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_0300);
            createRangeTables();
            execute("CREATE VIEW v1 AS (SELECT ts, v FROM base WHERE ts IN '$today + 570m..$now')");
            execute("CREATE VIEW v2 AS (SELECT ts, v FROM base WHERE ts IN '$today + 570m..$now' AND v > 0)");
            execute("CREATE VIEW v3 AS (SELECT ts, v FROM base WHERE now() IN '$today + 570m..$now')");
            final String mv1Sql = "CREATE MATERIALIZED VIEW mv1 AS (SELECT ts, count() c FROM base WHERE ts IN '$today + 570m..$now' SAMPLE BY 1h)";
            final String mv2Sql = "CREATE MATERIALIZED VIEW mv2 AS (SELECT ts, count() c FROM base WHERE ts IN '$today + 570m..$now' AND v > 0 SAMPLE BY 1h)";
            assertExceptionNoLeakCheck(mv1Sql, mv1Sql.indexOf('\''), "non-deterministic function cannot be used in materialized view: $today");
            assertExceptionNoLeakCheck(mv2Sql, mv2Sql.indexOf('\''), "non-deterministic function cannot be used in materialized view: $today");
            execute("ALTER VIEW v1 AS (SELECT ts, v FROM base WHERE ts IN '$today + 570m..$now' AND v > 0)");
            execute("CREATE VIEW v4 AS (SELECT ts, v FROM base)");
            drainViewQueue();
            for (String view : new String[]{"v1", "v2", "v3"}) {
                assertViewFails(view, RANGE_ORDER_ERROR);
            }
            // the first row holds the range in s and vc, and then a value that does not parse
            for (String[] value : new String[][]{{null, RANGE_ORDER_ERROR}, {"garbage", "Invalid date: garbage"}}) {
                if (value[0] != null) {
                    execute("UPDATE base SET s = '" + value[0] + "', vc = '" + value[0] + "'");
                    drainWalQueue();
                }
                for (String column : new String[]{"s", "vc"}) {
                    execute("ALTER VIEW v4 AS (SELECT ts, v FROM base WHERE ts IN " + column + ")");
                    drainViewQueue();
                    assertViewFails("v4", value[1]);
                }
            }

            setCurrentMicros(NOW_1200);
            for (String view : new String[]{"v1", "v2"}) {
                assertQuery(view)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .returns("""
                                ts\tv
                                2024-01-02T10:00:00.000000Z\t1
                                """);
            }
            // "now" is in the range, so the condition holds for every row
            assertQuery("v3")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns("""
                            ts\tv
                            2024-01-02T08:00:00.000000Z\t1
                            2024-01-02T10:00:00.000000Z\t1
                            """);
            engine.releaseInactive();
            engine.releaseAllWriters();

            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                drainViewQueue(restarted);
                // the query of the view runs at 12:00
                restartedContext.initNow();
                assertQuery("v1")
                        .withEngine(restarted)
                        .withContext(restartedContext)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .returns("""
                                ts\tv
                                2024-01-02T10:00:00.000000Z\t1
                                """);
                restarted.releaseInactive();
            }
        });
    }

    /**
     * Asserts that the statements before left the compile probe flag down: a query fails on the
     * range from 09:30 to "now" when it runs at 03:00.
     */
    private static void assertCompileProbeDown() throws Exception {
        Assert.assertFalse(sqlExecutionContext.isCompileProbe());
        final String sql = "SELECT count() FROM pbase WHERE ts IN '$today + 570m..$now'";
        assertExceptionNoLeakCheck(sql, sql.indexOf('\''), RANGE_ORDER_ERROR);
    }

    private static void assertExpiryPolicy(CairoEngine engine, SqlExecutionContext context, String matView, String policy) throws SqlException {
        final StringSink ddl = new StringSink();
        TestUtils.printSql(engine, context, "SHOW CREATE MATERIALIZED VIEW " + matView, ddl);
        TestUtils.assertContains(ddl, "EXPIRE ROWS WHEN " + policy);
    }

    /**
     * Asserts that the statement, which checks the query of a view, fails with the error that the
     * query raises. The position of the error is not checked: the statement reports it at the name
     * of the view or in the query, depending on where the query raises it.
     */
    private static void assertStatementFails(String sql, String error) {
        try {
            execute(sql);
            Assert.fail("the statement should fail: " + sql);
        } catch (CairoException | SqlException e) {
            TestUtils.assertEquals(sql, error, e.getFlyweightMessage());
        }
    }

    /**
     * Asserts that the query of the view fails when it runs. The query of the view is not part of
     * the text of the statement that reads the view, so the position of the error is not checked.
     */
    private static void assertViewFails(String view, String error) {
        final String sql = "SELECT * FROM " + view;
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            TestUtils.drainCursor(cursor);
            Assert.fail("the query should fail: " + sql);
        } catch (CairoException | SqlException e) {
            TestUtils.assertEquals(sql, error, e.getFlyweightMessage());
        }
    }

    /**
     * Creates the tables of the views that SQL checks before the range from 09:30 to "now" starts,
     * with rows on 2024-01-02: WAL table base, with the range in its string columns, tables t and q
     * for the joins, and WAL table pbase for a row-expiry policy with a window function.
     */
    private static void createRangeTables() throws SqlException {
        execute("CREATE TABLE base (ts TIMESTAMP, v INT, s STRING, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO base VALUES
                ('2024-01-02T08:00:00.000000Z', 1, '$today + 570m..$now', '$today + 570m..$now'),
                ('2024-01-02T10:00:00.000000Z', 1, '$today + 570m..$now', '$today + 570m..$now')
                """);
        execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO t VALUES ('2024-01-02T10:00:00.000000Z', 'A', 1), ('2024-01-02T11:00:00.000000Z', 'A', 1)");
        execute("CREATE TABLE q (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO q VALUES
                ('2024-01-02T08:00:00.000000Z', 'A', 1.0),
                ('2024-01-02T10:00:00.000000Z', 'A', 2.0),
                ('2024-01-02T11:00:00.000000Z', 'A', 3.0)
                """);
        execute("CREATE TABLE pbase (ts TIMESTAMP, k SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO pbase VALUES ('2024-01-02T08:00:00.000000Z', 'a', 1), ('2024-01-02T10:00:00.000000Z', 'a', 2)");
        drainWalQueue();
    }

    /**
     * Writes the definition of the materialized view with another query, as an older build that
     * accepted the query stored it.
     */
    private static void writeMatViewSql(String name, String sql) {
        final TableToken token = engine.verifyTableName(name);
        final MatViewDefinition definition = engine.getDependentViewGraph().getViewDefinition(token);
        Assert.assertNotNull(definition);
        definition.setMatViewSqlForTesting(sql);
        try (
                BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode());
                Path path = new Path()
        ) {
            writer.of(path.of(configuration.getDbRoot()).concat(token).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).$());
            MatViewDefinition.append(definition, writer);
        }
    }

    /**
     * Writes the definition of the view with another query, as an older build that accepted the
     * query stored it.
     */
    private static void writeViewSql(String name, String sql) {
        final TableToken token = engine.verifyTableName(name);
        final ViewDefinition current = engine.getViewGraph().getViewDefinition(token);
        Assert.assertNotNull(current);
        final ViewDefinition definition = new ViewDefinition();
        definition.init(token, sql, current.getDependencies(), current.getFormatVersion(), current.getSeqTxn(), false);
        try (
                BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode());
                Path path = new Path()
        ) {
            writer.of(path.of(configuration.getDbRoot()).concat(token.getDirName()).concat(ViewDefinition.VIEW_DEFINITION_FILE_NAME).$());
            ViewDefinition.append(definition, writer);
        }
    }

    /**
     * Asserts that SQL rejects a view and a materialized view with each rejected literal as it
     * creates them, at the literal, and that definitions that an older build stored with each
     * stored literal load: the database starts with them, a refresh runs the literal as a null
     * value and keeps the materialized view valid, and a query of the view fails on it. Before the
     * restart, the views hold the well-formed literal, which selects one row of the base table: the
     * expected row of the view, which is the only row of the materialized view at the "now" of a
     * refresh. The clock is 03:00 on 2024-01-02.
     *
     * @param rows the rows of the base table, (ts, v) with v = 1
     */
    private void assertLiteralFailsCreateAndActsAsNullInRefresh(
            String rows,
            String[] rejectedLiterals,
            String wellFormedLiteral,
            String expectedViewRow,
            String[] storedLiterals,
            String error
    ) throws Exception {
        assertLiteralFailsCreateAndActsAsNullInRefresh(
                rows,
                rejectedLiterals,
                new int[rejectedLiterals.length],
                wellFormedLiteral,
                expectedViewRow,
                storedLiterals,
                error
        );
    }

    private void assertLiteralFailsCreateAndActsAsNullInRefresh(
            String rows,
            String[] rejectedLiterals,
            int[] rejectedOffsets,
            String wellFormedLiteral,
            String expectedViewRow,
            String[] storedLiterals,
            String error
    ) throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES " + rows);
            drainWalQueue();
            // ? stands for the literal
            final String viewSql = "SELECT ts, v FROM base WHERE ts IN '?'";
            final String matViewSql = "SELECT ts, count() c FROM base WHERE ts IN '?' SAMPLE BY 1h";
            for (int i = 0; i < rejectedLiterals.length; i++) {
                final String literal = rejectedLiterals[i];
                final int offset = rejectedOffsets[i];
                for (String sql : new String[]{
                        "CREATE VIEW v AS (" + viewSql + ")",
                        "CREATE MATERIALIZED VIEW mv AS (" + matViewSql + ")"
                }) {
                    final String create = sql.replace("?", literal);
                    assertExceptionNoLeakCheck(create, create.indexOf('\'') + offset, error);
                }
                final String createWithExpiry =
                        "CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN '" + literal + "'";
                assertExceptionNoLeakCheck(createWithExpiry, createWithExpiry.indexOf("mv"), error);
            }

            // A well-formed date-variable literal is accepted in a view, and rejected as
            // non-deterministic in a materialized view.
            final String wellFormedMv = "CREATE MATERIALIZED VIEW mv_wf AS (" + matViewSql.replace("?", wellFormedLiteral) + ")";
            final String wellFormedVar = DateExpressionEvaluator.firstDateVariableName(
                    wellFormedLiteral, 0, wellFormedLiteral.length()
            );
            assertExceptionNoLeakCheck(
                    wellFormedMv,
                    wellFormedMv.indexOf('\''),
                    "non-deterministic function cannot be used in materialized view: " + wellFormedVar
            );
            Assert.assertNull(engine.getTableTokenIfExists("mv_wf"));

            // Create valid views (and static materialized views whose SQL we rewrite below to
            // simulate legacy stored definitions from an older build).
            for (int i = 0; i < storedLiterals.length; i++) {
                execute("CREATE VIEW v" + i + " AS (" + viewSql.replace("?", wellFormedLiteral) + ")");
                execute("CREATE MATERIALIZED VIEW mv" + i + " AS (SELECT ts, count() c FROM base SAMPLE BY 1h)");
            }
            drainWalAndMatViewQueues();
            drainViewQueue();
            for (int i = 0; i < storedLiterals.length; i++) {
                assertQuery("v" + i)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .returns("ts\tv\n" + expectedViewRow + "\n");
            }

            // the definitions that an older build stored
            for (int i = 0; i < storedLiterals.length; i++) {
                writeViewSql("v" + i, viewSql.replace("?", storedLiterals[i]));
                writeMatViewSql("mv" + i, matViewSql.replace("?", storedLiterals[i]));
            }
            engine.releaseInactive();
            engine.releaseAllWriters();

            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                drainWalAndMatViewQueues(restarted);
                drainViewQueue(restarted);
                final StringBuilder statuses = new StringBuilder("view_name\tview_status\n");
                for (int i = 0; i < storedLiterals.length; i++) {
                    restarted.execute("REFRESH MATERIALIZED VIEW mv" + i + " FULL", restartedContext);
                    statuses.append("mv").append(i).append("\tinvalid\n");
                }
                drainWalAndMatViewQueues(restarted);
                assertQuery("SELECT view_name, view_status FROM materialized_views() ORDER BY view_name")
                        .withEngine(restarted)
                        .withContext(restartedContext)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(statuses);
                for (int i = 0; i < storedLiterals.length; i++) {
                    try (RecordCursorFactory ignore = restarted.select("SELECT * FROM v" + i, restartedContext)) {
                        Assert.fail("compiled: v" + i);
                    } catch (SqlException e) {
                        TestUtils.assertEquals("v" + i, error, e.getFlyweightMessage());
                    }
                }
                restarted.releaseInactive();
            }
        });
    }
}

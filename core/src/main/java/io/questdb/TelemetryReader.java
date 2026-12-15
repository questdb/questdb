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

package io.questdb;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.StringSink;
import io.questdb.tasks.TelemetryTask;
import io.questdb.tasks.TelemetryWalTask;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Reads the local telemetry tables for the telemetry sender. Each read closes its cursor before
 * returning, so no table reader stays open across a network call.
 */
public class TelemetryReader implements QuietCloseable {
    private static final String INSTANCE_SQL = "SELECT id, enabled, version, os, package, instance_name, instance_type, instance_desc FROM "
            + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME
            + " LIMIT -1";
    static final int MAX_USAGE_ROWS = 10_000;
    private static Log LOG = LogFactory.getLog(TelemetryReader.class);
    private final BindVariableServiceImpl bindVariableService;
    private final NetworkSqlExecutionCircuitBreaker circuitBreaker;
    private final CairoEngine engine;
    private final SqlExecutionContextImpl executionContext;
    private final String usageSql;
    private RecordCursor activeCursor;
    private RecordCursorFactory instanceFactory;
    private RecordCursorFactory usageFactory;

    public TelemetryReader(@NotNull CairoEngine engine, long queryTimeoutMillis) {
        this(engine, queryTimeoutMillis, null);
    }

    @TestOnly
    public TelemetryReader(
            @NotNull CairoEngine engine,
            long queryTimeoutMillis,
            @Nullable MillisecondClock circuitBreakerClock
    ) {
        this.engine = engine;
        final CairoConfiguration configuration = engine.getConfiguration();
        this.usageSql = buildUsageSql(configuration.getSystemTableNamePrefix());
        this.bindVariableService = new BindVariableServiceImpl(configuration);
        final SqlExecutionCircuitBreakerConfiguration baseConfiguration = configuration.getCircuitBreakerConfiguration();
        final MillisecondClock clock = circuitBreakerClock != null ? circuitBreakerClock : baseConfiguration.getClock();
        // fd -1 has no connection to probe, so only the clock, the timeout and the throttle matter
        this.circuitBreaker = new NetworkSqlExecutionCircuitBreaker(engine, new DefaultSqlExecutionCircuitBreakerConfiguration() {
            @Override
            public int getCircuitBreakerThrottle() {
                return baseConfiguration.getCircuitBreakerThrottle();
            }

            @Override
            public @NotNull MillisecondClock getClock() {
                return clock;
            }

            @Override
            public long getQueryTimeout() {
                return queryTimeoutMillis;
            }
        }).of(-1);
        // single-threaded: the sender runs on its own worker and must not use the shared query pool
        this.executionContext = new SqlExecutionContextImpl(engine, 0) {
            // keeps Enterprise view auditing from wrapping the compiled factory
            @Override
            public boolean isBackgroundJob() {
                return true;
            }

            @Override
            public boolean shouldLogSql() {
                return false;
            }

            @Override
            public void storeTelemetry(short event, short origin) {
                // reading telemetry must not write telemetry rows
            }
        };
        this.executionContext.with(
                configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                bindVariableService,
                null,
                -1,
                circuitBreaker
        );
    }

    @Override
    public void close() {
        final RecordCursor cursor = activeCursor;
        activeCursor = null;
        final RecordCursorFactory instance = instanceFactory;
        instanceFactory = null;
        final RecordCursorFactory usage = usageFactory;
        usageFactory = null;
        Throwable failure = Misc.freeBestEffort(null, cursor);
        failure = Misc.freeBestEffort(failure, instance);
        failure = Misc.freeBestEffort(failure, usage);
        failure = Misc.freeBestEffort(failure, circuitBreaker);
        failure = Misc.freeBestEffort(failure, executionContext);
        CairoException.rethrowCleanupFailure(failure);
    }

    public void closeCursors() {
        final RecordCursor cursor = activeCursor;
        activeCursor = null;
        Misc.free(cursor);
    }

    @TestOnly
    public SqlExecutionContext getExecutionContext() {
        return executionContext;
    }

    /**
     * Reads the latest telemetry_config row into {@code out}. Returns EMPTY, with {@code out}
     * cleared, when the table has no rows or the latest row has a null id.
     */
    public ReadStatus readInstanceConfig(@NotNull InstanceRow out) {
        out.clear();
        if (engine.isClosing()) {
            return ReadStatus.CLOSING;
        }
        try {
            circuitBreaker.resetTimer();
            executionContext.initNow();
            if (instanceFactory == null) {
                final RecordCursorFactory factory = compile(INSTANCE_SQL);
                if (!hasExpectedInstanceSchema(factory.getMetadata())) {
                    Misc.free(factory);
                    LOG.debug().$("unexpected telemetry_config schema").$();
                    return ReadStatus.TABLE_UNAVAILABLE;
                }
                instanceFactory = factory;
            }
            final RecordCursor cursor = openCursor(instanceFactory);
            if (!cursor.hasNext()) {
                return ReadStatus.EMPTY;
            }
            final Record record = cursor.getRecord();
            final Long256 id = record.getLong256A(0);
            if (Long256Impl.isNull(id.getLong0(), id.getLong1(), id.getLong2(), id.getLong3())) {
                return ReadStatus.EMPTY;
            }
            out.id.copyFrom(id);
            out.isEnabled = record.getBool(1);
            out.hasVersion = copyNullable(out.version, readSymbol(cursor, record, 2));
            out.hasOs = copyNullable(out.os, readSymbol(cursor, record, 3));
            out.hasPackageName = copyNullable(out.packageName, readSymbol(cursor, record, 4));
            out.hasInstanceName = copyNullable(out.instanceName, readSymbol(cursor, record, 5));
            out.hasInstanceType = copyNullable(out.instanceType, readSymbol(cursor, record, 6));
            out.hasInstanceDesc = copyNullable(out.instanceDesc, readSymbol(cursor, record, 7));
            return ReadStatus.OK;
        } catch (TableReferenceOutOfDateException e) {
            out.clear();
            return onTableGone(e.getFlyweightMessage(), true);
        } catch (SqlException e) {
            out.clear();
            return onTableGone(e.getFlyweightMessage(), true);
        } catch (CairoException e) {
            out.clear();
            return onCairoException(e, true);
        } finally {
            closeCursors();
        }
    }

    /**
     * Streams the usage rows with {@code fromMicros <= created < toMicros} into {@code sink}, in
     * ascending source time. Read one extra raw row so the sink can detect a cut hour.
     * Pass {@code Long.MIN_VALUE} or {@code Long.MIN_VALUE + 1} for {@code fromMicros} when
     * no lower bound is known. Returns OK when at least one row reached the sink, even if
     * the sink stopped the scan early.
     */
    public ReadStatus readUsageRows(long fromMicros, long toMicros, @NotNull UsageRowSink sink) {
        return readUsageRows(fromMicros, toMicros, MAX_USAGE_ROWS + 1, sink);
    }

    // A negative limit selects the newest raw rows of one oversized hour.
    ReadStatus readUsageRows(long fromMicros, long toMicros, int rawLimit, @NotNull UsageRowSink sink) {
        if (engine.isClosing()) {
            return ReadStatus.CLOSING;
        }
        // LONG_NULL as a bind value would match no rows at all
        final long boundFrom = fromMicros == Numbers.LONG_NULL ? Long.MIN_VALUE + 1 : fromMicros;
        if (toMicros == Numbers.LONG_NULL || boundFrom >= toMicros) {
            return ReadStatus.EMPTY;
        }
        try {
            circuitBreaker.resetTimer();
            executionContext.initNow();
            bindVariableService.setTimestamp(0, boundFrom);
            bindVariableService.setTimestamp(1, toMicros);
            bindVariableService.setLong(2, rawLimit);
            if (usageFactory == null) {
                final RecordCursorFactory factory = compile(usageSql);
                if (!hasExpectedUsageSchema(factory.getMetadata())) {
                    Misc.free(factory);
                    LOG.debug().$("unexpected telemetry usage schema").$();
                    return ReadStatus.TABLE_UNAVAILABLE;
                }
                usageFactory = factory;
            }
            final RecordCursor cursor = openCursor(usageFactory);
            final Record record = cursor.getRecord();
            boolean hasRows = false;
            while (cursor.hasNext()) {
                hasRows = true;
                if (!sink.onRow(record.getLong(0), record.getShort(1), record.getShort(2))) {
                    return ReadStatus.OK;
                }
                // stop before fetching more rows; the circuit breaker checks only every few rows
                if (engine.isClosing()) {
                    return ReadStatus.CLOSING;
                }
            }
            return hasRows ? ReadStatus.OK : ReadStatus.EMPTY;
        } catch (TableReferenceOutOfDateException e) {
            return onTableGone(e.getFlyweightMessage(), false);
        } catch (SqlException e) {
            return onTableGone(e.getFlyweightMessage(), false);
        } catch (CairoException e) {
            return onCairoException(e, false);
        } finally {
            closeCursors();
        }
    }

    private static String buildUsageSql(CharSequence systemTableNamePrefix) {
        final String walTable = "\"" + systemTableNamePrefix + TelemetryWalTask.TABLE_NAME + "\"";
        // Bound raw input before sorting it with WAL, for both the lookahead and the single-hour reread.
        return """
                SELECT * FROM (
                    SELECT created::long, 1000::short, case when v > 32_767 or v < 0 then 32_767::short else v::short end FROM (
                        SELECT created, ceil(sum(rowCount) / 1000.0) AS v FROM %1$s WHERE created >= $1 AND created < $2 AND rowCount > 0 SAMPLE BY 1h ALIGN TO CALENDAR
                    )
                    UNION ALL
                    SELECT created::long, 2000::short, case when v > 32_767 or v < 0 then 32_767::short else v::short end FROM (
                        SELECT created, count() AS v FROM %1$s WHERE created >= $1 AND created < $2 AND rowCount > 0 SAMPLE BY 1h ALIGN TO CALENDAR
                    )
                    UNION ALL
                    SELECT created::long, 3000::short, case when v > 32_767 or v < 0 then 32_767::short else v::short end FROM (
                        SELECT created, max(latency) / 1000.0 AS v FROM %1$s WHERE created >= $1 AND created < $2 AND rowCount > 0 SAMPLE BY 1h ALIGN TO CALENDAR
                    )
                    UNION ALL
                    SELECT created::long, event, origin FROM (
                        SELECT created, event, origin FROM %2$s WHERE created >= $1 AND created < $2 ORDER BY created ASC LIMIT $3
                    )
                ) ORDER BY 1 ASC
                """.formatted(walTable, TelemetryTask.TABLE_NAME);
    }

    private static boolean copyNullable(StringSink sink, @Nullable CharSequence value) {
        sink.clear();
        if (value == null) {
            return false;
        }
        sink.put(value);
        return true;
    }

    // the SELECT list fixes the column count; a table can still change the column types
    private static boolean hasExpectedInstanceSchema(RecordMetadata metadata) {
        if (ColumnType.tagOf(metadata.getColumnType(0)) != ColumnType.LONG256
                || ColumnType.tagOf(metadata.getColumnType(1)) != ColumnType.BOOLEAN) {
            return false;
        }
        for (int i = 2; i < 8; i++) {
            if (ColumnType.tagOf(metadata.getColumnType(i)) != ColumnType.SYMBOL) {
                return false;
            }
        }
        return true;
    }

    // created::long is always LONG; the UNION ALL widens code and value when the telemetry columns are wider
    private static boolean hasExpectedUsageSchema(RecordMetadata metadata) {
        return ColumnType.tagOf(metadata.getColumnType(1)) == ColumnType.SHORT
                && ColumnType.tagOf(metadata.getColumnType(2)) == ColumnType.SHORT;
    }

    // record.getSymA() allocates a symbol table view per cursor open; the key lookup does not
    private static @Nullable CharSequence readSymbol(RecordCursor cursor, Record record, int columnIndex) {
        final SymbolTable symbolTable = cursor.getSymbolTable(columnIndex);
        if (symbolTable != null && symbolTable.supportsKeyValueAccess()) {
            final int key = record.getInt(columnIndex);
            return key == SymbolTable.VALUE_IS_NULL ? null : symbolTable.valueOf(key);
        }
        return record.getSymA(columnIndex);
    }

    private RecordCursorFactory compile(CharSequence sql) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return compiler.compile(sql, executionContext).getRecordCursorFactory();
        }
    }

    // Closes the cursor before its factory. With a primary failure, cleanup failures attach to it.
    private void freeFactory(boolean isInstanceQuery, @Nullable Throwable primary) {
        final RecordCursor cursor = activeCursor;
        activeCursor = null;
        final RecordCursorFactory factory;
        if (isInstanceQuery) {
            factory = instanceFactory;
            instanceFactory = null;
        } else {
            factory = usageFactory;
            usageFactory = null;
        }
        Throwable failure = Misc.freeBestEffort(primary, cursor);
        failure = Misc.freeBestEffort(failure, factory);
        if (primary == null) {
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    private ReadStatus onCairoException(CairoException e, boolean isInstanceQuery) {
        final String query = isInstanceQuery ? "instance" : "usage";
        if (e.isInterruption()) {
            // closing never reverts, and nothing else holds this breaker to cancel it
            if (engine.isClosing()) {
                LOG.debug().$("telemetry query cancelled [query=").$(query).I$();
                return ReadStatus.CLOSING;
            }
            LOG.debug().$("telemetry query timed out [query=").$(query).I$();
            return ReadStatus.TIMED_OUT;
        }
        if (e instanceof EntryLockedException || e instanceof EntryUnavailableException) {
            // the table is busy for now; keep the compiled factory
            final CharSequence message = e.getFlyweightMessage();
            LOG.debug().$("telemetry table busy [query=").$(query).$(", msg=").$safe(message).I$();
            return ReadStatus.TABLE_UNAVAILABLE;
        }
        if (e.isTableDoesNotExist() || e.isTableDropped() || e.isTableSuspended()) {
            return onTableGone(e.getFlyweightMessage(), isInstanceQuery);
        }
        if (e.isCritical()) {
            freeFactory(isInstanceQuery, e);
        }
        throw e;
    }

    private ReadStatus onTableGone(CharSequence message, boolean isInstanceQuery) {
        freeFactory(isInstanceQuery, null);
        final String query = isInstanceQuery ? "instance" : "usage";
        LOG.debug().$("telemetry table unavailable [query=").$(query).$(", msg=").$safe(message).I$();
        return ReadStatus.TABLE_UNAVAILABLE;
    }

    private RecordCursor openCursor(RecordCursorFactory factory) throws SqlException {
        // QueryProgress registers every open in the query registry and logs failures at ERROR
        final RecordCursorFactory base = factory instanceof QueryProgress progress ? progress.getBaseFactory() : factory;
        return activeCursor = base.getCursor(executionContext);
    }

    /**
     * Reusable holder for the latest telemetry_config row. Nullable symbol columns keep null
     * distinct from the empty string.
     */
    public static final class InstanceRow implements Mutable {
        public final Long256Impl id = new Long256Impl();
        private final StringSink instanceDesc = new StringSink();
        private final StringSink instanceName = new StringSink();
        private final StringSink instanceType = new StringSink();
        private final StringSink os = new StringSink();
        private final StringSink packageName = new StringSink();
        private final StringSink version = new StringSink();
        public boolean isEnabled;
        private boolean hasInstanceDesc;
        private boolean hasInstanceName;
        private boolean hasInstanceType;
        private boolean hasOs;
        private boolean hasPackageName;
        private boolean hasVersion;

        public InstanceRow() {
            clear();
        }

        @Override
        public void clear() {
            id.copyFrom(Long256Impl.NULL_LONG256);
            isEnabled = false;
            hasVersion = copyNullable(version, null);
            hasOs = copyNullable(os, null);
            hasPackageName = copyNullable(packageName, null);
            hasInstanceName = copyNullable(instanceName, null);
            hasInstanceType = copyNullable(instanceType, null);
            hasInstanceDesc = copyNullable(instanceDesc, null);
        }

        public void copyFrom(@NotNull InstanceRow src) {
            if (this == src) {
                return;
            }
            id.copyFrom(src.id);
            isEnabled = src.isEnabled;
            hasVersion = copyNullable(version, src.getVersion());
            hasOs = copyNullable(os, src.getOs());
            hasPackageName = copyNullable(packageName, src.getPackageName());
            hasInstanceName = copyNullable(instanceName, src.getInstanceName());
            hasInstanceType = copyNullable(instanceType, src.getInstanceType());
            hasInstanceDesc = copyNullable(instanceDesc, src.getInstanceDesc());
        }

        public boolean equalsRow(@NotNull InstanceRow other) {
            return isEnabled == other.isEnabled
                    && id.equals(other.id)
                    && equalsNullable(getVersion(), other.getVersion())
                    && equalsNullable(getOs(), other.getOs())
                    && equalsNullable(getPackageName(), other.getPackageName())
                    && equalsNullable(getInstanceName(), other.getInstanceName())
                    && equalsNullable(getInstanceType(), other.getInstanceType())
                    && equalsNullable(getInstanceDesc(), other.getInstanceDesc());
        }

        public @Nullable CharSequence getInstanceDesc() {
            return hasInstanceDesc ? instanceDesc : null;
        }

        public @Nullable CharSequence getInstanceName() {
            return hasInstanceName ? instanceName : null;
        }

        public @Nullable CharSequence getInstanceType() {
            return hasInstanceType ? instanceType : null;
        }

        public @Nullable CharSequence getOs() {
            return hasOs ? os : null;
        }

        public @Nullable CharSequence getPackageName() {
            return hasPackageName ? packageName : null;
        }

        public @Nullable CharSequence getVersion() {
            return hasVersion ? version : null;
        }

        private static boolean equalsNullable(@Nullable CharSequence a, @Nullable CharSequence b) {
            return a == null ? b == null : b != null && Chars.equals(a, b);
        }
    }

    public enum ReadStatus {
        // at least one row read, or the usage sink stopped the scan early
        OK,
        // no rows, or the latest telemetry_config row has a null id
        EMPTY,
        // a table is missing, dropped, suspended, busy or changed; the caller skips the cycle
        TABLE_UNAVAILABLE,
        // the query timed out; the caller fails the cycle with backoff
        TIMED_OUT,
        // the engine is shutting down or the query was cancelled
        CLOSING
    }

    @FunctionalInterface
    public interface UsageRowSink {
        /**
         * Receives each usage row in ascending source time.
         *
         * @return true to continue, false to stop the scan
         */
        boolean onRow(long createdMicros, short code, short value);
    }
}

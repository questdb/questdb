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
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.mp.Job;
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

public final class TelemetryReader implements QuietCloseable {
    private static final String INSTANCE_SQL = "SELECT id, enabled, version, os, package, instance_name, instance_type, instance_desc FROM "
            + TelemetryConfigLogger.TELEMETRY_CONFIG_TABLE_NAME
            + " LIMIT -1";

    private final BindVariableServiceImpl bindVariableService;
    private final NetworkSqlExecutionCircuitBreaker circuitBreaker;
    private final CairoEngine engine;
    private final SqlExecutionContextImpl executionContext;
    private final String usageSql;
    private RecordCursor activeCursor;
    private @NotNull Job.WorkerContext activeWorkerContext = Job.RUNNING_STATUS;
    private RecordCursorFactory instanceFactory;
    private RecordCursorFactory usageFactory;

    public TelemetryReader(@NotNull CairoEngine engine, long queryTimeoutMillis) {
        this.engine = engine;
        final CairoConfiguration configuration = engine.getConfiguration();
        this.usageSql = buildUsageSql(configuration.getSystemTableNamePrefix());
        this.bindVariableService = new BindVariableServiceImpl(configuration);
        final SqlExecutionCircuitBreakerConfiguration baseConfiguration = configuration.getCircuitBreakerConfiguration();
        this.circuitBreaker = new NetworkSqlExecutionCircuitBreaker(engine, new DefaultSqlExecutionCircuitBreakerConfiguration() {
            @Override
            public long getCircuitBreakerConnectionCheckThrottle() {
                return 0L;
            }

            @Override
            public int getCircuitBreakerThrottle() {
                return baseConfiguration.getCircuitBreakerThrottle();
            }

            @Override
            public @NotNull MillisecondClock getClock() {
                return baseConfiguration.getClock();
            }

            @Override
            public long getQueryTimeout() {
                return queryTimeoutMillis;
            }
        }) {
            @Override
            protected boolean testConnection(long fd) {
                return activeWorkerContext.isTerminating();
            }
        }.of(-1);
        this.executionContext = new SqlExecutionContextImpl(engine, 0) {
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

    public static String buildUsageSql(CharSequence systemTableNamePrefix) {
        final String walTable = "\"" + systemTableNamePrefix + TelemetryWalTask.TABLE_NAME + "\"";
        // Put the SAMPLE BY subquery on the left of CROSS JOIN so long_sequence(3) rewinds in memory
        // instead of re-scanning the WAL telemetry table three times per cycle.
        // The collector takes lastUpdated from the last row, which may be a WAL summary rather than a raw event.
        return """
                SELECT * FROM (
                    SELECT created::long, (x * 1000)::short, case x when 1 then rowsK when 2 then requests else latencyMax end FROM (
                        (
                            SELECT
                                created,
                                case when r > 32_767 or r < 0 then 32_767::short else r::short end AS rowsK,
                                case when c > 32_767 or c < 0 then 32_767::short else c::short end AS requests,
                                case when l > 32_767 then 32_767::short when l < 0 then 0::short else l::short end AS latencyMax
                            FROM (
                                SELECT created, ceil(sum(rowCount) / 1000.0) AS r, count() AS c, max(latency) / 1000.0 AS l
                                FROM %1$s WHERE created >= $1 AND created < $2 AND rowCount > 0 SAMPLE BY 1h ALIGN TO CALENDAR
                            )
                        ) CROSS JOIN long_sequence(3)
                    )
                    UNION ALL
                    SELECT created::long, event, origin FROM (
                        SELECT created, event, origin FROM %2$s WHERE created >= $1 AND created < $2 LIMIT -10_000
                    )
                ) ORDER BY 1 ASC
                """.formatted(walTable, TelemetryTask.TABLE_NAME);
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

    public ReadStatus readInstanceConfig(@NotNull InstanceRow out, @NotNull Job.WorkerContext workerContext) {
        out.clear();
        if (workerContext.isTerminating() || engine.isClosing()) {
            return ReadStatus.CLOSING;
        }
        activeWorkerContext = workerContext;
        try {
            circuitBreaker.resetTimer();
            executionContext.initNow();
            if (instanceFactory == null) {
                final RecordCursorFactory factory = compile(INSTANCE_SQL);
                try {
                    if (!hasExpectedInstanceSchema(factory.getMetadata())) {
                        Misc.free(factory);
                        return ReadStatus.TABLE_UNAVAILABLE;
                    }
                    instanceFactory = factory;
                } catch (Throwable th) {
                    Misc.free(factory, th);
                    throw th;
                }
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
            out.hasVersion = copyNullable(out.version, record.getSymA(2));
            out.hasOs = copyNullable(out.os, record.getSymA(3));
            out.hasPackageName = copyNullable(out.packageName, record.getSymA(4));
            out.hasInstanceName = copyNullable(out.instanceName, record.getSymA(5));
            out.hasInstanceType = copyNullable(out.instanceType, record.getSymA(6));
            out.hasInstanceDesc = copyNullable(out.instanceDesc, record.getSymA(7));
            return ReadStatus.OK;
        } catch (TableReferenceOutOfDateException | SqlException e) {
            out.clear();
            return onTableGone(true);
        } catch (CairoException e) {
            out.clear();
            return onCairoException(e, true, workerContext);
        } finally {
            activeWorkerContext = Job.RUNNING_STATUS;
            circuitBreaker.unsetTimer();
            closeCursors();
        }
    }

    public ReadStatus readUsageRows(
            long fromMicros,
            long toMicros,
            @NotNull UsageRowSink sink,
            @NotNull Job.WorkerContext workerContext
    ) {
        if (workerContext.isTerminating() || engine.isClosing()) {
            return ReadStatus.CLOSING;
        }
        final long boundFrom = fromMicros == Numbers.LONG_NULL ? Long.MIN_VALUE + 1L : fromMicros;
        if (toMicros == Numbers.LONG_NULL || boundFrom >= toMicros) {
            return ReadStatus.EMPTY;
        }
        activeWorkerContext = workerContext;
        try {
            circuitBreaker.resetTimer();
            executionContext.initNow();
            bindVariableService.setTimestamp(0, boundFrom);
            bindVariableService.setTimestamp(1, toMicros);
            if (usageFactory == null) {
                final RecordCursorFactory factory = compile(usageSql);
                try {
                    if (!hasExpectedUsageSchema(factory.getMetadata())) {
                        Misc.free(factory);
                        return ReadStatus.TABLE_UNAVAILABLE;
                    }
                    usageFactory = factory;
                } catch (Throwable th) {
                    Misc.free(factory, th);
                    throw th;
                }
            }
            final RecordCursor cursor = openCursor(usageFactory);
            final Record record = cursor.getRecord();
            boolean hasRows = false;
            while (cursor.hasNext()) {
                hasRows = true;
                if (!sink.onRow(record.getLong(0), record.getShort(1), record.getShort(2))) {
                    return ReadStatus.OK;
                }
                if (workerContext.isTerminating() || engine.isClosing()) {
                    return ReadStatus.CLOSING;
                }
            }
            return hasRows ? ReadStatus.OK : ReadStatus.EMPTY;
        } catch (TableReferenceOutOfDateException | SqlException e) {
            return onTableGone(false);
        } catch (CairoException e) {
            return onCairoException(e, false, workerContext);
        } finally {
            activeWorkerContext = Job.RUNNING_STATUS;
            circuitBreaker.unsetTimer();
            closeCursors();
        }
    }

    private static boolean copyNullable(StringSink sink, @Nullable CharSequence value) {
        sink.clear();
        if (value == null) {
            return false;
        }
        sink.put(value);
        return true;
    }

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

    private static boolean hasExpectedUsageSchema(RecordMetadata metadata) {
        return ColumnType.tagOf(metadata.getColumnType(1)) == ColumnType.SHORT
                && ColumnType.tagOf(metadata.getColumnType(2)) == ColumnType.SHORT;
    }

    private void closeCursors() {
        final RecordCursor cursor = activeCursor;
        activeCursor = null;
        Misc.free(cursor);
    }

    private RecordCursorFactory compile(CharSequence sql) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return compiler.compile(sql, executionContext).getRecordCursorFactory();
        }
    }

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

    private ReadStatus onCairoException(CairoException e, boolean isInstanceQuery, Job.WorkerContext workerContext) {
        if (e.isInterruption()) {
            if (workerContext.isTerminating() || engine.isClosing()) {
                return ReadStatus.CLOSING;
            }
            return ReadStatus.TIMED_OUT;
        }
        if (e instanceof EntryLockedException || e instanceof EntryUnavailableException) {
            return ReadStatus.TABLE_UNAVAILABLE;
        }
        if (e.isTableDoesNotExist() || e.isTableDropped() || e.isTableSuspended()) {
            return onTableGone(isInstanceQuery);
        }
        if (e.isCritical()) {
            freeFactory(isInstanceQuery, e);
        }
        throw e;
    }

    private ReadStatus onTableGone(boolean isInstanceQuery) {
        freeFactory(isInstanceQuery, null);
        return ReadStatus.TABLE_UNAVAILABLE;
    }

    private RecordCursor openCursor(RecordCursorFactory factory) throws SqlException {
        // Unwrap QueryProgress so background telemetry queries do not appear in query_activity() / QueryRegistry.
        final RecordCursorFactory base = factory instanceof QueryProgress progress ? progress.getBaseFactory() : factory;
        return activeCursor = base.getCursor(executionContext);
    }

    public enum ReadStatus {
        OK,
        EMPTY,
        TABLE_UNAVAILABLE,
        TIMED_OUT,
        CLOSING
    }

    @FunctionalInterface
    public interface UsageRowSink {
        boolean onRow(long createdMicros, short code, short value);
    }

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
                    && Chars.equalsNullable(getVersion(), other.getVersion())
                    && Chars.equalsNullable(getOs(), other.getOs())
                    && Chars.equalsNullable(getPackageName(), other.getPackageName())
                    && Chars.equalsNullable(getInstanceName(), other.getInstanceName())
                    && Chars.equalsNullable(getInstanceType(), other.getInstanceType())
                    && Chars.equalsNullable(getInstanceDesc(), other.getInstanceDesc());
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
    }
}

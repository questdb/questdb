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

package io.questdb.griffin.batch;

import io.questdb.MessageBus;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.pool.ResourcePoolSupervisor;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.griffin.ExecutionState;
import io.questdb.griffin.ExpiryReadPolicy;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryFutureUpdateListener;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionResources;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.model.RuntimeIntervalModelBuilder;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.TaskWaitRegistration;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimal64;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Rnd;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The context an execution of a batch plan runs under while a consumer holds its cursor or its frames: the consumer's
 * context, which every call reaches, with the memory tracker and the circuit breaker of the query whose cursor the
 * execution serves in place of the consumer's, see {@link #getMemoryTracker()} and {@link #getCircuitBreaker()}, to
 * whose cancellation it binds the waits of the execution, see {@link #bindTaskWait}. The context of a connection
 * serves each cursor it opens in turn: the query registry puts the tracker and the cancellation of a cursor's query on
 * it as the cursor opens, and a cursor that opens later replaces them there while the first is still open. So every
 * part of the execution, on the consumer or on a driver, and the legacy code it calls, read them here, at its open and
 * at every later one, a rewind, the resume of an open that waited and the replay of a copy included: the execution
 * charges its own query's tracker, registers its consumers with that query's budget, and stops at that query's
 * cancellation and timeout alone. Nested SQL uses the same query budget and protocol owner as the cursor. The context
 * offers the execution the workers its plan runs on, not those of the consumer's context, see
 * {@link #getSharedQueryWorkerCount()}.
 */
public final class CursorContext implements SqlExecutionContext {
    private final @Nullable PlanAnalysis analysis;
    private final int workerLimit;
    private @Nullable PlanAnalysis metrics;
    // binds a breaker to the query of each cursor the execution opens for, and keeps it across the execution's opens
    private SqlExecutionCircuitBreakerWrapper breakerBinding;
    // the breaker of the query: the binding's own copy of the consumer's, or the consumer's when it is thread-safe
    private SqlExecutionCircuitBreaker circuitBreaker;
    private SqlExecutionContext consumer;
    private @Nullable ExecutionMemory executionMemory;
    private @Nullable SqlExecutionResources executionResources;
    private @Nullable MemoryTracker inheritedQueryMemoryTracker;
    // whether a part of the execution read the random sequence of the consumer since the cursor opened, and where the
    // sequence stood then, see #rewindRandom
    private volatile boolean isRandomRead;
    private boolean isRewinding;
    private QueryEngine queryEngine = QueryEngine.BATCH;
    private long queryRegistryOwnerId = -1;
    private long randomSeed0;
    private long randomSeed1;
    // the binding's copy of a connection's breaker, which follows the timer of that breaker until the cursor closes
    private @Nullable NetworkSqlExecutionCircuitBreaker timerFollower;
    private @Nullable MemoryTracker tracker;

    /**
     * {@code workerLimit}: the workers that may help the execution. {@code analysis}: what the execution measures as
     * EXPLAIN ANALYZE runs it, or null.
     */
    CursorContext(int workerLimit, @Nullable PlanAnalysis analysis) {
        this.analysis = analysis;
        this.workerLimit = workerLimit;
    }

    @Override
    public boolean allowBareNoArgFunctionCalls() {
        return consumer.allowBareNoArgFunctionCalls();
    }

    @Override
    public boolean allowNonDeterministicFunctions() {
        return consumer.allowNonDeterministicFunctions();
    }

    @Override
    public void awaitPageFrameSequences() {
        consumer.awaitPageFrameSequences();
    }

    /**
     * Binds a wait to the cancellation of the query whose cursor the execution serves, see {@link #getCircuitBreaker()}.
     */
    @Override
    public void bindTaskWait(TaskWaitRegistration wait) {
        SqlExecutionContext.super.bindTaskWait(wait);
    }

    @Override
    public void changePageFrameSizes(int minRows, int maxRows) {
        consumer.changePageFrameSizes(minRows, maxRows);
    }

    @Override
    public void clearCancelledFlag(AtomicBoolean expected) {
        consumer.clearCancelledFlag(expected);
    }

    @Override
    public void clearCancelledFlag(AtomicBoolean expected, long expectedGeneration) {
        consumer.clearCancelledFlag(expected, expectedGeneration);
    }

    @Override
    public void clearWindowContext() {
        consumer.clearWindowContext();
    }

    /**
     * Frees the circuit breaker of the execution; the consumer's context belongs to the consumer.
     */
    @Override
    public void close() {
        breakerBinding = Misc.free(breakerBinding);
    }

    @Override
    public void configureWindowContext(VirtualRecord partitionByRecord, RecordSink partitionBySink, ColumnTypes keyTypes, boolean isOrdered, int scanDirection, int orderByDirection, int framingMode, long rowsLo, char rowsLoUnit, int rowsLoExprPos, int rowsLoKindPos, long rowsHi, char rowsHiUnit, int rowsHiExprPos, int rowsHiKindPos, int exclusionKind, int exclusionKindPos, int timestampIndex, int timestampType, boolean ignoreNulls, int nullsDescPos) throws SqlException {
        consumer.configureWindowContext(partitionByRecord, partitionBySink, keyTypes, isOrdered, scanDirection, orderByDirection, framingMode, rowsLo, rowsLoUnit, rowsLoExprPos, rowsLoKindPos, rowsHi, rowsHiUnit, rowsHiExprPos, rowsHiKindPos, exclusionKind, exclusionKindPos, timestampIndex, timestampType, ignoreNulls, nullsDescPos);
    }

    @Override
    public void configureWindowContext(boolean isPartitioned, VirtualRecord partitionByRecord, RecordSink partitionBySink, ColumnTypes keyTypes, boolean isOrdered, int scanDirection, int orderByDirection, int framingMode, long rowsLo, char rowsLoUnit, int rowsLoExprPos, int rowsLoKindPos, long rowsHi, char rowsHiUnit, int rowsHiExprPos, int rowsHiKindPos, int exclusionKind, int exclusionKindPos, int timestampIndex, int timestampType, boolean ignoreNulls, int nullsDescPos) throws SqlException {
        consumer.configureWindowContext(isPartitioned, partitionByRecord, partitionBySink, keyTypes, isOrdered, scanDirection, orderByDirection, framingMode, rowsLo, rowsLoUnit, rowsLoExprPos, rowsLoKindPos, rowsHi, rowsHiUnit, rowsHiExprPos, rowsHiKindPos, exclusionKind, exclusionKindPos, timestampIndex, timestampType, ignoreNulls, nullsDescPos);
    }

    @Override
    public void configureWindowOverEveryRow() throws SqlException {
        consumer.configureWindowOverEveryRow();
    }

    @Override
    public boolean containsSecret() {
        return consumer.containsSecret();
    }

    @Override
    public void containsSecret(boolean b) {
        consumer.containsSecret(b);
    }

    @Override
    public void copyCancelledFlagsTo(CancellationBinding circuitBreakerTarget, CancellationBinding simpleCircuitBreakerTarget) {
        consumer.copyCancelledFlagsTo(circuitBreakerTarget, simpleCircuitBreakerTarget);
    }

    /**
     * A wait the consumer's context creates, bound to the cancellation of the query whose cursor the execution serves,
     * see {@link #bindTaskWait}.
     */
    @Override
    public TaskWaitRegistration createTaskWait(TaskWaitRegistration.Source source) {
        final TaskWaitRegistration wait = consumer.createTaskWait(source);
        bindTaskWait(wait);
        return wait;
    }

    /**
     * What the execution measures as EXPLAIN ANALYZE runs it, or null.
     */
    public @Nullable PlanAnalysis getAnalysis() {
        return analysis;
    }

    /**
     * Active execution metrics collector (EXPLAIN ANALYZE or lightweight metrics collection), or null.
     */
    public @Nullable PlanAnalysis getMetrics() {
        return metrics;
    }

    @Override
    public Rnd getAsyncRandom() {
        return consumer.getAsyncRandom();
    }

    @Override
    public BindVariableService getBindVariableService() {
        return consumer.getBindVariableService();
    }

    @Override
    public CairoEngine getCairoEngine() {
        return consumer.getCairoEngine();
    }

    /**
     * The circuit breaker of the query whose cursor the execution serves: a copy of the consumer's breaker as the
     * cursor opened, bound to the query's cancellation, which a cursor of the consumer's context that opens later does
     * not rebind, and which checks the timeout of the consumer's breaker, as its protocol resets the timer, see
     * {@link NetworkSqlExecutionCircuitBreaker#followTimer}; a thread-safe breaker of the consumer as it is, see
     * {@link SqlExecutionCircuitBreakerWrapper#init(SqlExecutionCircuitBreaker)}.
     */
    @Override
    public @NotNull SqlExecutionCircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    @Override
    public boolean getCloneSymbolTables() {
        return consumer.getCloneSymbolTables();
    }

    @Override
    public Decimal128 getDecimal128() {
        return consumer.getDecimal128();
    }

    @Override
    public Decimal256 getDecimal256() {
        return consumer.getDecimal256();
    }

    @Override
    public Decimal64 getDecimal64() {
        return consumer.getDecimal64();
    }

    @Override
    public @Nullable SqlExecutionResources getExecutionResources() {
        return executionResources;
    }

    @Override
    public ExecutionState getExecutionState() {
        return consumer.getExecutionState();
    }

    @Override
    public CharSequence getExpiryMaterializingViewName() {
        return consumer.getExpiryMaterializingViewName();
    }

    @Override
    public TableToken getExpiryRawReadTable() {
        return consumer.getExpiryRawReadTable();
    }

    @Override
    public ExpiryReadPolicy getExpiryReadPolicy() {
        return consumer.getExpiryReadPolicy();
    }

    @Override
    public ExpiryReadPolicy getExpiryReadPolicy(TableToken tableToken) {
        return consumer.getExpiryReadPolicy(tableToken);
    }

    @Override
    public int getIntervalFunctionType() {
        return consumer.getIntervalFunctionType();
    }

    @Override
    public long getIntervalPlanGeneration() {
        return consumer.getIntervalPlanGeneration();
    }

    @Override
    public @Nullable MemoryTracker getInheritedQueryMemoryTracker() {
        return inheritedQueryMemoryTracker;
    }

    @Override
    public int getJitMode() {
        return consumer.getJitMode();
    }

    @Override
    public LiveViewCompileMode getLiveViewCompileMode() {
        return consumer.getLiveViewCompileMode();
    }

    @Override
    public int getLiveViewCompilePosition() {
        return consumer.getLiveViewCompilePosition();
    }

    /**
     * The tracker of the query whose cursor the execution serves, which the consumer's context held as the cursor
     * opened.
     */
    @Override
    public @Nullable MemoryTracker getMemoryTracker() {
        return tracker;
    }

    @Override
    public MessageBus getMessageBus() {
        return consumer.getMessageBus();
    }

    @Override
    public TableRecordMetadata getMetadataForWrite(TableToken tableToken) {
        return consumer.getMetadataForWrite(tableToken);
    }

    @Override
    public TableRecordMetadata getMetadataForWrite(TableToken tableToken, long desiredVersion) {
        return consumer.getMetadataForWrite(tableToken, desiredVersion);
    }

    @Override
    public long getMicrosecondTimestamp() {
        return consumer.getMicrosecondTimestamp();
    }

    @Override
    public long getNanosecondTimestamp() {
        return consumer.getNanosecondTimestamp();
    }

    @Override
    public long getNow(int timestampType) {
        return consumer.getNow(timestampType);
    }

    @Override
    public int getNowTimestampType() {
        return consumer.getNowTimestampType();
    }

    @Override
    public int getPageFrameMaxRows() {
        return consumer.getPageFrameMaxRows();
    }

    @Override
    public int getPageFrameMinRows() {
        return consumer.getPageFrameMinRows();
    }

    @Override
    public QueryEngine getQueryEngine() {
        return queryEngine;
    }

    @Override
    public QueryFutureUpdateListener getQueryFutureUpdateListener() {
        return consumer.getQueryFutureUpdateListener();
    }

    @Override
    public SqlExecutionContext getQueryRegistryOwnerContext() {
        return consumer.getQueryRegistryOwnerContext();
    }

    @Override
    public long getQueryRegistryOwnerId() {
        return queryRegistryOwnerId;
    }

    @Override
    public @Nullable CharSequence getQueryVariables() {
        return consumer.getQueryVariables();
    }

    @Override
    public @Nullable CharSequence getQueryVariablesSqlText() {
        return consumer.getQueryVariablesSqlText();
    }

    @Override
    public Rnd getRandom() {
        final Rnd random = consumer.getRandom();
        if (!isRandomRead) {
            synchronized (this) {
                if (!isRandomRead) {
                    randomSeed0 = random.getSeed0();
                    randomSeed1 = random.getSeed1();
                    isRandomRead = true;
                }
            }
        }
        return random;
    }

    @Override
    public TableReader getReader(TableToken tableToken) {
        return consumer.getReader(tableToken);
    }

    @Override
    public TableReader getReader(TableToken tableToken, long version) {
        return consumer.getReader(tableToken, version);
    }

    @Override
    public ResourcePoolSupervisor<TableReader> getReaderPoolSupervisor() {
        return consumer.getReaderPoolSupervisor();
    }

    @Override
    public long getRequestFd() {
        return consumer.getRequestFd();
    }

    @Override
    public @Nullable CharSequence getRequestVariables() {
        return consumer.getRequestVariables();
    }

    @Override
    public SecurityContext getSecurityContext() {
        return consumer.getSecurityContext();
    }

    @Override
    public @Nullable CharSequence getSessionResourceGroup() {
        return consumer.getSessionResourceGroup();
    }

    @Override
    public int getSharedQueryWorkerCount() {
        return Math.min(consumer.getSharedQueryWorkerCount(), workerLimit);
    }

    @Override
    public SqlExecutionCircuitBreaker getSimpleCircuitBreaker() {
        return consumer.getSimpleCircuitBreaker();
    }

    @Override
    public TableFunctionView getTableFunctionView() {
        return consumer.getTableFunctionView();
    }

    @Override
    public int getTableStatus(Path path, CharSequence tableName) {
        return consumer.getTableStatus(path, tableName);
    }

    @Override
    public int getTableStatus(Path path, TableToken tableName) {
        return consumer.getTableStatus(path, tableName);
    }

    @Override
    public TableToken getTableToken(CharSequence tableName) {
        return consumer.getTableToken(tableName);
    }

    @Override
    public TableToken getTableToken(CharSequence tableName, int lo, int hi) {
        return consumer.getTableToken(tableName, lo, hi);
    }

    @Override
    public TableToken getTableTokenIfExists(CharSequence tableName) {
        return consumer.getTableTokenIfExists(tableName);
    }

    @Override
    public TableToken getVisibleTableTokenIfExists(CharSequence tableName) {
        return consumer.getVisibleTableTokenIfExists(tableName);
    }

    @Override
    public WindowContext getWindowContext() {
        return consumer.getWindowContext();
    }

    @Override
    public int hasInterval() {
        return consumer.hasInterval();
    }

    @Override
    public boolean hasViewSqlGeneratedColumnNames() {
        return consumer.hasViewSqlGeneratedColumnNames();
    }

    @Override
    public void initNow() {
        consumer.initNow();
    }

    @Override
    public boolean isBackgroundJob() {
        return consumer.isBackgroundJob();
    }

    @Override
    public boolean isCacheHit() {
        return consumer.isCacheHit();
    }

    @Override
    public boolean isCoveringIndexEnabled() {
        return consumer.isCoveringIndexEnabled();
    }

    @Override
    public boolean isExpiryReadFilterEnabled() {
        return consumer.isExpiryReadFilterEnabled();
    }

    @Override
    public boolean isExpiryReadFilterEnabled(TableToken tableToken) {
        return consumer.isExpiryReadFilterEnabled(tableToken);
    }

    @Override
    public boolean isLiveViewCompile() {
        return consumer.isLiveViewCompile();
    }

    @Override
    public boolean isLiveViewCreateCompile() {
        return consumer.isLiveViewCreateCompile();
    }

    @Override
    public boolean isLiveViewDefinitionCompile() {
        return consumer.isLiveViewDefinitionCompile();
    }

    @Override
    public boolean isLiveViewRefresh() {
        return consumer.isLiveViewRefresh();
    }

    @Override
    public boolean isMatViewCompile() {
        return consumer.isMatViewCompile();
    }

    @Override
    public boolean isMatViewRefresh() {
        return consumer.isMatViewRefresh();
    }

    @Override
    public boolean isMetadataProbe() {
        return consumer.isMetadataProbe();
    }

    @Override
    public boolean isOverriddenIntrinsics(TableToken tableToken) {
        return consumer.isOverriddenIntrinsics(tableToken);
    }

    @Override
    public boolean isParallelFilterEnabled() {
        return consumer.isParallelFilterEnabled();
    }

    @Override
    public boolean isParallelGroupByEnabled() {
        return consumer.isParallelGroupByEnabled();
    }

    @Override
    public boolean isParallelHashJoinGroupByEnabled() {
        return consumer.isParallelHashJoinGroupByEnabled();
    }

    @Override
    public boolean isParallelHorizonJoinEnabled() {
        return consumer.isParallelHorizonJoinEnabled();
    }

    @Override
    public boolean isParallelReadParquetEnabled() {
        return consumer.isParallelReadParquetEnabled();
    }

    @Override
    public boolean isParallelTopKEnabled() {
        return consumer.isParallelTopKEnabled();
    }

    @Override
    public boolean isParallelWindowJoinEnabled() {
        return consumer.isParallelWindowJoinEnabled();
    }

    @Override
    public boolean isParquetRowGroupPruningEnabled() {
        return consumer.isParquetRowGroupPruningEnabled();
    }

    @Override
    public boolean isPageFrameRead() {
        return consumer.isPageFrameRead();
    }

    @Override
    public boolean isPartitionFormatChangeTolerated() {
        return consumer.isPartitionFormatChangeTolerated();
    }

    @Override
    public boolean isSessionScoped() {
        return consumer.isSessionScoped();
    }

    @Override
    public boolean isStreamGroupByEnabled() {
        return consumer.isStreamGroupByEnabled();
    }

    @Override
    public boolean isSystemClock() {
        return consumer.isSystemClock();
    }

    @Override
    public boolean isTableFunctionVisible(TableToken tableToken, TableFunctionView view) {
        return consumer.isTableFunctionVisible(tableToken, view);
    }

    @Override
    public boolean isTableFunctionVisibleAtCompile(TableToken tableToken, TableFunctionView view) {
        return consumer.isTableFunctionVisibleAtCompile(tableToken, view);
    }

    @Override
    public boolean isTableRowCountChangeTolerated() {
        return consumer.isTableRowCountChangeTolerated();
    }

    @Override
    public boolean isTimestampRequired() {
        return consumer.isTimestampRequired();
    }

    @Override
    public boolean isUninterruptible() {
        return consumer.isUninterruptible();
    }

    @Override
    public boolean isValidationOnly() {
        return consumer.isValidationOnly();
    }

    @Override
    public boolean isViewCompile() {
        return consumer.isViewCompile();
    }

    @Override
    public boolean isViewMetadataSubquery() {
        return consumer.isViewMetadataSubquery();
    }

    @Override
    public boolean isViewSqlCompile() {
        return consumer.isViewSqlCompile();
    }

    @Override
    public boolean isWalApplication() {
        return consumer.isWalApplication();
    }

    @Override
    public long nextIntervalPlanGeneration() {
        return consumer.nextIntervalPlanGeneration();
    }

    @Override
    public void overrideWhereIntervals(TableToken tableToken, RuntimeIntervalModelBuilder intervals, int timestampType) {
        consumer.overrideWhereIntervals(tableToken, intervals, timestampType);
    }

    @Override
    public RuntimeIntrinsicIntervalModel peekIntervalModel() {
        return consumer.peekIntervalModel();
    }

    @Override
    public void popHasInterval() {
        consumer.popHasInterval();
    }

    @Override
    public void popIntervalModel() {
        consumer.popIntervalModel();
    }

    @Override
    public void popTimestampRequiredFlag() {
        consumer.popTimestampRequiredFlag();
    }

    @Override
    public void popWindowContext() {
        consumer.popWindowContext();
    }

    @Override
    public void pushHasInterval(int hasInterval) {
        consumer.pushHasInterval(hasInterval);
    }

    @Override
    public void pushIntervalModel(RuntimeIntrinsicIntervalModel intervalModel) {
        consumer.pushIntervalModel(intervalModel);
    }

    @Override
    public void pushTimestampRequiredFlag(boolean flag) {
        consumer.pushTimestampRequiredFlag(flag);
    }

    @Override
    public void pushWindowContext() {
        consumer.pushWindowContext();
    }

    @Override
    public void registerPageFrameSequence(PageFrameSequence<?> frameSequence) {
        consumer.registerPageFrameSequence(frameSequence);
    }

    @Override
    public void reset() {
        consumer.reset();
    }

    @Override
    public void restoreCancelledFlag(AtomicBoolean expected, CancellationBinding circuitBreakerPrevious, CancellationBinding simpleCircuitBreakerPrevious) {
        consumer.restoreCancelledFlag(expected, circuitBreakerPrevious, simpleCircuitBreakerPrevious);
    }

    @Override
    public void restoreToDefaultPageFrameSizes() {
        consumer.restoreToDefaultPageFrameSizes();
    }

    @Override
    public void setAllowBareNoArgFunctionCalls(boolean value) {
        consumer.setAllowBareNoArgFunctionCalls(value);
    }

    @Override
    public void setAllowNonDeterministicFunction(boolean value) {
        consumer.setAllowNonDeterministicFunction(value);
    }

    @Override
    public void setCacheHit(boolean value) {
        consumer.setCacheHit(value);
    }

    @Override
    public void setCancelledFlag(AtomicBoolean cancelled) {
        consumer.setCancelledFlag(cancelled);
    }

    @Override
    public void setCancelledFlag(CancellationBinding cancelled) {
        consumer.setCancelledFlag(cancelled);
    }

    @Override
    public void setCancelledFlag(AtomicBoolean cancelled, long generation) {
        consumer.setCancelledFlag(cancelled, generation);
    }

    @Override
    public void setCloneSymbolTables(boolean cloneSymbolTables) {
        consumer.setCloneSymbolTables(cloneSymbolTables);
    }

    @Override
    public void setExecutionResources(@Nullable SqlExecutionResources resources) {
        this.executionResources = resources;
    }

    @Override
    public void setExpiryRawReadTable(TableToken tableToken) {
        consumer.setExpiryRawReadTable(tableToken);
    }

    @Override
    public void setExpiryReadFilterEnabled(boolean enabled) {
        consumer.setExpiryReadFilterEnabled(enabled);
    }

    @Override
    public void setExpiryReadPolicy(ExpiryReadPolicy policy, CharSequence materializingViewName) {
        consumer.setExpiryReadPolicy(policy, materializingViewName);
    }

    @Override
    public void setIntervalFunctionType(int intervalType) {
        consumer.setIntervalFunctionType(intervalType);
    }

    @Override
    public void setIntervalPlanGeneration(long generation) {
        consumer.setIntervalPlanGeneration(generation);
    }

    @Override
    public void setJitMode(int jitMode) {
        consumer.setJitMode(jitMode);
    }

    @Override
    public void setLiveViewCompileMode(LiveViewCompileMode mode) {
        consumer.setLiveViewCompileMode(mode);
    }

    @Override
    public void setLiveViewCompilePosition(int position) {
        consumer.setLiveViewCompilePosition(position);
    }

    @Override
    public void setMatViewCompile(boolean value) {
        consumer.setMatViewCompile(value);
    }

    @Override
    public void setMemoryTracker(MemoryTracker tracker) {
        this.tracker = tracker;
    }

    @Override
    public void setMetadataProbe(boolean value) {
        consumer.setMetadataProbe(value);
    }

    @Override
    public void setNowAndFixClock(long now, int nowTimestampType) {
        consumer.setNowAndFixClock(now, nowTimestampType);
    }

    @Override
    public void setPageFrameRead(boolean value) {
        consumer.setPageFrameRead(value);
    }

    @Override
    public void setParallelFilterEnabled(boolean parallelFilterEnabled) {
        consumer.setParallelFilterEnabled(parallelFilterEnabled);
    }

    @Override
    public void setParallelGroupByEnabled(boolean parallelGroupByEnabled) {
        consumer.setParallelGroupByEnabled(parallelGroupByEnabled);
    }

    @Override
    public void setParallelHashJoinGroupByEnabled(boolean isEnabled) {
        consumer.setParallelHashJoinGroupByEnabled(isEnabled);
    }

    @Override
    public void setParallelHorizonJoinEnabled(boolean parallelHorizonJoinEnabled) {
        consumer.setParallelHorizonJoinEnabled(parallelHorizonJoinEnabled);
    }

    @Override
    public void setParallelReadParquetEnabled(boolean parallelReadParquetEnabled) {
        consumer.setParallelReadParquetEnabled(parallelReadParquetEnabled);
    }

    @Override
    public void setParallelTopKEnabled(boolean parallelTopKEnabled) {
        consumer.setParallelTopKEnabled(parallelTopKEnabled);
    }

    @Override
    public void setParallelWindowJoinEnabled(boolean parallelWindowJoinEnabled) {
        consumer.setParallelWindowJoinEnabled(parallelWindowJoinEnabled);
    }

    @Override
    public void setPartitionFormatChangeTolerated(boolean value) {
        consumer.setPartitionFormatChangeTolerated(value);
    }

    @Override
    public void setParquetRowGroupPruningEnabled(boolean parquetRowGroupPruningEnabled) {
        consumer.setParquetRowGroupPruningEnabled(parquetRowGroupPruningEnabled);
    }

    @Override
    public void setQueryEngine(QueryEngine queryEngine) {
        this.queryEngine = queryEngine;
    }

    @Override
    public void setQueryRegistryOwnerId(long queryRegistryOwnerId) {
        this.queryRegistryOwnerId = queryRegistryOwnerId;
    }

    @Override
    public void setRandom(Rnd rnd) {
        consumer.setRandom(rnd);
    }

    @Override
    public void setReaderPoolSupervisor(ResourcePoolSupervisor<TableReader> supervisor) {
        consumer.setReaderPoolSupervisor(supervisor);
    }

    @Override
    public void setSessionResourceGroup(@Nullable CharSequence resourceGroup) {
        consumer.setSessionResourceGroup(resourceGroup);
    }

    @Override
    public void setStatementTargetTableName(CharSequence tableName) {
        consumer.setStatementTargetTableName(tableName);
    }

    @Override
    public void setStreamGroupByEnabled(boolean isEnabled) {
        consumer.setStreamGroupByEnabled(isEnabled);
    }

    @Override
    public void setTableFunctionView(TableFunctionView view) {
        consumer.setTableFunctionView(view);
    }

    @Override
    public void setTopLevelProjectionWildcard(boolean hasTopLevelProjectionWildcard) {
        consumer.setTopLevelProjectionWildcard(hasTopLevelProjectionWildcard);
    }

    @Override
    public void setUseSimpleCircuitBreaker(boolean value) {
        consumer.setUseSimpleCircuitBreaker(value);
    }

    @Override
    public void setViewCompile(boolean value) {
        consumer.setViewCompile(value);
    }

    @Override
    public void setViewMetadataSubquery(boolean value) {
        consumer.setViewMetadataSubquery(value);
    }

    @Override
    public void setViewSqlCompile(boolean isViewSqlCompile) {
        consumer.setViewSqlCompile(isViewSqlCompile);
    }

    @Override
    public void setViewSqlGeneratedColumnNames(boolean hasViewSqlGeneratedColumnNames) {
        consumer.setViewSqlGeneratedColumnNames(hasViewSqlGeneratedColumnNames);
    }

    @Override
    public boolean shouldLogSql() {
        return consumer.shouldLogSql();
    }

    @Override
    public void storeTelemetry(short event, short origin) {
        consumer.storeTelemetry(event, origin);
    }

    @Override
    public void toSink(CharSink<?> sink) {
        consumer.toSink(sink);
    }

    @Override
    public void unregisterPageFrameSequence(PageFrameSequence<?> frameSequence) {
        consumer.unregisterPageFrameSequence(frameSequence);
    }

    /**
     * Lets go of the consumer's context once its cursor or its frames closed.
     */
    void clear() {
        unfollowTimer();
        if (breakerBinding != null) {
            breakerBinding.clear();
        }
        circuitBreaker = null;
        consumer = null;
        executionResources = null;
        inheritedQueryMemoryTracker = null;
        isRandomRead = false;
        isRewinding = false;
        metrics = null;
        queryEngine = QueryEngine.BATCH;
        queryRegistryOwnerId = -1;
        tracker = null;
    }

    /**
     * The memory of the open execution for objects that the next one goes on with, or null while none is open, see
     * {@link ExecutionMemory#of}.
     */
    @Nullable ExecutionMemory getExecutionMemory() {
        return executionMemory;
    }

    /**
     * Binds the context to the cursor that {@code consumer} opens: its query's tracker and circuit breaker, which
     * {@code consumer} holds now.
     */
    void of(SqlExecutionContext consumer) {
        of(consumer, null);
    }

    /**
     * Binds the context to the cursor that {@code consumer} opens, substituting {@code trackerOverride} when non-null
     * (used by EXPLAIN ANALYZE when the caller has no attached memory tracker).
     */
    void of(SqlExecutionContext consumer, @Nullable MemoryTracker trackerOverride) {
        this.consumer = consumer;
        metrics = analysis != null ? analysis
                : consumer instanceof CursorContext parent ? parent.metrics
                  : BatchTestHooks.activeMetrics();
        queryEngine = QueryEngine.BATCH;
        executionResources = consumer.getExecutionResources();
        queryRegistryOwnerId = consumer.getQueryRegistryOwnerId();
        inheritedQueryMemoryTracker = trackerOverride != null ? trackerOverride : consumer.getMemoryTracker();
        tracker = inheritedQueryMemoryTracker;
        if (breakerBinding == null) {
            final CairoEngine engine = consumer.getCairoEngine();
            breakerBinding = new SqlExecutionCircuitBreakerWrapper(engine, engine.getConfiguration().getCircuitBreakerConfiguration());
        }
        final SqlExecutionCircuitBreaker consumerBreaker = consumer.getCircuitBreaker();
        unfollowTimer();
        breakerBinding.init(consumerBreaker);
        circuitBreaker = breakerBinding.getDelegate();
        if (circuitBreaker != consumerBreaker && circuitBreaker instanceof NetworkSqlExecutionCircuitBreaker copy) {
            if (!consumerBreaker.isTimerSet()) {
                copy.unsetTimer();
            }
            if (consumerBreaker instanceof NetworkSqlExecutionCircuitBreaker connection) {
                copy.followTimer(connection);
                timerFollower = copy;
            }
        }
    }

    void setExecutionMemory(@Nullable ExecutionMemory executionMemory) {
        this.executionMemory = executionMemory;
    }

    @Override
    public boolean isCursorRewind() {
        return isRewinding || consumer != null && consumer.isCursorRewind();
    }

    void setRewinding(boolean rewinding) {
        isRewinding = rewinding;
    }

    /**
     * Puts the random sequence of the consumer back where it stood as the cursor opened, if the execution read it, so
     * that the next execution under the cursor draws the same values.
     */
    void rewindRandom() {
        if (isRandomRead) {
            consumer.getRandom().reset(randomSeed0, randomSeed1);
        }
    }

    private void unfollowTimer() {
        if (timerFollower != null) {
            timerFollower.followTimer(null);
            timerFollower = null;
        }
    }
}

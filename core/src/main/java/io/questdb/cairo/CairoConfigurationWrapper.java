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

package io.questdb.cairo;

import io.questdb.BuildInformation;
import io.questdb.ConfigPropertyKey;
import io.questdb.ConfigPropertyValue;
import io.questdb.FactoryProvider;
import io.questdb.Metrics;
import io.questdb.TelemetryConfiguration;
import io.questdb.VolumeDefinitions;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cutlass.qwp.codec.QwpServerInfoProvider;
import io.questdb.cutlass.text.TextConfiguration;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.FilesFacade;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.CharSink;
import io.questdb.tasks.ColumnPurgeTask;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.function.ObjIntConsumer;

public class CairoConfigurationWrapper implements CairoConfiguration {
    private final AtomicReference<CairoConfiguration> delegate = new AtomicReference<>();
    private final Metrics metrics;

    public CairoConfigurationWrapper(Metrics metrics) {
        this.metrics = metrics;
        delegate.set(null);
    }

    public CairoConfigurationWrapper(@NotNull CairoConfiguration delegate) {
        this.delegate.set(delegate);
        this.metrics = delegate.getMetrics();
    }

    @Override
    public boolean attachPartitionCopy() {
        return getDelegate().attachPartitionCopy();
    }

    @Override
    public boolean autoScaleSymbolCapacity() {
        return getDelegate().autoScaleSymbolCapacity();
    }

    @Override
    public double autoScaleSymbolCapacityThreshold() {
        return getDelegate().autoScaleSymbolCapacityThreshold();
    }

    @Override
    public boolean cairoResourcePoolTracingEnabled() {
        return getDelegate().cairoResourcePoolTracingEnabled();
    }

    @Override
    public boolean enableTestFactories() {
        return getDelegate().enableTestFactories();
    }

    @Override
    public boolean exportConfiguration(CharSink<?> sink) {
        return getDelegate().exportConfiguration(sink);
    }

    @Override
    public @Nullable ObjObjHashMap<ConfigPropertyKey, ConfigPropertyValue> getAllPairs() {
        return getDelegate().getAllPairs();
    }

    @Override
    public boolean getAllowTableRegistrySharedWrite() {
        return getDelegate().getAllowTableRegistrySharedWrite();
    }

    @Override
    public long getAdaptiveCommitGroupWindowUs() {
        return getDelegate().getAdaptiveCommitGroupWindowUs();
    }

    @Override
    public long getAdaptiveEpochIntervalMs() {
        return getDelegate().getAdaptiveEpochIntervalMs();
    }

    @Override
    public long getAdaptiveEpochMaxRows() {
        return getDelegate().getAdaptiveEpochMaxRows();
    }

    @Override
    public boolean isAdaptiveEpochFlushOnClose() {
        return getDelegate().isAdaptiveEpochFlushOnClose();
    }

    @Override
    public boolean isAdaptiveRecoveryRollForwardEnabled() {
        return getDelegate().isAdaptiveRecoveryRollForwardEnabled();
    }

    @Override
    public boolean getAsyncMunmapEnabled() {
        return getDelegate().getAsyncMunmapEnabled();
    }

    @Override
    public @NotNull String getAttachPartitionSuffix() {
        return getDelegate().getAttachPartitionSuffix();
    }

    @Override
    public int getBinaryEncodingMaxLength() {
        return getDelegate().getBinaryEncodingMaxLength();
    }

    @Override
    public int getBindVariablePoolSize() {
        return getDelegate().getBindVariablePoolSize();
    }

    @Override
    public @NotNull BuildInformation getBuildInformation() {
        return getDelegate().getBuildInformation();
    }

    @Override
    public boolean getCairoSqlLegacyOperatorPrecedence() {
        return getDelegate().getCairoSqlLegacyOperatorPrecedence();
    }

    @Override
    public @NotNull CheckpointListener getCheckpointListener() {
        return getDelegate().getCheckpointListener();
    }

    @Override
    public boolean getCheckpointRecoveryRebuildColumnIndexes() {
        return getDelegate().getCheckpointRecoveryRebuildColumnIndexes();
    }

    @Override
    public int getCheckpointRecoveryThreadpoolMax() {
        return getDelegate().getCheckpointRecoveryThreadpoolMax();
    }

    @Override
    public int getCheckpointRecoveryThreadpoolMin() {
        return getDelegate().getCheckpointRecoveryThreadpoolMin();
    }

    @Override
    public @NotNull CharSequence getCheckpointRoot() {
        return getDelegate().getCheckpointRoot();
    }

    @Override
    public @NotNull SqlExecutionCircuitBreakerConfiguration getCircuitBreakerConfiguration() {
        return getDelegate().getCircuitBreakerConfiguration();
    }

    @Override
    public int getColumnAliasGeneratedMaxSize() {
        return getDelegate().getColumnAliasGeneratedMaxSize();
    }

    @Override
    public int getColumnIndexerQueueCapacity() {
        return getDelegate().getColumnIndexerQueueCapacity();
    }

    @Override
    public int getColumnPurgeQueueCapacity() {
        return getDelegate().getColumnPurgeQueueCapacity();
    }

    @Override
    public long getColumnPurgeRetryDelay() {
        return getDelegate().getColumnPurgeRetryDelay();
    }

    @Override
    public long getColumnPurgeRetryDelayLimit() {
        return getDelegate().getColumnPurgeRetryDelayLimit();
    }

    @Override
    public double getColumnPurgeRetryDelayMultiplier() {
        return getDelegate().getColumnPurgeRetryDelayMultiplier();
    }

    @Override
    public int getColumnPurgeTaskPoolCapacity() {
        return getDelegate().getColumnPurgeTaskPoolCapacity();
    }

    @Override
    public @Nullable ObjIntConsumer<ColumnPurgeTask> getColumnPurgeTruncateRefusalListener() {
        return getDelegate().getColumnPurgeTruncateRefusalListener();
    }

    @Override
    public long getCommitLatency() {
        return getDelegate().getCommitLatency();
    }

    @Override
    public int getCommitMode() {
        return getDelegate().getCommitMode();
    }

    @Override
    public int getCompileViewModelPoolCapacity() {
        return getDelegate().getCompileViewModelPoolCapacity();
    }

    @Override
    public @NotNull CharSequence getConfRoot() {
        return getDelegate().getConfRoot();
    }

    @Override
    public int getCopierType() {
        return getDelegate().getCopierType();
    }

    @Override
    public @NotNull LongSupplier getCopyIDSupplier() {
        return getDelegate().getCopyIDSupplier();
    }

    @Override
    public int getCopyPoolCapacity() {
        return getDelegate().getCopyPoolCapacity();
    }

    @Override
    public int getCountDistinctCapacity() {
        return getDelegate().getCountDistinctCapacity();
    }

    @Override
    public double getCountDistinctLoadFactor() {
        return getDelegate().getCountDistinctLoadFactor();
    }

    @Override
    public int getCreateAsSelectRetryCount() {
        return getDelegate().getCreateAsSelectRetryCount();
    }

    @Override
    public int getCreateTableColumnModelPoolCapacity() {
        return getDelegate().getCreateTableColumnModelPoolCapacity();
    }

    @Override
    public long getCreateTableModelBatchSize() {
        return getDelegate().getCreateTableModelBatchSize();
    }

    @Override
    public long getDataAppendPageSize() {
        return getDelegate().getDataAppendPageSize();
    }

    @Override
    public long getDataIndexKeyAppendPageSize() {
        return getDelegate().getDataIndexKeyAppendPageSize();
    }

    @Override
    public long getDataIndexValueAppendPageSize() {
        return getDelegate().getDataIndexValueAppendPageSize();
    }

    @Override
    public long getDatabaseIdHi() {
        return getDelegate().getDatabaseIdHi();
    }

    @Override
    public long getDatabaseIdLo() {
        return getDelegate().getDatabaseIdLo();
    }

    @Override
    public @NotNull CharSequence getDbDirectory() {
        return getDelegate().getDbDirectory();
    }

    @Override
    public @Nullable String getDbLogName() {
        return getDelegate().getDbLogName();
    }

    @Override
    public @NotNull String getDbRoot() {
        return getDelegate().getDbRoot();
    }

    @Override
    public boolean getDebugWalApplyBlockFailureNoRetry() {
        return getDelegate().getDebugWalApplyBlockFailureNoRetry();
    }

    @Override
    public int getDebugWalApplyMaxTxnBlockSize() {
        return getDelegate().getDebugWalApplyMaxTxnBlockSize();
    }

    @Override
    public @NotNull DateLocale getDefaultDateLocale() {
        return getDelegate().getDefaultDateLocale();
    }

    @Override
    public int getDefaultSeqPartTxnCount() {
        return getDelegate().getDefaultSeqPartTxnCount();
    }

    @Override
    public boolean getDefaultSymbolCacheFlag() {
        return getDelegate().getDefaultSymbolCacheFlag();
    }

    @Override
    public int getDefaultSymbolCapacity() {
        return getDelegate().getDefaultSymbolCapacity();
    }

    @Override
    public byte getDefaultSymbolIndexType() {
        return getDelegate().getDefaultSymbolIndexType();
    }

    @Override
    public int getDetachedMkDirMode() {
        return getDelegate().getDetachedMkDirMode();
    }

    @Override
    public int getExplainPoolCapacity() {
        return getDelegate().getExplainPoolCapacity();
    }

    @Override
    public @NotNull FactoryProvider getFactoryProvider() {
        return getDelegate().getFactoryProvider();
    }

    @Override
    public boolean getFileDescriptorCacheEnabled() {
        return getDelegate().getFileDescriptorCacheEnabled();
    }

    @Override
    public int getFileOperationRetryCount() {
        return getDelegate().getFileOperationRetryCount();
    }

    @Override
    public @NotNull FilesFacade getFilesFacade() {
        return getDelegate().getFilesFacade();
    }

    @Override
    public long getGroupByAllocatorDefaultChunkSize() {
        return getDelegate().getGroupByAllocatorDefaultChunkSize();
    }

    @Override
    public long getGroupByAllocatorMaxChunkSize() {
        return getDelegate().getGroupByAllocatorMaxChunkSize();
    }

    @Override
    public int getGroupByBatchSize() {
        return getDelegate().getGroupByBatchSize();
    }

    @Override
    public int getGroupByMapCapacity() {
        return getDelegate().getGroupByMapCapacity();
    }

    @Override
    public int getGroupByMergeShardQueueCapacity() {
        return getDelegate().getGroupByMergeShardQueueCapacity();
    }

    @Override
    public long getGroupByParallelTopKThreshold() {
        return getDelegate().getGroupByParallelTopKThreshold();
    }

    @Override
    public int getGroupByPoolCapacity() {
        return getDelegate().getGroupByPoolCapacity();
    }

    @Override
    public long getGroupByPresizeMaxCapacity() {
        return getDelegate().getGroupByPresizeMaxCapacity();
    }

    @Override
    public long getGroupByPresizeMaxHeapSize() {
        return getDelegate().getGroupByPresizeMaxHeapSize();
    }

    @Override
    public int getGroupByShardingThreshold() {
        return getDelegate().getGroupByShardingThreshold();
    }

    @Override
    public int getGroupByTopKQueueCapacity() {
        return getDelegate().getGroupByTopKQueueCapacity();
    }

    @Override
    public int getIdGenerateBatchStep() {
        return getDelegate().getIdGenerateBatchStep();
    }

    @Override
    public long getIdleCheckInterval() {
        return getDelegate().getIdleCheckInterval();
    }

    @Override
    public int getInactiveReaderMaxOpenPartitions() {
        return getDelegate().getInactiveReaderMaxOpenPartitions();
    }

    @Override
    public long getInactiveReaderTTL() {
        return getDelegate().getInactiveReaderTTL();
    }

    @Override
    public long getInactiveViewWalWriterTTL() {
        return getDelegate().getInactiveViewWalWriterTTL();
    }

    @Override
    public long getInactiveWalWriterTTL() {
        return getDelegate().getInactiveWalWriterTTL();
    }

    @Override
    public long getInactiveWriterTTL() {
        return getDelegate().getInactiveWriterTTL();
    }

    @Override
    public int getIndexValueBlockSize() {
        return getDelegate().getIndexValueBlockSize();
    }

    @Override
    public long getInsertModelBatchSize() {
        return getDelegate().getInsertModelBatchSize();
    }

    @Override
    public int getInsertModelPoolCapacity() {
        return getDelegate().getInsertModelPoolCapacity();
    }

    @Override
    public @NotNull String getInstallRoot() {
        return getDelegate().getInstallRoot();
    }

    @Override
    public int getJsonUnnestMaxValueSize() {
        return getDelegate().getJsonUnnestMaxValueSize();
    }

    @Override
    public int getLatestByQueueCapacity() {
        return getDelegate().getLatestByQueueCapacity();
    }

    @Override
    public @NotNull CharSequence getLegacyCheckpointRoot() {
        return getDelegate().getLegacyCheckpointRoot();
    }

    @Override
    public long getLiveViewCheckpointCompactionInterval() {
        return getDelegate().getLiveViewCheckpointCompactionInterval();
    }

    @Override
    public long getLiveViewCheckpointMaxDurationMicros() {
        return getDelegate().getLiveViewCheckpointMaxDurationMicros();
    }

    @Override
    public long getLiveViewCheckpointPurgeInterval() {
        return getDelegate().getLiveViewCheckpointPurgeInterval();
    }

    @Override
    public long getLiveViewCheckpointRepairKeyedScanIndexOpenRows() {
        return getDelegate().getLiveViewCheckpointRepairKeyedScanIndexOpenRows();
    }

    @Override
    public int getLiveViewCheckpointRepairMaxChainedBoundaries() {
        return getDelegate().getLiveViewCheckpointRepairMaxChainedBoundaries();
    }

    @Override
    public long getLiveViewCheckpointRepairReplayMaxRows() {
        return getDelegate().getLiveViewCheckpointRepairReplayMaxRows();
    }

    @Override
    public long getLiveViewCheckpointRepairScanMaxKeys() {
        return getDelegate().getLiveViewCheckpointRepairScanMaxKeys();
    }

    @Override
    public long getLiveViewCheckpointRepairScanMaxRows() {
        return getDelegate().getLiveViewCheckpointRepairScanMaxRows();
    }

    @Override
    public long getLiveViewCheckpointRows() {
        return getDelegate().getLiveViewCheckpointRows();
    }

    @Override
    public int getLiveViewFlushRetryMax() {
        return getDelegate().getLiveViewFlushRetryMax();
    }

    @Override
    public long getLiveViewFlushRetryMaxDurationMicros() {
        return getDelegate().getLiveViewFlushRetryMaxDurationMicros();
    }

    @Override
    public long getLiveViewInMemoryBufferGrowthBytes() {
        return getDelegate().getLiveViewInMemoryBufferGrowthBytes();
    }

    @Override
    public long getLiveViewInMemoryBufferInitialBytes() {
        return getDelegate().getLiveViewInMemoryBufferInitialBytes();
    }

    @Override
    public long getLiveViewInMemoryMaxMicros() {
        return getDelegate().getLiveViewInMemoryMaxMicros();
    }

    @Override
    public int getLiveViewPartitionCompactStalePercent() {
        return getDelegate().getLiveViewPartitionCompactStalePercent();
    }

    @Override
    public int getLiveViewPartitionCompactThreshold() {
        return getDelegate().getLiveViewPartitionCompactThreshold();
    }

    @Override
    public long getLiveViewRefreshMemoryLimitBytes() {
        return getDelegate().getLiveViewRefreshMemoryLimitBytes();
    }

    @Override
    public int getLiveViewRefreshTurnMaxCommits() {
        return getDelegate().getLiveViewRefreshTurnMaxCommits();
    }

    @Override
    public long getLiveViewRefreshTurnMaxDurationMicros() {
        return getDelegate().getLiveViewRefreshTurnMaxDurationMicros();
    }

    @Override
    public int getLiveViewRefreshWorkerCount() {
        return getDelegate().getLiveViewRefreshWorkerCount();
    }

    @Override
    public boolean getLogLevelVerbose() {
        return getDelegate().getLogLevelVerbose();
    }

    @Override
    public boolean getLogSqlQueryProgressExe() {
        return getDelegate().getLogSqlQueryProgressExe();
    }

    @Override
    public DateFormat getLogTimestampFormat() {
        return getDelegate().getLogTimestampFormat();
    }

    @Override
    public String getLogTimestampTimezone() {
        return getDelegate().getLogTimestampTimezone();
    }

    @Override
    public DateLocale getLogTimestampTimezoneLocale() {
        return getDelegate().getLogTimestampTimezoneLocale();
    }

    @Override
    public TimeZoneRules getLogTimestampTimezoneRules() {
        return getDelegate().getLogTimestampTimezoneRules();
    }

    @Override
    public long getMatViewInsertAsSelectBatchSize() {
        return getDelegate().getMatViewInsertAsSelectBatchSize();
    }

    @Override
    public int getMatViewMaxRefreshIntervals() {
        return getDelegate().getMatViewMaxRefreshIntervals();
    }

    @Override
    public int getMatViewMaxRefreshRetries() {
        return getDelegate().getMatViewMaxRefreshRetries();
    }

    @Override
    public long getMatViewMaxRefreshStepUs() {
        return getDelegate().getMatViewMaxRefreshStepUs();
    }

    @Override
    public int getMatViewRefreshBusyRetryLimit() {
        return getDelegate().getMatViewRefreshBusyRetryLimit();
    }

    @Override
    public long getMatViewRefreshBusyRetryTimeout() {
        return getDelegate().getMatViewRefreshBusyRetryTimeout();
    }

    @Override
    public long getMatViewRefreshIntervalsUpdatePeriod() {
        return getDelegate().getMatViewRefreshIntervalsUpdatePeriod();
    }

    @Override
    public int getMatViewRefreshMaxClusters() {
        return getDelegate().getMatViewRefreshMaxClusters();
    }

    @Override
    public long getMatViewRefreshMemoryLimitBytes() {
        return getDelegate().getMatViewRefreshMemoryLimitBytes();
    }

    @Override
    public int getMatViewRowExpiryCleanupMaxCachedPartitions() {
        return getDelegate().getMatViewRowExpiryCleanupMaxCachedPartitions();
    }

    @Override
    public double getMatViewRowExpiryCleanupMinExpiredFraction() {
        return getDelegate().getMatViewRowExpiryCleanupMinExpiredFraction();
    }

    @Override
    public long getMatViewRowsPerQueryEstimate() {
        return getDelegate().getMatViewRowsPerQueryEstimate();
    }

    @Override
    public int getMaxCrashFiles() {
        return getDelegate().getMaxCrashFiles();
    }

    @Override
    public int getMaxFileNameLength() {
        return getDelegate().getMaxFileNameLength();
    }

    @Override
    public int getMaxSqlRecompileAttempts() {
        return getDelegate().getMaxSqlRecompileAttempts();
    }

    @Override
    public int getMaxSwapFileCount() {
        return getDelegate().getMaxSwapFileCount();
    }

    @Override
    public int getMaxSymbolNotEqualsCount() {
        return getDelegate().getMaxSymbolNotEqualsCount();
    }

    @Override
    public int getMaxUncommittedRows() {
        return getDelegate().getMaxUncommittedRows();
    }

    @Override
    public int getMetadataPoolCapacity() {
        return getDelegate().getMetadataPoolCapacity();
    }

    @Override
    public Metrics getMetrics() {
        return metrics;
    }

    @Override
    public @NotNull MicrosecondClock getMicrosecondClock() {
        return getDelegate().getMicrosecondClock();
    }

    @Override
    public @NotNull MillisecondClock getMillisecondClock() {
        return getDelegate().getMillisecondClock();
    }

    @Override
    public long getMiscAppendPageSize() {
        return getDelegate().getMiscAppendPageSize();
    }

    @Override
    public int getMkDirMode() {
        return getDelegate().getMkDirMode();
    }

    @Override
    public int getO3CallbackQueueCapacity() {
        return getDelegate().getO3CallbackQueueCapacity();
    }

    @Override
    public int getO3ColumnMemorySize() {
        return getDelegate().getO3ColumnMemorySize();
    }


    @Override
    public int getO3CopyQueueCapacity() {
        return getDelegate().getO3CopyQueueCapacity();
    }

    @Override
    public int getO3LagCalculationWindowsSize() {
        return getDelegate().getO3LagCalculationWindowsSize();
    }

    @Override
    public int getO3LastPartitionMaxSplits() {
        return getDelegate().getO3LastPartitionMaxSplits();
    }

    @Override
    public int getO3PartitionMergeAppendFrameCacheSize() {
        return getDelegate().getO3PartitionMergeAppendFrameCacheSize();
    }

    @Override
    public long getO3MaxLag() {
        return getDelegate().getO3MaxLag();
    }

    @Override
    public int getO3MemMaxPages() {
        return getDelegate().getO3MemMaxPages();
    }

    @Override
    public int getO3MidPartitionMaxSplits() {
        return getDelegate().getO3MidPartitionMaxSplits();
    }

    @Override
    public long getO3PartitionClusterBinWidth() {
        return getDelegate().getO3PartitionClusterBinWidth();
    }

    @Override
    public int getO3PartitionClusterMaxBins() {
        return getDelegate().getO3PartitionClusterMaxBins();
    }

    @Override
    public int getO3PartitionMaxSplits() {
        return getDelegate().getO3PartitionMaxSplits();
    }

    @Override
    public long getO3MinLag() {
        return getDelegate().getO3MinLag();
    }

    @Override
    public int getO3PartitionPreSplitMaxCuts() {
        return getDelegate().getO3PartitionPreSplitMaxCuts();
    }

    @Override
    public int getO3OpenColumnQueueCapacity() {
        return getDelegate().getO3OpenColumnQueueCapacity();
    }

    @Override
    public int getO3PartitionPreSplitMinPieceMultiple() {
        return getDelegate().getO3PartitionPreSplitMinPieceMultiple();
    }

    @Override
    public int getO3PartitionQueueCapacity() {
        return getDelegate().getO3PartitionQueueCapacity();
    }

    @Override
    public int getO3PurgeDiscoveryQueueCapacity() {
        return getDelegate().getO3PurgeDiscoveryQueueCapacity();
    }

    @Override
    public int getPageFrameReduceColumnListCapacity() {
        return getDelegate().getPageFrameReduceColumnListCapacity();
    }

    @Override
    public int getPageFrameReduceQueueCapacity() {
        return getDelegate().getPageFrameReduceQueueCapacity();
    }

    @Override
    public int getPageFrameReduceRowIdListCapacity() {
        return getDelegate().getPageFrameReduceRowIdListCapacity();
    }

    @Override
    public int getPageFrameReduceShardCount() {
        return getDelegate().getPageFrameReduceShardCount();
    }

    @Override
    public int getParallelIndexThreshold() {
        return getDelegate().getParallelIndexThreshold();
    }

    @Override
    public long getParquetExportBatchSize() {
        return getDelegate().getParquetExportBatchSize();
    }

    @Override
    public double getParquetExportBloomFilterFpp() {
        return getDelegate().getParquetExportBloomFilterFpp();
    }

    @Override
    public int getParquetExportCompressionCodec() {
        return getDelegate().getParquetExportCompressionCodec();
    }

    @Override
    public int getParquetExportCompressionLevel() {
        return getDelegate().getParquetExportCompressionLevel();
    }

    @Override
    public int getParquetExportCopyReportFrequencyLines() {
        return getDelegate().getParquetExportCopyReportFrequencyLines();
    }

    @Override
    public int getParquetExportDataPageSize() {
        return getDelegate().getParquetExportDataPageSize();
    }

    @Override
    public int getParquetExportRowGroupSize() {
        return getDelegate().getParquetExportRowGroupSize();
    }

    @Override
    public CharSequence getParquetExportTableNamePrefix() {
        return getDelegate().getParquetExportTableNamePrefix();
    }

    @Override
    public int getParquetExportVersion() {
        return getDelegate().getParquetExportVersion();
    }

    @Override
    public long getPartitionCompactionAvgRowsPieceLim() {
        return getDelegate().getPartitionCompactionAvgRowsPieceLim();
    }

    @Override
    public long getPartitionCompactionCheckInterval() {
        return getDelegate().getPartitionCompactionCheckInterval();
    }

    @Override
    public long getPartitionCompactionDeadMinSize() {
        return getDelegate().getPartitionCompactionDeadMinSize();
    }

    @Override
    public double getPartitionCompactionDeadRowsRatio() {
        return getDelegate().getPartitionCompactionDeadRowsRatio();
    }

    @Override
    public long getPartitionCompactionDeclineBackoffMax() {
        return getDelegate().getPartitionCompactionDeclineBackoffMax();
    }

    @Override
    public long getPartitionCompactionIdleTimeout() {
        return getDelegate().getPartitionCompactionIdleTimeout();
    }

    @Override
    public long getPartitionCompactionIoBudget() {
        return getDelegate().getPartitionCompactionIoBudget();
    }

    @Override
    public long getPartitionCompactionDeclineBackoffMin() {
        return getDelegate().getPartitionCompactionDeclineBackoffMin();
    }

    @Override
    public int getPartitionCompactionDeclineBackoffMultiplier() {
        return getDelegate().getPartitionCompactionDeclineBackoffMultiplier();
    }

    @Override
    public int getPartitionCompactionHotCommits() {
        return getDelegate().getPartitionCompactionHotCommits();
    }

    @Override
    public int getPartitionCompactionIoCostMultiplier() {
        return getDelegate().getPartitionCompactionIoCostMultiplier();
    }

    @Override
    public int getPartitionCompactionMoveTailDeadRowsPercent() {
        return getDelegate().getPartitionCompactionMoveTailDeadRowsPercent();
    }

    @Override
    public int getPartitionCompactionMoveTailPieceThreshold() {
        return getDelegate().getPartitionCompactionMoveTailPieceThreshold();
    }

    @Override
    public int getPartitionCompactionMoveTailPrefixMultiple() {
        return getDelegate().getPartitionCompactionMoveTailPrefixMultiple();
    }

    @Override
    public int getPartitionCompactionPieceThreshold() {
        return getDelegate().getPartitionCompactionPieceThreshold();
    }

    @Override
    public long getPartitionCompactionSquashIdleTimeout() {
        return getDelegate().getPartitionCompactionSquashIdleTimeout();
    }

    @Override
    public int getPartitionCompactionSquashTargetSizeMultiple() {
        return getDelegate().getPartitionCompactionSquashTargetSizeMultiple();
    }

    @Override
    public long getPartitionCompactionSwapTimeout() {
        return getDelegate().getPartitionCompactionSwapTimeout();
    }

    @Override
    public int getPartitionCompactionTableDeadStopPercent() {
        return getDelegate().getPartitionCompactionTableDeadStopPercent();
    }

    @Override
    public int getPartitionCompactionTableDeadStopTriggerPercent() {
        return getDelegate().getPartitionCompactionTableDeadStopTriggerPercent();
    }

    @Override
    public long getPartitionCompactionTableDeadThreshold() {
        return getDelegate().getPartitionCompactionTableDeadThreshold();
    }

    @Override
    public int getPartitionCompactionTableDeadThresholdPercent() {
        return getDelegate().getPartitionCompactionTableDeadThresholdPercent();
    }

    @Override
    public long getPartitionCompactionTableDeadTrigger() {
        return getDelegate().getPartitionCompactionTableDeadTrigger();
    }

    @Override
    public double getPartitionCompactionTablePressureDeadRatio() {
        return getDelegate().getPartitionCompactionTablePressureDeadRatio();
    }

    @Override
    public long getPartitionCompactionTimeBudgetMs() {
        return getDelegate().getPartitionCompactionTimeBudgetMs();
    }

    @Override
    public double getPartitionEncoderParquetBloomFilterFpp() {
        return getDelegate().getPartitionEncoderParquetBloomFilterFpp();
    }

    @Override
    public int getPartitionEncoderParquetCompressionCodec() {
        return getDelegate().getPartitionEncoderParquetCompressionCodec();
    }

    @Override
    public int getPartitionEncoderParquetCompressionLevel() {
        return getDelegate().getPartitionEncoderParquetCompressionLevel();
    }

    @Override
    public int getPartitionEncoderParquetDataPageSize() {
        return getDelegate().getPartitionEncoderParquetDataPageSize();
    }

    @Override
    public double getPartitionEncoderParquetMinCompressionRatio() {
        return getDelegate().getPartitionEncoderParquetMinCompressionRatio();
    }

    @Override
    public long getPartitionEncoderParquetO3RewriteUnusedMaxBytes() {
        return getDelegate().getPartitionEncoderParquetO3RewriteUnusedMaxBytes();
    }

    @Override
    public double getPartitionEncoderParquetO3RewriteUnusedRatio() {
        return getDelegate().getPartitionEncoderParquetO3RewriteUnusedRatio();
    }

    @Override
    public int getPartitionEncoderParquetRowGroupSize() {
        return getDelegate().getPartitionEncoderParquetRowGroupSize();
    }

    @Override
    public int getPartitionEncoderParquetVersion() {
        return getDelegate().getPartitionEncoderParquetVersion();
    }

    @Override
    public long getPartitionO3SplitMinSize() {
        return getDelegate().getPartitionO3SplitMinSize();
    }

    @Override
    public int getPartitionPurgeListCapacity() {
        return getDelegate().getPartitionPurgeListCapacity();
    }

    @Override
    public int getPivotColumnPoolCapacity() {
        return getDelegate().getPivotColumnPoolCapacity();
    }

    @Override
    public int getPoolSegmentSize() {
        return getDelegate().getPoolSegmentSize();
    }

    @Override
    public int getPostingIndexAdaptiveDeltaAtOrAbove() {
        return getDelegate().getPostingIndexAdaptiveDeltaAtOrAbove();
    }

    @Override
    public int getPostingIndexDirectKeyFloor() {
        return getDelegate().getPostingIndexDirectKeyFloor();
    }

    @Override
    public long getPostingIndexerSpillBytesMax() {
        return getDelegate().getPostingIndexerSpillBytesMax();
    }

    @Override
    public int getPostingSealGenThreshold() {
        return getDelegate().getPostingSealGenThreshold();
    }

    @Override
    public int getPostingSealPurgeOutboxMax() {
        return getDelegate().getPostingSealPurgeOutboxMax();
    }

    @Override
    public int getPreferencesStringPoolCapacity() {
        return getDelegate().getPreferencesStringPoolCapacity();
    }

    @Override
    public int getQueryCacheEventQueueCapacity() {
        return getDelegate().getQueryCacheEventQueueCapacity();
    }

    @Override
    public long getQueryContinuationWakeIntervalMillis() {
        return getDelegate().getQueryContinuationWakeIntervalMillis();
    }

    @Override
    public long getQueryMemoryLimitBytes() {
        return getDelegate().getQueryMemoryLimitBytes();
    }

    @Override
    public long getSqlAsOfAdaptiveBackScanBudget() {
        return getDelegate().getSqlAsOfAdaptiveBackScanBudget();
    }

    @Override
    public boolean isSqlAsOfAutoAlgoEnabled() {
        return getDelegate().isSqlAsOfAutoAlgoEnabled();
    }

    @Override
    public int getSqlAsOfIndexMaxMasterBp() {
        return getDelegate().getSqlAsOfIndexMaxMasterBp();
    }

    @Override
    public int getSqlAsOfIndexPostingMaxMasterBp() {
        return getDelegate().getSqlAsOfIndexPostingMaxMasterBp();
    }

    @Override
    public int getSqlAsOfMultiKeyFastMaxBackScanPct() {
        return getDelegate().getSqlAsOfMultiKeyFastMaxBackScanPct();
    }

    @Override
    public int getSqlAsOfMultiKeyFastMaxMasterBp() {
        return getDelegate().getSqlAsOfMultiKeyFastMaxMasterBp();
    }

    @Override
    public int getSqlAsOfMemoizedDenseRunThreshold() {
        return getDelegate().getSqlAsOfMemoizedDenseRunThreshold();
    }

    @Override
    public int getQueryRegistryPoolSize() {
        return getDelegate().getQueryRegistryPoolSize();
    }

    @Override
    public int getQwpEgressForcedZstdLevel() {
        return getDelegate().getQwpEgressForcedZstdLevel();
    }

    @Override
    public int getQwpEgressSymbolDenseMaxKeys() {
        return getDelegate().getQwpEgressSymbolDenseMaxKeys();
    }

    @Override
    public @NotNull QwpServerInfoProvider getQwpServerInfoProvider() {
        return getDelegate().getQwpServerInfoProvider();
    }

    @Override
    public int getReaderPoolMaxSegments() {
        return getDelegate().getReaderPoolMaxSegments();
    }

    @Override
    public int getRecentWriteTrackerCapacity() {
        return getDelegate().getRecentWriteTrackerCapacity();
    }

    @Override
    public int getRenameTableModelPoolCapacity() {
        return getDelegate().getRenameTableModelPoolCapacity();
    }

    @Override
    public int getRepeatMigrationsFromVersion() {
        return getDelegate().getRepeatMigrationsFromVersion();
    }

    @Override
    public int getRmdirMaxDepth() {
        return getDelegate().getRmdirMaxDepth();
    }

    @Override
    public int getRndFunctionMemoryMaxPages() {
        return getDelegate().getRndFunctionMemoryMaxPages();
    }

    @Override
    public int getRndFunctionMemoryPageSize() {
        return getDelegate().getRndFunctionMemoryPageSize();
    }

    @Override
    public boolean getSampleByDefaultAlignmentCalendar() {
        return getDelegate().getSampleByDefaultAlignmentCalendar();
    }

    @Override
    public int getSampleByFillSortStrategy() {
        return getDelegate().getSampleByFillSortStrategy();
    }

    @Override
    public int getSampleByIndexSearchPageSize() {
        return getDelegate().getSampleByIndexSearchPageSize();
    }

    @Override
    public long getSequencerCheckInterval() {
        return getDelegate().getSequencerCheckInterval();
    }

    @Override
    public long getSequencerCheckMinInterval() {
        return getDelegate().getSequencerCheckMinInterval();
    }

    @Override
    public @NotNull CharSequence getSnapshotInstanceId() {
        return getDelegate().getSnapshotInstanceId();
    }

    @Override
    public long getSpinLockTimeout() {
        return getDelegate().getSpinLockTimeout();
    }

    @Override
    public int getSqlAsOfJoinLookAhead() {
        return getDelegate().getSqlAsOfJoinLookAhead();
    }

    @Override
    public int getSqlAsOfJoinMapEvacuationThreshold() {
        return getDelegate().getSqlAsOfJoinMapEvacuationThreshold();
    }

    @Override
    public int getSqlAsOfJoinShortCircuitCacheCapacity() {
        return getDelegate().getSqlAsOfJoinShortCircuitCacheCapacity();
    }

    @Override
    public int getSqlCharacterStoreCapacity() {
        return getDelegate().getSqlCharacterStoreCapacity();
    }

    @Override
    public int getSqlCharacterStoreSequencePoolCapacity() {
        return getDelegate().getSqlCharacterStoreSequencePoolCapacity();
    }

    @Override
    public int getSqlColumnPoolCapacity() {
        return getDelegate().getSqlColumnPoolCapacity();
    }

    @Override
    public int getSqlCompilerPoolCapacity() {
        return getDelegate().getSqlCompilerPoolCapacity();
    }

    @Override
    public int getSqlCopyBufferSize() {
        return getDelegate().getSqlCopyBufferSize();
    }

    @Override
    public int getSqlCopyExportQueueCapacity() {
        return getDelegate().getSqlCopyExportQueueCapacity();
    }

    @Override
    public CharSequence getSqlCopyExportRoot() {
        return getDelegate().getSqlCopyExportRoot();
    }

    @Override
    public CharSequence getSqlCopyInputRoot() {
        return getDelegate().getSqlCopyInputRoot();
    }

    @Override
    public CharSequence getSqlCopyInputWorkRoot() {
        return getDelegate().getSqlCopyInputWorkRoot();
    }

    @Override
    public int getSqlCopyLogRetentionDays() {
        return getDelegate().getSqlCopyLogRetentionDays();
    }

    @Override
    public long getSqlCopyMaxIndexChunkSize() {
        return getDelegate().getSqlCopyMaxIndexChunkSize();
    }

    @Override
    public int getSqlCopyQueueCapacity() {
        return getDelegate().getSqlCopyQueueCapacity();
    }

    @Override
    public int getSqlDistinctTimestampKeyCapacity() {
        return getDelegate().getSqlDistinctTimestampKeyCapacity();
    }

    @Override
    public double getSqlDistinctTimestampLoadFactor() {
        return getDelegate().getSqlDistinctTimestampLoadFactor();
    }

    @Override
    public int getSqlExpressionPoolCapacity() {
        return getDelegate().getSqlExpressionPoolCapacity();
    }

    @Override
    public double getSqlFastMapLoadFactor() {
        return getDelegate().getSqlFastMapLoadFactor();
    }

    @Override
    public int getSqlHashJoinLightValueMaxPages() {
        return getDelegate().getSqlHashJoinLightValueMaxPages();
    }

    @Override
    public int getSqlHashJoinLightValuePageSize() {
        return getDelegate().getSqlHashJoinLightValuePageSize();
    }

    @Override
    public int getSqlHashJoinValueMaxPages() {
        return getDelegate().getSqlHashJoinValueMaxPages();
    }

    @Override
    public int getSqlHashJoinValuePageSize() {
        return getDelegate().getSqlHashJoinValuePageSize();
    }

    @Override
    public long getSqlHorizonJoinBwdScanAbsoluteThreshold() {
        return getDelegate().getSqlHorizonJoinBwdScanAbsoluteThreshold();
    }

    @Override
    public long getSqlHorizonJoinBwdScanMinGap() {
        return getDelegate().getSqlHorizonJoinBwdScanMinGap();
    }

    @Override
    public long getSqlHorizonJoinBwdScanSwitchFactor() {
        return getDelegate().getSqlHorizonJoinBwdScanSwitchFactor();
    }

    @Override
    public int getSqlHorizonJoinMaxOffsets() {
        return getDelegate().getSqlHorizonJoinMaxOffsets();
    }

    @Override
    public int getSqlIndexKeyMajorMaxKeys() {
        return getDelegate().getSqlIndexKeyMajorMaxKeys();
    }

    @Override
    public long getSqlIndexKeyMajorMaxPartitionPasses() {
        return getDelegate().getSqlIndexKeyMajorMaxPartitionPasses();
    }

    @Override
    public int getSqlIndexScanPageFrameMaxRows() {
        return getDelegate().getSqlIndexScanPageFrameMaxRows();
    }

    @Override
    public int getSqlIntervalIncrementalMergeThreshold() {
        return getDelegate().getSqlIntervalIncrementalMergeThreshold();
    }

    @Override
    public int getSqlIntervalMaxBracketDepth() {
        return getDelegate().getSqlIntervalMaxBracketDepth();
    }

    @Override
    public int getSqlIntervalMaxIntervalsAfterMerge() {
        return getDelegate().getSqlIntervalMaxIntervalsAfterMerge();
    }

    @Override
    public int getSqlJitBindVarsMemoryMaxPages() {
        return getDelegate().getSqlJitBindVarsMemoryMaxPages();
    }

    @Override
    public int getSqlJitBindVarsMemoryPageSize() {
        return getDelegate().getSqlJitBindVarsMemoryPageSize();
    }

    @Override
    public int getSqlJitIRMemoryMaxPages() {
        return getDelegate().getSqlJitIRMemoryMaxPages();
    }

    @Override
    public int getSqlJitIRMemoryPageSize() {
        return getDelegate().getSqlJitIRMemoryPageSize();
    }

    @Override
    public int getSqlJitMaxInListSizeThreshold() {
        return getDelegate().getSqlJitMaxInListSizeThreshold();
    }

    @Override
    public int getSqlSymbolInBitsetMaxKeys() {
        return getDelegate().getSqlSymbolInBitsetMaxKeys();
    }

    @Override
    public int getSqlJitMode() {
        return getDelegate().getSqlJitMode();
    }

    @Override
    public int getSqlJoinContextPoolCapacity() {
        return getDelegate().getSqlJoinContextPoolCapacity();
    }

    @Override
    public int getSqlJoinMetadataMaxResizes() {
        return getDelegate().getSqlJoinMetadataMaxResizes();
    }

    @Override
    public int getSqlJoinMetadataPageSize() {
        return getDelegate().getSqlJoinMetadataPageSize();
    }

    @Override
    public int getSqlJoinSymbolTranslationCacheCapacity() {
        return getDelegate().getSqlJoinSymbolTranslationCacheCapacity();
    }

    @Override
    public long getSqlLatestByRowCount() {
        return getDelegate().getSqlLatestByRowCount();
    }

    @Override
    public int getSqlLexerPoolCapacity() {
        return getDelegate().getSqlLexerPoolCapacity();
    }

    @Override
    public int getSqlMapMaxPages() {
        return getDelegate().getSqlMapMaxPages();
    }

    @Override
    public int getSqlMapMaxResizes() {
        return getDelegate().getSqlMapMaxResizes();
    }

    @Override
    public int getSqlMaxGroupingSets() {
        return getDelegate().getSqlMaxGroupingSets();
    }

    @Override
    public int getSqlMaxNegativeLimit() {
        return getDelegate().getSqlMaxNegativeLimit();
    }

    @Override
    public int getSqlModelPoolCapacity() {
        return getDelegate().getSqlModelPoolCapacity();
    }

    @Override
    public int getSqlPageFrameMaxRows() {
        return getDelegate().getSqlPageFrameMaxRows();
    }

    @Override
    public int getSqlPageFrameMinRows() {
        return getDelegate().getSqlPageFrameMinRows();
    }

    @Override
    public int getSqlParallelFilterDispatchLimit() {
        return getDelegate().getSqlParallelFilterDispatchLimit();
    }

    @Override
    public double getSqlParallelFilterPreTouchThreshold() {
        return getDelegate().getSqlParallelFilterPreTouchThreshold();
    }

    @Override
    public long getSqlParallelHashJoinGroupByBuildParallelMinRows() {
        return getDelegate().getSqlParallelHashJoinGroupByBuildParallelMinRows();
    }

    @Override
    public long getSqlParallelHashJoinGroupByBuildRowsPerPartition() {
        return getDelegate().getSqlParallelHashJoinGroupByBuildRowsPerPartition();
    }

    @Override
    public long getSqlParallelHashJoinGroupByPayloadCopyMaxSize() {
        return getDelegate().getSqlParallelHashJoinGroupByPayloadCopyMaxSize();
    }

    @Override
    public double getSqlParallelHashJoinGroupByPayloadCopyMinProbeRatio() {
        return getDelegate().getSqlParallelHashJoinGroupByPayloadCopyMinProbeRatio();
    }

    @Override
    public double getSqlParallelHashJoinGroupByPayloadCopyParallelMinProbeRatio() {
        return getDelegate().getSqlParallelHashJoinGroupByPayloadCopyParallelMinProbeRatio();
    }

    @Override
    public long getSqlParallelWorkStealingSpinTimeout() {
        return getDelegate().getSqlParallelWorkStealingSpinTimeout();
    }

    @Override
    public int getSqlParallelWorkStealingThreshold() {
        return getDelegate().getSqlParallelWorkStealingThreshold();
    }

    @Override
    public long getSqlParquetCacheMemorySize() {
        return getDelegate().getSqlParquetCacheMemorySize();
    }

    @Override
    public int getSqlPivotMaxProducedColumns() {
        return getDelegate().getSqlPivotMaxProducedColumns();
    }

    @Override
    public int getSqlSmallMapKeyCapacity() {
        return getDelegate().getSqlSmallMapKeyCapacity();
    }

    @Override
    public long getSqlSmallMapPageSize() {
        return getDelegate().getSqlSmallMapPageSize();
    }

    @Override
    public int getSqlSmallPageFrameMaxRows() {
        return getDelegate().getSqlSmallPageFrameMaxRows();
    }

    @Override
    public int getSqlSmallPageFrameMinRows() {
        return getDelegate().getSqlSmallPageFrameMinRows();
    }

    @Override
    public long getSqlSortEncodedParallelThreshold() {
        return getDelegate().getSqlSortEncodedParallelThreshold();
    }

    @Override
    public int getSqlSortKeyMaterializationThreshold() {
        return getDelegate().getSqlSortKeyMaterializationThreshold();
    }

    @Override
    public long getSqlSortKeyMaxBytes() {
        return getDelegate().getSqlSortKeyMaxBytes();
    }

    @Override
    public long getSqlSortKeyPageSize() {
        return getDelegate().getSqlSortKeyPageSize();
    }

    @Override
    public long getSqlSortLightValueMaxBytes() {
        return getDelegate().getSqlSortLightValueMaxBytes();
    }

    @Override
    public long getSqlSortLightValuePageSize() {
        return getDelegate().getSqlSortLightValuePageSize();
    }

    @Override
    public long getSqlSortValueMaxBytes() {
        return getDelegate().getSqlSortValueMaxBytes();
    }

    @Override
    public long getSqlParallelWindowMaxKeyRows() {
        return getDelegate().getSqlParallelWindowMaxKeyRows();
    }

    @Override
    public int getSqlParallelWindowMaxRounds() {
        return getDelegate().getSqlParallelWindowMaxRounds();
    }

    @Override
    public long getSqlParallelWindowMinRows() {
        return getDelegate().getSqlParallelWindowMinRows();
    }

    @Override
    public long getSqlParallelWindowPrefixRows() {
        return getDelegate().getSqlParallelWindowPrefixRows();
    }

    @Override
    public long getSqlParallelWindowRoundRows() {
        return getDelegate().getSqlParallelWindowRoundRows();
    }

    @Override
    public long getSqlParallelWindowTaskRows() {
        return getDelegate().getSqlParallelWindowTaskRows();
    }

    @Override
    public int getSqlSortValuePageSize() {
        return getDelegate().getSqlSortValuePageSize();
    }

    @Override
    public int getSqlUnorderedMapMaxEntrySize() {
        return getDelegate().getSqlUnorderedMapMaxEntrySize();
    }

    @Override
    public long getSqlWindowCacheMaxBytes() {
        return getDelegate().getSqlWindowCacheMaxBytes();
    }

    @Override
    public String getSqlWindowCacheMaxPagesConfigKey() {
        return getDelegate().getSqlWindowCacheMaxPagesConfigKey();
    }

    @Override
    public int getSqlWindowCacheMaxPagesResolved() {
        return getDelegate().getSqlWindowCacheMaxPagesResolved();
    }

    @Override
    public int getSqlWindowInitialRangeBufferSize() {
        return getDelegate().getSqlWindowInitialRangeBufferSize();
    }

    @Override
    public int getSqlWindowMaxRecursion() {
        return getDelegate().getSqlWindowMaxRecursion();
    }

    @Override
    public long getSqlWindowRowIdMaxBytes() {
        return getDelegate().getSqlWindowRowIdMaxBytes();
    }

    @Override
    public int getSqlWindowRowIdPageSize() {
        return getDelegate().getSqlWindowRowIdPageSize();
    }

    @Override
    public int getSqlWindowStoreMaxPages() {
        return getDelegate().getSqlWindowStoreMaxPages();
    }

    @Override
    public int getSqlWindowStorePageSize() {
        return getDelegate().getSqlWindowStorePageSize();
    }

    @Override
    public long getSqlWindowTreeKeyMaxBytes() {
        return getDelegate().getSqlWindowTreeKeyMaxBytes();
    }

    @Override
    public int getSqlWindowTreeKeyPageSize() {
        return getDelegate().getSqlWindowTreeKeyPageSize();
    }

    @Override
    public int getStrFunctionMaxBufferLength() {
        return getDelegate().getStrFunctionMaxBufferLength();
    }

    @Override
    public long getSubsampleMaxRows() {
        return getDelegate().getSubsampleMaxRows();
    }

    @Override
    public long getSymbolCacheMaxSize() {
        return getDelegate().getSymbolCacheMaxSize();
    }

    @Override
    public int getSymbolPatternIndexThreshold() {
        return getDelegate().getSymbolPatternIndexThreshold();
    }

    @Override
    public long getSymbolTableMaxAllocationPageSize() {
        return getDelegate().getSymbolTableMaxAllocationPageSize();
    }

    @Override
    public long getSymbolTableMinAllocationPageSize() {
        return getDelegate().getSymbolTableMinAllocationPageSize();
    }

    @Override
    public long getSystemDataAppendPageSize() {
        return getDelegate().getSystemDataAppendPageSize();
    }

    @Override
    public int getSystemO3ColumnMemorySize() {
        return getDelegate().getSystemO3ColumnMemorySize();
    }

    @Override
    public @NotNull CharSequence getSystemTableNamePrefix() {
        return getDelegate().getSystemTableNamePrefix();
    }

    @Override
    public long getSystemWalDataAppendPageSize() {
        return getDelegate().getSystemWalDataAppendPageSize();
    }

    @Override
    public long getSystemWalEventAppendPageSize() {
        return getDelegate().getSystemWalEventAppendPageSize();
    }

    @Override
    public long getTableRegistryAutoReloadFrequency() {
        return getDelegate().getTableRegistryAutoReloadFrequency();
    }

    @Override
    public int getTableRegistryCompactionThreshold() {
        return getDelegate().getTableRegistryCompactionThreshold();
    }

    @Override
    public long getTableStorageCacheTTL() {
        return getDelegate().getTableStorageCacheTTL();
    }

    @Override
    public @NotNull TelemetryConfiguration getTelemetryConfiguration() {
        return getDelegate().getTelemetryConfiguration();
    }

    @Override
    public CharSequence getTempRenamePendingTablePrefix() {
        return getDelegate().getTempRenamePendingTablePrefix();
    }

    @Override
    public @NotNull TextConfiguration getTextConfiguration() {
        return getDelegate().getTextConfiguration();
    }

    @Override
    public int getTimerShardCount() {
        return getDelegate().getTimerShardCount();
    }

    @Override
    public int getTxnScoreboardEntryCount() {
        return getDelegate().getTxnScoreboardEntryCount();
    }

    @Override
    public int getUnorderedPageFrameReduceQueueCapacity() {
        return getDelegate().getUnorderedPageFrameReduceQueueCapacity();
    }

    @Override
    public int getVectorAggregateQueueCapacity() {
        return getDelegate().getVectorAggregateQueueCapacity();
    }

    @Override
    public long getViewCompileBusyRetryTimeout() {
        return getDelegate().getViewCompileBusyRetryTimeout();
    }

    @Override
    public int getViewLexerPoolCapacity() {
        return getDelegate().getViewLexerPoolCapacity();
    }

    @Override
    public int getViewWalWriterPoolMaxSegments() {
        return getDelegate().getViewWalWriterPoolMaxSegments();
    }

    @Override
    public @NotNull VolumeDefinitions getVolumeDefinitions() {
        return getDelegate().getVolumeDefinitions();
    }

    @Override
    public long getWalApplyBlockMaxRows() {
        return getDelegate().getWalApplyBlockMaxRows();
    }

    @Override
    public int getWalApplyBlockMemoryPercent() {
        return getDelegate().getWalApplyBlockMemoryPercent();
    }

    @Override
    public long getWalApplyBlockSize() {
        return getDelegate().getWalApplyBlockSize();
    }

    @Override
    public int getWalApplyLookAheadTransactionCount() {
        return getDelegate().getWalApplyLookAheadTransactionCount();
    }

    @Override
    public long getWalApplyMemoryLimitBytes() {
        return getDelegate().getWalApplyMemoryLimitBytes();
    }

    @Override
    public ObjHashSet<String> getWalApplySuspendedTables() {
        return getDelegate().getWalApplySuspendedTables();
    }

    @Override
    public boolean isWalApplySuspendedWriteDenied() {
        return getDelegate().isWalApplySuspendedWriteDenied();
    }

    @Override
    public long getWalApplyTableTimeQuota() {
        return getDelegate().getWalApplyTableTimeQuota();
    }

    @Override
    public int getWalApplyWorkerCount() {
        return getDelegate().getWalApplyWorkerCount();
    }

    @Override
    public long getWalDataAppendPageSize() {
        return getDelegate().getWalDataAppendPageSize();
    }

    @Override
    public boolean getWalEnabledDefault() {
        return getDelegate().getWalEnabledDefault();
    }

    @Override
    public long getWalEventAppendPageSize() {
        return getDelegate().getWalEventAppendPageSize();
    }

    @Override
    public double getWalLagRowsMultiplier() {
        return getDelegate().getWalLagRowsMultiplier();
    }

    @Override
    public long getWalMaxLagSize() {
        return getDelegate().getWalMaxLagSize();
    }

    @Override
    public int getWalMaxLagTxnCount() {
        return getDelegate().getWalMaxLagTxnCount();
    }

    @Override
    public int getWalMaxSegmentFileDescriptorsCache() {
        return getDelegate().getWalMaxSegmentFileDescriptorsCache();
    }

    @Override
    public long getWalPurgeInterval() {
        return getDelegate().getWalPurgeInterval();
    }

    @Override
    public int getWalPurgeWaitBeforeDelete() {
        return getDelegate().getWalPurgeWaitBeforeDelete();
    }

    @Override
    public int getWalRecreateDistressedSequencerAttempts() {
        return getDelegate().getWalRecreateDistressedSequencerAttempts();
    }

    @Override
    public long getWalSegmentRolloverRowCount() {
        return getDelegate().getWalSegmentRolloverRowCount();
    }

    @Override
    public long getWalSegmentRolloverSize() {
        return getDelegate().getWalSegmentRolloverSize();
    }

    @Override
    public int getWalTxnNotificationQueueCapacity() {
        return getDelegate().getWalTxnNotificationQueueCapacity();
    }

    @Override
    public int getWalWriterMadviseMode() {
        return getDelegate().getWalWriterMadviseMode();
    }

    @Override
    public int getWalWriterPoolMaxSegments() {
        return getDelegate().getWalWriterPoolMaxSegments();
    }

    @Override
    public int getWindowColumnPoolCapacity() {
        return getDelegate().getWindowColumnPoolCapacity();
    }

    @Override
    public int getWithClauseModelPoolCapacity() {
        return getDelegate().getWithClauseModelPoolCapacity();
    }

    @Override
    public long getWorkStealTimeoutNanos() {
        return getDelegate().getWorkStealTimeoutNanos();
    }

    @Override
    public long getWriteBackOffTimeoutOnMemPressureMs() {
        return getDelegate().getWriteBackOffTimeoutOnMemPressureMs();
    }

    @Override
    public long getWriterAsyncCommandBusyWaitTimeout() {
        return getDelegate().getWriterAsyncCommandBusyWaitTimeout();
    }

    @Override
    public long getWriterAsyncCommandMaxTimeout() {
        return getDelegate().getWriterAsyncCommandMaxTimeout();
    }

    @Override
    public int getWriterCommandQueueCapacity() {
        return getDelegate().getWriterCommandQueueCapacity();
    }

    @Override
    public long getWriterCommandQueueSlotSize() {
        return getDelegate().getWriterCommandQueueSlotSize();
    }

    @Override
    public int getWriterFileOpenOpts() {
        return getDelegate().getWriterFileOpenOpts();
    }

    @Override
    public int getWriterTickRowsCountMod() {
        return getDelegate().getWriterTickRowsCountMod();
    }

    @Override
    public boolean isAdaptiveEpochColumnSyncBatched() {
        return getDelegate().isAdaptiveEpochColumnSyncBatched();
    }

    @Override
    public boolean isAllPartitionOperationsAllowed() {
        return getDelegate().isAllPartitionOperationsAllowed();
    }

    @Override
    public boolean isWalCommitWritebackDrainEnabled() {
        return getDelegate().isWalCommitWritebackDrainEnabled();
    }

    @Override
    public boolean isCairoMetadataCacheSnapshotOrdered() {
        return getDelegate().isCairoMetadataCacheSnapshotOrdered();
    }

    @Override
    public boolean isCairoSqlLegacyUnionColumnPropagation() {
        return getDelegate().isCairoSqlLegacyUnionColumnPropagation();
    }

    @Override
    public boolean isCheckpointRecoveryEnabled() {
        return getDelegate().isCheckpointRecoveryEnabled();
    }

    @Override
    public boolean isColumnAliasExpressionEnabled() {
        return getDelegate().isColumnAliasExpressionEnabled();
    }

    @Override
    public boolean isCommitModeAdaptiveDowngrade() {
        return getDelegate().isCommitModeAdaptiveDowngrade();
    }

    @Override
    public boolean isCopierChunkedEnabled() {
        return getDelegate().isCopierChunkedEnabled();
    }

    @Override
    public boolean isDebugWriterInvariantCheckEnabled() {
        return getDelegate().isDebugWriterInvariantCheckEnabled();
    }

    @Override
    public boolean isDevModeEnabled() {
        return getDelegate().isDevModeEnabled();
    }

    @Override
    public boolean isGroupByPresizeEnabled() {
        return getDelegate().isGroupByPresizeEnabled();
    }

    @Override
    public boolean isIOURingEnabled() {
        return getDelegate().isIOURingEnabled();
    }

    @Override
    public boolean isLiveViewCheckpointAdaptiveCadenceEnabled() {
        return getDelegate().isLiveViewCheckpointAdaptiveCadenceEnabled();
    }

    @Override
    public boolean isLiveViewCheckpointRepairIsolatedRuntimeEnabled() {
        return getDelegate().isLiveViewCheckpointRepairIsolatedRuntimeEnabled();
    }

    @Override
    public boolean isLiveViewCheckpointRepairKeyedReplayEnabled() {
        return getDelegate().isLiveViewCheckpointRepairKeyedReplayEnabled();
    }

    @Override
    public boolean isLiveViewCheckpointRepairOpenSegmentKeyedReplayEnabled() {
        return getDelegate().isLiveViewCheckpointRepairOpenSegmentKeyedReplayEnabled();
    }

    @Override
    public boolean isLiveViewCheckpointRepairPerSegmentEnabled() {
        return getDelegate().isLiveViewCheckpointRepairPerSegmentEnabled();
    }

    @Override
    public boolean isLiveViewCheckpointRepairSegmentYieldEnabled() {
        return getDelegate().isLiveViewCheckpointRepairSegmentYieldEnabled();
    }

    @Override
    public boolean isLiveViewCheckpointRepairSparsePublicationEnabled() {
        return getDelegate().isLiveViewCheckpointRepairSparsePublicationEnabled();
    }

    @Override
    public boolean isLiveViewEnabled() {
        return getDelegate().isLiveViewEnabled();
    }

    @Override
    public boolean isLiveViewRebuildRestatementGuardEnabled() {
        return getDelegate().isLiveViewRebuildRestatementGuardEnabled();
    }

    @Override
    public boolean isMatViewCoveringIndexEnabled() {
        return getDelegate().isMatViewCoveringIndexEnabled();
    }

    @Override
    public boolean isMatViewEnabled() {
        return getDelegate().isMatViewEnabled();
    }

    @Override
    public boolean isMatViewParallelSqlEnabled() {
        return getDelegate().isMatViewParallelSqlEnabled();
    }

    @Override
    public boolean isMatViewRefreshBlocked(CharSequence viewName) {
        return getDelegate().isMatViewRefreshBlocked(viewName);
    }

    @Override
    public boolean isMatViewRefreshMissingWalFilesFatal() {
        return getDelegate().isMatViewRefreshMissingWalFilesFatal();
    }

    @Override
    public boolean isMatViewRowExpiryCleanupEnabled() {
        return getDelegate().isMatViewRowExpiryCleanupEnabled();
    }

    @Override
    public boolean isMultiKeyDedupEnabled() {
        return getDelegate().isMultiKeyDedupEnabled();
    }

    @Override
    public boolean isO3PartitionMergeAppendEnabled() {
        return getDelegate().isO3PartitionMergeAppendEnabled();
    }

    @Override
    public boolean isO3QuickSortEnabled() {
        return getDelegate().isO3QuickSortEnabled();
    }

    @Override
    public boolean isParallelIndexingEnabled() {
        return getDelegate().isParallelIndexingEnabled();
    }

    @Override
    public boolean isParquetExportRawArrayEncoding() {
        return getDelegate().isParquetExportRawArrayEncoding();
    }

    @Override
    public boolean isParquetExportStatisticsEnabled() {
        return getDelegate().isParquetExportStatisticsEnabled();
    }

    @Override
    public boolean isPartitionEncoderParquetRawArrayEncoding() {
        return getDelegate().isPartitionEncoderParquetRawArrayEncoding();
    }

    @Override
    public boolean isPartitionEncoderParquetStatisticsEnabled() {
        return getDelegate().isPartitionEncoderParquetStatisticsEnabled();
    }

    @Override
    public boolean isPartitionO3OverwriteControlEnabled() {
        return getDelegate().isPartitionO3OverwriteControlEnabled();
    }

    @Override
    public boolean isPostingIndexAutoIncludeTimestamp() {
        return getDelegate().isPostingIndexAutoIncludeTimestamp();
    }

    @Override
    public boolean isQueryTracingEnabled() {
        return getDelegate().isQueryTracingEnabled();
    }

    @Override
    public boolean isReadOnlyInstance() {
        return getDelegate().isReadOnlyInstance();
    }

    @Override
    public boolean isSqlDistinctGroupByRewriteEnabled() {
        return getDelegate().isSqlDistinctGroupByRewriteEnabled();
    }

    @Override
    public boolean isSqlLatestOnHoistEnabled() {
        return getDelegate().isSqlLatestOnHoistEnabled();
    }

    @Override
    public boolean isSqlJitDebugEnabled() {
        return getDelegate().isSqlJitDebugEnabled();
    }

    @Override
    public boolean isSqlJitSymbolInBitsetEnabled() {
        return getDelegate().isSqlJitSymbolInBitsetEnabled();
    }

    @Override
    public boolean isSqlAsOfJoinVirtualKeyEnabled() {
        return getDelegate().isSqlAsOfJoinVirtualKeyEnabled();
    }

    @Override
    public boolean isSqlJitScalarSubQueryEnabled() {
        return getDelegate().isSqlJitScalarSubQueryEnabled();
    }

    @Override
    public boolean isSqlJitSymbolEmptyConstantEnabled() {
        return getDelegate().isSqlJitSymbolEmptyConstantEnabled();
    }

    @Override
    public boolean isSqlSymbolInBitsetEnabled() {
        return getDelegate().isSqlSymbolInBitsetEnabled();
    }

    @Override
    public boolean isSqlLatestByJitEnabled() {
        return getDelegate().isSqlLatestByJitEnabled();
    }

    @Override
    public boolean isSqlOrderBySortEnabled() {
        return getDelegate().isSqlOrderBySortEnabled();
    }

    @Override
    public boolean isSqlParallelFilterEnabled() {
        return getDelegate().isSqlParallelFilterEnabled();
    }

    @Override
    public boolean isSqlParallelGroupByBatchKernelsEnabled() {
        return getDelegate().isSqlParallelGroupByBatchKernelsEnabled();
    }

    @Override
    public double getSqlIndexScanChoiceMaxSelectivity() {
        return getDelegate().getSqlIndexScanChoiceMaxSelectivity();
    }

    @Override
    public double getSqlCoveringScanChoiceMaxSelectivity() {
        return getDelegate().getSqlCoveringScanChoiceMaxSelectivity();
    }

    @Override
    public double getSqlCoveringGroupByScanChoiceMaxSelectivity() {
        return getDelegate().getSqlCoveringGroupByScanChoiceMaxSelectivity();
    }

    @Override
    public double getSqlCoveringMultiKeyScanChoiceMaxSelectivity() {
        return getDelegate().getSqlCoveringMultiKeyScanChoiceMaxSelectivity();
    }

    @Override
    public int getSqlParallelIndexGroupByFrameRows() {
        return getDelegate().getSqlParallelIndexGroupByFrameRows();
    }

    @Override
    public long getSqlParallelCoveringFrameRows() {
        return getDelegate().getSqlParallelCoveringFrameRows();
    }

    @Override
    public long getSqlParallelCoveringLocalMaxRows() {
        return getDelegate().getSqlParallelCoveringLocalMaxRows();
    }

    @Override
    public boolean isSqlParallelFrameDispatchEnabled() {
        return getDelegate().isSqlParallelFrameDispatchEnabled();
    }

    @Override
    public long getSqlParallelIndexGroupByTaskRows() {
        return getDelegate().getSqlParallelIndexGroupByTaskRows();
    }

    @Override
    public boolean isSqlIndexScanChoiceEnabled() {
        return getDelegate().isSqlIndexScanChoiceEnabled();
    }

    @Override
    public boolean isSqlParallelIndexGroupByEnabled() {
        return getDelegate().isSqlParallelIndexGroupByEnabled();
    }

    @Override
    public boolean isSqlDistinctGroupByKeyPruningEnabled() {
        return getDelegate().isSqlDistinctGroupByKeyPruningEnabled();
    }

    @Override
    public boolean isSqlParallelApproxPercentileEnabled() {
        return getDelegate().isSqlParallelApproxPercentileEnabled();
    }

    @Override
    public boolean isSqlParallelGroupByEnabled() {
        return getDelegate().isSqlParallelGroupByEnabled();
    }

    @Override
    public boolean isSqlPivotFuseSourceEnabled() {
        return getDelegate().isSqlPivotFuseSourceEnabled();
    }

    @Override
    public boolean isSqlParallelHashJoinGroupByEnabled() {
        return getDelegate().isSqlParallelHashJoinGroupByEnabled();
    }

    @Override
    public boolean isSqlParallelHashJoinProbeEnabled() {
        return getDelegate().isSqlParallelHashJoinProbeEnabled();
    }

    @Override
    public boolean isSqlParallelHashJoinProbeUniqueBuildAssumed() {
        return getDelegate().isSqlParallelHashJoinProbeUniqueBuildAssumed();
    }

    @Override
    public boolean isSqlParallelHorizonJoinEnabled() {
        return getDelegate().isSqlParallelHorizonJoinEnabled();
    }

    @Override
    public boolean isSqlParallelReadParquetEnabled() {
        return getDelegate().isSqlParallelReadParquetEnabled();
    }

    @Override
    public boolean isSqlParallelTopKEnabled() {
        return getDelegate().isSqlParallelTopKEnabled();
    }

    @Override
    public boolean isSqlParallelWindowEnabled() {
        return getDelegate().isSqlParallelWindowEnabled();
    }

    @Override
    public boolean isSqlParallelWindowMinMaxRewriteEnabled() {
        return getDelegate().isSqlParallelWindowMinMaxRewriteEnabled();
    }

    @Override
    public boolean isSqlParallelWindowJoinEnabled() {
        return getDelegate().isSqlParallelWindowJoinEnabled();
    }

    @Override
    public boolean isSqlParallelAsOfJoinEnabled() {
        return getDelegate().isSqlParallelAsOfJoinEnabled();
    }

    @Override
    public boolean isSqlParallelWindowKeyRunsEnabled() {
        return getDelegate().isSqlParallelWindowKeyRunsEnabled();
    }

    @Override
    public boolean isSqlParallelWindowChainEnabled() {
        return getDelegate().isSqlParallelWindowChainEnabled();
    }

    @Override
    public boolean isSqlParallelWindowShardEnabled() {
        return getDelegate().isSqlParallelWindowShardEnabled();
    }

    @Override
    public boolean isSqlParquetRowGroupPruningEnabled() {
        return getDelegate().isSqlParquetRowGroupPruningEnabled();
    }

    @Override
    public boolean isSqlStreamGroupByEnabled() {
        return getDelegate().isSqlStreamGroupByEnabled();
    }

    @Override
    public boolean isSqlWindowCachedLightEnabled() {
        return getDelegate().isSqlWindowCachedLightEnabled();
    }

    @Override
    public boolean isSqlWindowMapFusionEnabled() {
        return getDelegate().isSqlWindowMapFusionEnabled();
    }

    @Override
    public boolean isSymbolPatternIndexEnabled() {
        return getDelegate().isSymbolPatternIndexEnabled();
    }

    @Override
    public boolean isTableTypeConversionEnabled() {
        return getDelegate().isTableTypeConversionEnabled();
    }

    @Override
    public boolean isValidateSampleByFillType() {
        return getDelegate().isValidateSampleByFillType();
    }

    @Override
    public boolean isWalApplyEnabled() {
        return getDelegate().isWalApplyEnabled();
    }

    @Override
    public boolean isWalApplyParallelSqlEnabled() {
        return getDelegate().isWalApplyParallelSqlEnabled();
    }

    public boolean isWalSupported() {
        return getDelegate().isWalSupported();
    }

    @Override
    public boolean isWriterMixedIOEnabled() {
        return getDelegate().isWriterMixedIOEnabled();
    }

    @Override
    public boolean mangleTableDirNames() {
        return getDelegate().mangleTableDirNames();
    }

    @Override
    public int maxArrayElementCount() {
        return getDelegate().maxArrayElementCount();
    }

    @Override
    public DeltaCheckpoint newDeltaCheckpoint() {
        return getDelegate().newDeltaCheckpoint();
    }

    @Override
    public ParquetPartitionDecoder newParquetPartitionDecoder() {
        return getDelegate().newParquetPartitionDecoder();
    }

    @Override
    public PartitionDeltaWriter newPartitionDeltaWriter() {
        return getDelegate().newPartitionDeltaWriter();
    }

    @Override
    public PartitionFrameDecoder newPartitionFrameDecoder() {
        return getDelegate().newPartitionFrameDecoder();
    }

    @Override
    public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
        return getDelegate().newPartitionFrameStateFactory(tableToken);
    }

    @Override
    public AbstractTimestampFinder newTimestampFinder() {
        return getDelegate().newTimestampFinder();
    }

    public void setDelegate(CairoConfiguration delegate) {
        this.delegate.set(delegate);
    }

    @Override
    public boolean useWithinLatestByOptimisation() {
        return getDelegate().useWithinLatestByOptimisation();
    }

    protected CairoConfiguration getDelegate() {
        return delegate.get();
    }
}

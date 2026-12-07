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
import io.questdb.BuildInformationHolder;
import io.questdb.DefaultFactoryProvider;
import io.questdb.DefaultTelemetryConfiguration;
import io.questdb.FactoryProvider;
import io.questdb.Metrics;
import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.TelemetryConfiguration;
import io.questdb.VolumeDefinitions;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cutlass.text.DefaultTextConfiguration;
import io.questdb.cutlass.text.TextConfiguration;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.Numbers;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.datetime.nanotime.NanosecondClockImpl;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.function.LongSupplier;

import static io.questdb.std.datetime.DateLocaleFactory.EN_LOCALE;

public class DefaultCairoConfiguration implements CairoConfiguration {
    private final BuildInformation buildInformation = new BuildInformationHolder();
    private final CharSequence checkpointRoot;
    private final SqlExecutionCircuitBreakerConfiguration circuitBreakerConfiguration = new DefaultSqlExecutionCircuitBreakerConfiguration();
    private final CharSequence confRoot;
    private final long databaseIdHi;
    private final long databaseIdLo;
    private final String dbRoot;
    private final LongSupplier importIDSupplier = () -> getRandom().nextPositiveLong();
    private final String installRoot;
    private final CharSequence legacyCheckpointRoot;
    private final DefaultTelemetryConfiguration telemetryConfiguration = new DefaultTelemetryConfiguration();
    private final TextConfiguration textConfiguration;
    private final VolumeDefinitions volumeDefinitions = new VolumeDefinitions();
    private final boolean writerMixedIOEnabled;

    public DefaultCairoConfiguration(CharSequence dbRoot) {
        this(dbRoot, null);
    }

    public DefaultCairoConfiguration(CharSequence dbRoot, CharSequence installRoot) {
        this.dbRoot = Chars.toString(dbRoot);
        this.installRoot = Chars.toString(installRoot);
        this.confRoot = PropServerConfiguration.rootSubdir(dbRoot, PropServerConfiguration.CONFIG_DIRECTORY);
        this.textConfiguration = new DefaultTextConfiguration(Chars.toString(confRoot));
        this.checkpointRoot = PropServerConfiguration.rootSubdir(dbRoot, TableUtils.CHECKPOINT_DIRECTORY);
        this.legacyCheckpointRoot = PropServerConfiguration.rootSubdir(dbRoot, TableUtils.LEGACY_CHECKPOINT_DIRECTORY);
        Rnd rnd = new Rnd(NanosecondClockImpl.INSTANCE.getTicks(), MicrosecondClockImpl.INSTANCE.getTicks());
        this.databaseIdLo = rnd.nextLong();
        this.databaseIdHi = rnd.nextLong();
        this.writerMixedIOEnabled = getFilesFacade().allowMixedIO(dbRoot);
    }

    @Override
    public boolean attachPartitionCopy() {
        return false;
    }

    @Override
    public boolean autoScaleSymbolCapacity() {
        return true;
    }

    @Override
    public double autoScaleSymbolCapacityThreshold() {
        return 0.8;
    }

    @Override
    public boolean cairoResourcePoolTracingEnabled() {
        return false;
    }

    @Override
    public boolean enableTestFactories() {
        return true;
    }

    @Override
    public boolean freeLeakedReaders() {
        // To override use overrides() system, the idea for the "false" here
        // is not to hide reader leaks and continue to get errors in tests if
        // the cursor leaves behind the reader. The need to override should be rare,
        // and only for testing the "supervisor" system itself.
        return false;
    }

    @Override
    public boolean getAllowTableRegistrySharedWrite() {
        return false;
    }

    @Override
    public boolean getAsyncMunmapEnabled() {
        return false;
    }

    @Override
    public @NotNull String getAttachPartitionSuffix() {
        return TableUtils.ATTACHABLE_DIR_MARKER;
    }

    @Override
    public int getBinaryEncodingMaxLength() {
        return 32768;
    }

    @Override
    public int getBindVariablePoolSize() {
        return 8;
    }

    @Override
    public @NotNull BuildInformation getBuildInformation() {
        return buildInformation;
    }

    @Override
    public boolean getCairoSqlLegacyOperatorPrecedence() {
        return false;
    }

    @Override
    public boolean getCheckpointRecoveryRebuildColumnIndexes() {
        return false;
    }

    @Override
    public int getCheckpointRecoveryThreadpoolMax() {
        return 12;
    }

    @Override
    public int getCheckpointRecoveryThreadpoolMin() {
        return 4;
    }

    @Override
    public @NotNull CharSequence getCheckpointRoot() {
        return checkpointRoot;
    }

    @Override
    public @NotNull SqlExecutionCircuitBreakerConfiguration getCircuitBreakerConfiguration() {
        return circuitBreakerConfiguration;
    }

    @Override
    public int getColumnAliasGeneratedMaxSize() {
        return 64;
    }

    @Override
    public int getColumnIndexerQueueCapacity() {
        return 1024;
    }

    @Override
    public int getColumnPurgeQueueCapacity() {
        return 64;
    }

    @Override
    public long getColumnPurgeRetryDelay() {
        return 10_000;
    }

    @Override
    public long getColumnPurgeRetryDelayLimit() {
        return 60_000_000;
    }

    @Override
    public double getColumnPurgeRetryDelayMultiplier() {
        return 2.0;
    }

    @Override
    public int getColumnPurgeTaskPoolCapacity() {
        return getColumnPurgeQueueCapacity();
    }

    @Override
    public long getCommitLatency() {
        return 30_000_000; // 30s
    }

    @Override
    public int getCommitMode() {
        return CommitMode.DEFAULT;
    }

    @Override
    public int getCompileViewModelPoolCapacity() {
        return 8;
    }

    @Override
    public @NotNull CharSequence getConfRoot() {
        return confRoot;
    }

    @Override
    public @NotNull LongSupplier getCopyIDSupplier() {
        return importIDSupplier;
    }

    @Override
    public int getCopyPoolCapacity() {
        return 16;
    }

    @Override
    public int getCountDistinctCapacity() {
        return 3;
    }

    @Override
    public double getCountDistinctLoadFactor() {
        return 0.7;
    }

    @Override
    public int getCreateAsSelectRetryCount() {
        return 5;
    }

    @Override
    public int getCreateTableColumnModelPoolCapacity() {
        return 32;
    }

    @Override
    public long getCreateTableModelBatchSize() {
        return 1_000_000;
    }

    @Override
    public long getDataAppendPageSize() {
        return 2 * 1024 * 1024;
    }

    @Override
    public long getDataIndexKeyAppendPageSize() {
        return Files.PAGE_SIZE;
    }

    @Override
    public long getDataIndexValueAppendPageSize() {
        return Files.ceilPageSize(1024 * 1024);
    }

    @Override
    public long getDatabaseIdHi() {
        return databaseIdHi;
    }

    @Override
    public long getDatabaseIdLo() {
        return databaseIdLo;
    }

    @Override
    public @NotNull CharSequence getDbDirectory() {
        return PropServerConfiguration.DB_DIRECTORY;
    }

    @Override
    public @Nullable String getDbLogName() {
        return null;
    }

    @Override
    public @NotNull String getDbRoot() {
        return dbRoot;
    }

    @Override
    public boolean getDebugWalApplyBlockFailureNoRetry() {
        return true;
    }

    @Override
    public int getDebugWalApplyMaxTxnBlockSize() {
        return Integer.MAX_VALUE;
    }

    @Override
    public @NotNull DateLocale getDefaultDateLocale() {
        return EN_LOCALE;
    }

    @Override
    public int getDefaultSeqPartTxnCount() {
        return 0;
    }

    @Override
    public boolean getDefaultSymbolCacheFlag() {
        return true;
    }

    @Override
    public int getDefaultSymbolCapacity() {
        return 128;
    }

    @Override
    public byte getDefaultSymbolIndexType() {
        return IndexType.BITMAP;
    }

    @Override
    public int getDetachedMkDirMode() {
        return 509;
    }

    @Override
    public int getExplainPoolCapacity() {
        return 32;
    }

    @Override
    public @NotNull FactoryProvider getFactoryProvider() {
        return DefaultFactoryProvider.INSTANCE;
    }

    @Override
    public boolean getFileDescriptorCacheEnabled() {
        return true;
    }

    @Override
    public int getFileOperationRetryCount() {
        return 30;
    }

    @Override
    public @NotNull FilesFacade getFilesFacade() {
        return FilesFacadeImpl.INSTANCE;
    }

    @Override
    public long getGroupByAllocatorDefaultChunkSize() {
        return 16 * 1024;
    }

    @Override
    public long getGroupByAllocatorMaxChunkSize() {
        return Numbers.SIZE_1GB;
    }

    @Override
    public int getGroupByBatchSize() {
        return 2048;
    }

    @Override
    public int getGroupByMapCapacity() {
        return 1024;
    }

    @Override
    public int getGroupByMergeShardQueueCapacity() {
        return 32;
    }

    @Override
    public long getGroupByParallelTopKThreshold() {
        return 5_000_000;
    }

    @Override
    public int getGroupByPoolCapacity() {
        return 1024;
    }

    @Override
    public long getGroupByPresizeMaxCapacity() {
        return 1_000_000;
    }

    @Override
    public long getGroupByPresizeMaxHeapSize() {
        return 128 * Numbers.SIZE_1MB;
    }

    @Override
    public int getGroupByShardingThreshold() {
        return 1000;
    }

    @Override
    public int getGroupByTopKQueueCapacity() {
        return 32;
    }

    @Override
    public int getIdGenerateBatchStep() {
        return 512;
    }

    @Override
    public long getIdleCheckInterval() {
        return 100;
    }

    @Override
    public int getInactiveReaderMaxOpenPartitions() {
        return 128;
    }

    @Override
    public long getInactiveReaderTTL() {
        return -10000;
    }

    @Override
    public long getInactiveViewWalWriterTTL() {
        return 30_000;
    }

    @Override
    public long getInactiveWalWriterTTL() {
        return 60_000;
    }

    @Override
    public long getInactiveWriterTTL() {
        return -10000;
    }

    @Override
    public int getIndexValueBlockSize() {
        return 256;
    }

    @Override
    public long getInsertModelBatchSize() {
        return 1_000_000;
    }

    @Override
    public int getInsertModelPoolCapacity() {
        return 8;
    }

    @Override
    public @NotNull String getInstallRoot() {
        if (installRoot == null) {
            throw new UnsupportedOperationException("installRoot was required in this test, but not set");
        }
        return installRoot;
    }

    @Override
    public int getJsonUnnestMaxValueSize() {
        return 4096;
    }

    @Override
    public int getLatestByQueueCapacity() {
        return 32;
    }

    @Override
    public @NotNull CharSequence getLegacyCheckpointRoot() {
        return legacyCheckpointRoot;
    }

    @Override
    public long getLiveViewCheckpointCompactionInterval() {
        return 0;
    }

    @Override
    public long getLiveViewCheckpointMaxDurationMicros() {
        return 5L * Micros.MINUTE_MICROS;
    }

    @Override
    public long getLiveViewCheckpointPurgeInterval() {
        return 1;
    }

    @Override
    public long getLiveViewCheckpointRepairKeyedScanIndexOpenRows() {
        return 256;
    }

    @Override
    public int getLiveViewCheckpointRepairMaxChainedBoundaries() {
        return 256;
    }

    @Override
    public long getLiveViewCheckpointRepairReplayMaxRows() {
        return 1_000_000L;
    }

    @Override
    public long getLiveViewCheckpointRepairScanMaxKeys() {
        return 100_000L;
    }

    @Override
    public long getLiveViewCheckpointRepairScanMaxRows() {
        return 1_000_000L;
    }

    @Override
    public long getLiveViewCheckpointRows() {
        return 1_000_000L;
    }

    @Override
    public int getLiveViewFlushRetryMax() {
        return 5;
    }

    @Override
    public long getLiveViewFlushRetryMaxDurationMicros() {
        return 60L * Micros.SECOND_MICROS;
    }

    @Override
    public long getLiveViewInMemoryBufferGrowthBytes() {
        return 16L * 1024L * 1024L;
    }

    @Override
    public long getLiveViewInMemoryBufferInitialBytes() {
        return 64L * 1024L;
    }

    @Override
    public long getLiveViewInMemoryMaxMicros() {
        return 60L * Micros.MINUTE_MICROS;
    }

    @Override
    public int getLiveViewPartitionCompactStalePercent() {
        return 50;
    }

    @Override
    public int getLiveViewPartitionCompactThreshold() {
        return 100_000;
    }

    @Override
    public long getLiveViewRefreshMemoryLimitBytes() {
        return 0;
    }

    @Override
    public int getLiveViewRefreshTurnMaxCommits() {
        return 64;
    }

    @Override
    public long getLiveViewRefreshTurnMaxDurationMicros() {
        return 50_000L;
    }

    @Override
    public int getLiveViewRefreshWorkerCount() {
        // Positive so an embedded engine that drives LiveViewRefreshJob itself keeps
        // registering views and pinning their base WAL floor. PropServerConfiguration
        // derives the real pool size from the CPU count.
        return 1;
    }

    @Override
    public boolean getLogLevelVerbose() {
        return false;
    }

    @Override
    public boolean getLogSqlQueryProgressExe() {
        return true;
    }

    @Override
    public DateFormat getLogTimestampFormat() {
        return null;
    }

    @Override
    public @Nullable String getLogTimestampTimezone() {
        return null;
    }

    @Override
    public DateLocale getLogTimestampTimezoneLocale() {
        return null;
    }

    @Override
    public TimeZoneRules getLogTimestampTimezoneRules() {
        return null;
    }

    @Override
    public long getMatViewInsertAsSelectBatchSize() {
        return 1_000_000;
    }

    @Override
    public int getMatViewMaxRefreshIntervals() {
        return 100;
    }

    @Override
    public int getMatViewMaxRefreshRetries() {
        return 10;
    }

    @Override
    public long getMatViewMaxRefreshStepUs() {
        return Micros.YEAR_MICROS_NONLEAP;
    }

    @Override
    public int getMatViewRefreshBusyRetryLimit() {
        return 10;
    }

    @Override
    public long getMatViewRefreshBusyRetryTimeout() {
        return 1000;
    }

    @Override
    public long getMatViewRefreshIntervalsUpdatePeriod() {
        return 15_000;
    }

    @Override
    public int getMatViewRefreshMaxClusters() {
        return 32;
    }

    @Override
    public long getMatViewRefreshMemoryLimitBytes() {
        return 0;
    }

    @Override
    public int getMatViewRowExpiryCleanupMaxCachedPartitions() {
        return 16_384;
    }

    @Override
    public double getMatViewRowExpiryCleanupMinExpiredFraction() {
        return 0.5;
    }

    @Override
    public long getMatViewRowsPerQueryEstimate() {
        return 10_000_000L;
    }

    @Override
    public int getMaxCrashFiles() {
        return 1;
    }

    @Override
    public int getMaxFileNameLength() {
        return 127;
    }

    @Override
    public int getMaxSqlRecompileAttempts() {
        return 50;
    }

    @Override
    public int getMaxSwapFileCount() {
        return 30;
    }

    @Override
    public int getMaxSymbolNotEqualsCount() {
        return 100;
    }

    @Override
    public int getMaxUncommittedRows() {
        return 1000;
    }

    @Override
    public int getMetadataPoolCapacity() {
        return getSqlModelPoolCapacity();
    }

    @Override
    public Metrics getMetrics() {
        return Metrics.ENABLED;
    }

    @Override
    public long getMiscAppendPageSize() {
        return getFilesFacade().getPageSize();
    }

    @Override
    public int getMkDirMode() {
        return 509;
    }

    @Override
    public int getO3CallbackQueueCapacity() {
        return 1024;
    }

    @Override
    public int getO3ColumnMemorySize() {
        return 8 * Numbers.SIZE_1MB;
    }

    @Override
    public int getO3CopyQueueCapacity() {
        return 1024;
    }

    @Override
    public int getO3LagCalculationWindowsSize() {
        return 4;
    }

    @Override
    public int getO3LastPartitionMaxSplits() {
        return 20;
    }

    @Override
    public long getO3PartitionClusterBinWidth() {
        return Micros.MINUTE_MICROS;
    }

    @Override
    public int getO3PartitionClusterMaxBins() {
        return 4096;
    }

    @Override
    public int getO3PartitionMergeAppendFrameCacheSize() {
        return 2;
    }

    @Override
    public long getO3MaxLag() {
        // 5 min
        return 300_000_000L;
    }

    @Override
    public int getO3MemMaxPages() {
        return Integer.MAX_VALUE;
    }

    @Override
    public int getO3MidPartitionMaxSplits() {
        return 1;
    }

    @Override
    public long getO3MinLag() {
        return 1_000_000;
    }

    @Override
    public int getO3PartitionPreSplitMaxCuts() {
        return 10_000;
    }

    @Override
    public int getO3OpenColumnQueueCapacity() {
        return 1024;
    }

    @Override
    public int getO3PartitionPreSplitMinPieceMultiple() {
        return 2;
    }

    @Override
    public int getO3PartitionQueueCapacity() {
        return 1024;
    }

    @Override
    public int getO3PurgeDiscoveryQueueCapacity() {
        return 1024;
    }

    @Override
    public int getPageFrameReduceColumnListCapacity() {
        return 16;
    }

    @Override
    public int getPageFrameReduceQueueCapacity() {
        return 32;
    }

    @Override
    public int getPageFrameReduceRowIdListCapacity() {
        return 32;
    }

    @Override
    public int getPageFrameReduceShardCount() {
        return 4;
    }

    @Override
    public int getParallelIndexThreshold() {
        return 100000;
    }

    @Override
    public long getParquetExportBatchSize() {
        return 100_000;
    }

    @Override
    public double getParquetExportBloomFilterFpp() {
        return PartitionEncoder.DEFAULT_BLOOM_FILTER_FPP;
    }

    @Override
    public int getParquetExportCompressionCodec() {
        return ParquetCompression.COMPRESSION_LZ4_RAW;
    }

    // Compression level for GZIP (0-9), BROTLI (0-11), or ZSTD (1-22) codecs when exporting data to parquet.
    // By default, getParquetExportCompressionCodec() returns ParquetCompression.COMPRESSION_LZ4_RAW,
    // for which compression level has no effect, so we return 0.
    @Override
    public int getParquetExportCompressionLevel() {
        return 0;
    }

    @Override
    public int getParquetExportCopyReportFrequencyLines() {
        return 500_000;
    }

    @Override
    public int getParquetExportDataPageSize() {
        return 0; // use default (1024*1024) bytes
    }

    @Override
    public int getParquetExportRowGroupSize() {
        return 100_000;
    }

    @Override
    public CharSequence getParquetExportTableNamePrefix() {
        return "zzz.copy.";
    }

    @Override
    public int getParquetExportVersion() {
        return ParquetVersion.PARQUET_VERSION_V1;
    }

    @Override
    public long getPartitionCompactionAvgRowsPieceLim() {
        return 4096;
    }

    @Override
    public long getPartitionCompactionCheckInterval() {
        return 120_000;
    }

    @Override
    public long getPartitionCompactionDeadMinSize() {
        return 50 * Numbers.SIZE_1MB;
    }

    @Override
    public double getPartitionCompactionDeadRowsRatio() {
        return 1;
    }

    @Override
    public long getPartitionCompactionDeclineBackoffMax() {
        return 60 * Micros.MINUTE_MICROS;
    }

    @Override
    public long getPartitionCompactionIdleTimeout() {
        return 60 * Micros.MINUTE_MICROS;
    }

    @Override
    public long getPartitionCompactionIoBudget() {
        return Numbers.SIZE_1GB;
    }

    @Override
    public long getPartitionCompactionDeclineBackoffMin() {
        return Micros.MINUTE_MICROS;
    }

    @Override
    public int getPartitionCompactionDeclineBackoffMultiplier() {
        return 2;
    }

    @Override
    public int getPartitionCompactionHotCommits() {
        return 10;
    }

    @Override
    public int getPartitionCompactionIoCostMultiplier() {
        return 2;
    }

    @Override
    public int getPartitionCompactionMoveTailDeadRowsPercent() {
        return 10;
    }

    @Override
    public int getPartitionCompactionMoveTailPieceThreshold() {
        return 1_000;
    }

    @Override
    public int getPartitionCompactionMoveTailPrefixMultiple() {
        return 2;
    }

    @Override
    public int getPartitionCompactionPieceThreshold() {
        return 20;
    }

    @Override
    public long getPartitionCompactionSquashIdleTimeout() {
        return 30 * Micros.MINUTE_MICROS;
    }

    @Override
    public int getPartitionCompactionSquashTargetSizeMultiple() {
        return 4;
    }

    @Override
    public long getPartitionCompactionSwapTimeout() {
        return 30 * Micros.MINUTE_MICROS;
    }

    @Override
    public int getPartitionCompactionTableDeadStopPercent() {
        return 10;
    }

    @Override
    public int getPartitionCompactionTableDeadStopTriggerPercent() {
        return 50;
    }

    @Override
    public long getPartitionCompactionTableDeadThreshold() {
        return 50 * Numbers.SIZE_1MB;
    }

    @Override
    public int getPartitionCompactionTableDeadThresholdPercent() {
        return 50;
    }

    @Override
    public long getPartitionCompactionTableDeadTrigger() {
        return 10 * Numbers.SIZE_1GB;
    }

    @Override
    public long getPartitionCompactionTimeBudgetMs() {
        return 1000;
    }

    @Override
    public double getPartitionEncoderParquetBloomFilterFpp() {
        return PartitionEncoder.DEFAULT_BLOOM_FILTER_FPP;
    }

    @Override
    public int getPartitionEncoderParquetCompressionCodec() {
        return ParquetCompression.COMPRESSION_LZ4_RAW;
    }

    @Override
    public int getPartitionEncoderParquetCompressionLevel() {
        return 0;
    }

    @Override
    public int getPartitionEncoderParquetDataPageSize() {
        return 0; // use default (1024*1024) bytes
    }

    @Override
    public double getPartitionEncoderParquetMinCompressionRatio() {
        return 0.0;
    }

    @Override
    public long getPartitionEncoderParquetO3RewriteUnusedMaxBytes() {
        return 1024 * 1024 * 1024L;
    }

    @Override
    public double getPartitionEncoderParquetO3RewriteUnusedRatio() {
        return 0.5;
    }

    @Override
    public int getPartitionEncoderParquetRowGroupSize() {
        return 0; // use default (512*512) rows
    }

    @Override
    public int getPartitionEncoderParquetVersion() {
        return ParquetVersion.PARQUET_VERSION_V1;
    }

    @Override
    public long getPartitionO3SplitMinSize() {
        return 50 * Numbers.SIZE_1MB;
    }

    @Override
    public int getPartitionPurgeListCapacity() {
        return 64;
    }

    @Override
    public int getPivotColumnPoolCapacity() {
        return 8;
    }

    @Override
    public int getPoolSegmentSize() {
        return 32;
    }

    @Override
    public int getPostingSealGenThreshold() {
        return 16;
    }

    @Override
    public int getPreferencesStringPoolCapacity() {
        return 64;
    }

    @Override
    public int getQueryCacheEventQueueCapacity() {
        return 4;
    }

    @Override
    public long getQueryContinuationWakeIntervalMillis() {
        return 1_000L;
    }

    @Override
    public long getQueryMemoryLimitBytes() {
        return 0;
    }

    @Override
    public long getSqlAsOfAdaptiveBackScanBudget() {
        return -1;
    }

    @Override
    public boolean isSqlAsOfAutoAlgoEnabled() {
        return true;
    }

    @Override
    public int getSqlAsOfIndexMaxMasterBp() {
        return 200; // 2.00% — index wins below ~2% master/slave ratio (crossover ~1-2.5%, see bench)
    }

    @Override
    public int getSqlAsOfIndexPostingMaxMasterBp() {
        return 20;
    }

    @Override
    public int getSqlAsOfMultiKeyFastMaxBackScanPct() {
        return 25;
    }

    @Override
    public int getSqlAsOfMultiKeyFastMaxMasterBp() {
        return 10;
    }

    @Override
    public int getSqlAsOfMemoizedDenseRunThreshold() {
        // From the K sweep: fallback eliminates the dense_sym cliff (6250ms -> 11.7ms, ~530x, matches
        // Dense) for any K below the rows-per-timestamp; sparse-ts (runs of length 1) never trips, so a
        // low K is costless there. 1024 sits an order of magnitude below observed cliffs and above
        // incidental small ts clusters, so it won't prematurely abandon memoization on sparse-illiquid data.
        return 1024;
    }

    @Override
    public int getQueryRegistryPoolSize() {
        return 8;
    }

    @Override
    public int getReaderPoolMaxSegments() {
        return 5;
    }

    @Override
    public int getRecentWriteTrackerCapacity() {
        return 1000;
    }

    @Override
    public int getRenameTableModelPoolCapacity() {
        return 8;
    }

    @Override
    public int getRepeatMigrationsFromVersion() {
        return -1;
    }

    @Override
    public int getRmdirMaxDepth() {
        return 5;
    }

    @Override
    public int getRndFunctionMemoryMaxPages() {
        return 128;
    }

    @Override
    public int getRndFunctionMemoryPageSize() {
        return 8192;
    }

    @Override
    public boolean getSampleByDefaultAlignmentCalendar() {
        return true;
    }

    @Override
    public int getSampleByFillSortStrategy() {
        return SampleBySortStrategy.LIGHT_ENCODED;
    }

    @Override
    public int getSampleByIndexSearchPageSize() {
        return 0;
    }

    @Override
    public long getSequencerCheckMinInterval() {
        return 500;
    }

    @Override
    public long getSequencerCheckInterval() {
        return 10_000;
    }

    @Override
    public @NotNull CharSequence getSnapshotInstanceId() {
        return "";
    }

    @Override
    public long getSpinLockTimeout() {
        return 5000;
    }

    @Override
    public int getSqlAsOfJoinLookAhead() {
        return 64;
    }

    @Override
    public int getSqlAsOfJoinMapEvacuationThreshold() {
        return 10_000_000;
    }

    @Override
    public int getSqlAsOfJoinShortCircuitCacheCapacity() {
        return 10_000_000;
    }

    @Override
    public int getSqlCharacterStoreCapacity() {
        // 1024 seems like a good fit, but tests need
        // smaller capacity so that resize is tested correctly
        return 64;
    }

    @Override
    public int getSqlCharacterStoreSequencePoolCapacity() {
        return 64;
    }

    @Override
    public int getSqlColumnPoolCapacity() {
        return 4096;
    }

    @Override
    public int getSqlCompilerPoolCapacity() {
        return 10;
    }

    @Override
    public int getSqlCopyBufferSize() {
        return 1024 * 1024;
    }

    @Override
    public int getSqlCopyExportQueueCapacity() {
        return 32;
    }

    @Override
    public CharSequence getSqlCopyExportRoot() {
        return null;
    }

    @Override
    public CharSequence getSqlCopyInputRoot() {
        return null;
    }

    @Override
    public CharSequence getSqlCopyInputWorkRoot() {
        return null;
    }

    @Override
    public int getSqlCopyLogRetentionDays() {
        return 3;
    }

    @Override
    public long getSqlCopyMaxIndexChunkSize() {
        return 1024 * 1024L;
    }

    @Override
    public int getSqlCopyQueueCapacity() {
        return 32;
    }

    @Override
    public int getSqlDistinctTimestampKeyCapacity() {
        return 256;
    }

    @Override
    public double getSqlDistinctTimestampLoadFactor() {
        return 0.5;
    }

    @Override
    public int getSqlExpressionPoolCapacity() {
        return 8192;
    }

    @Override
    public double getSqlFastMapLoadFactor() {
        return 0.7;
    }

    @Override
    public int getSqlHashJoinLightValueMaxPages() {
        return 1024;
    }

    @Override
    public int getSqlHashJoinLightValuePageSize() {
        return 128 * 1024;
    }

    @Override
    public int getSqlHashJoinValueMaxPages() {
        return 1024;
    }

    @Override
    public int getSqlHashJoinValuePageSize() {
        return Numbers.SIZE_1MB * 16;
    }

    @Override
    public long getSqlHorizonJoinBwdScanAbsoluteThreshold() {
        return 131_072;
    }

    @Override
    public long getSqlHorizonJoinBwdScanMinGap() {
        return 1_024;
    }

    @Override
    public long getSqlHorizonJoinBwdScanSwitchFactor() {
        return 8;
    }

    @Override
    public int getSqlHorizonJoinMaxOffsets() {
        return 10_000;
    }

    @Override
    public int getSqlIndexKeyMajorMaxKeys() {
        return 1024;
    }

    @Override
    public long getSqlIndexKeyMajorMaxPartitionPasses() {
        return 100_000;
    }

    @Override
    public int getSqlIntervalIncrementalMergeThreshold() {
        return 256;
    }

    @Override
    public int getSqlIntervalMaxBracketDepth() {
        return 8;
    }

    @Override
    public int getSqlIntervalMaxIntervalsAfterMerge() {
        return 1024;
    }

    @Override
    public int getSqlJitBindVarsMemoryMaxPages() {
        return 8;
    }

    @Override
    public int getSqlJitBindVarsMemoryPageSize() {
        return 4096;
    }

    @Override
    public int getSqlJitIRMemoryMaxPages() {
        return 8;
    }

    @Override
    public int getSqlJitIRMemoryPageSize() {
        return 8192;
    }

    @Override
    public int getSqlJitMaxInListSizeThreshold() {
        return 10;
    }

    @Override
    public int getSqlSymbolInBitsetMaxKeys() {
        return 16 * 1024 * 1024;
    }

    @Override
    public int getSqlJitMode() {
        return SqlJitMode.JIT_MODE_ENABLED;
    }

    @Override
    public int getSqlJoinContextPoolCapacity() {
        return 64;
    }

    @Override
    public int getSqlJoinMetadataMaxResizes() {
        return 10;
    }

    @Override
    public int getSqlJoinMetadataPageSize() {
        return 16 * 1024;
    }

    @Override
    public int getSqlJoinSymbolTranslationCacheCapacity() {
        return 1_000_000;
    }

    @Override
    public long getSqlLatestByRowCount() {
        return 1000;
    }

    @Override
    public int getSqlLexerPoolCapacity() {
        return 2048;
    }

    @Override
    public int getSqlMapMaxPages() {
        return 1024;
    }

    @Override
    public int getSqlMapMaxResizes() {
        return 64;
    }

    @Override
    public int getSqlMaxGroupingSets() {
        return 4096;
    }

    @Override
    public int getSqlMaxNegativeLimit() {
        return 10_000;
    }

    @Override
    public int getSqlModelPoolCapacity() {
        return 1024;
    }

    @Override
    public int getSqlPageFrameMaxRows() {
        return 1_000_000;
    }

    @Override
    public int getSqlPageFrameMinRows() {
        return 1_000;
    }

    @Override
    public int getSqlParallelFilterDispatchLimit() {
        return Integer.MAX_VALUE;
    }

    @Override
    public double getSqlParallelFilterPreTouchThreshold() {
        return 0.05;
    }

    @Override
    public long getSqlParallelHashJoinGroupByBuildParallelMinRows() {
        return 300_000;
    }

    @Override
    public long getSqlParallelHashJoinGroupByBuildRowsPerPartition() {
        return 32_768;
    }

    @Override
    public long getSqlParallelHashJoinGroupByPayloadCopyMaxSize() {
        return 128 * Numbers.SIZE_1MB;
    }

    @Override
    public double getSqlParallelHashJoinGroupByPayloadCopyMinProbeRatio() {
        return 0.4;
    }

    @Override
    public double getSqlParallelHashJoinGroupByPayloadCopyParallelMinProbeRatio() {
        return 0.125;
    }

    @Override
    public long getSqlParallelWorkStealingSpinTimeout() {
        return 50_000; // 50us
    }

    @Override
    public int getSqlParallelWorkStealingThreshold() {
        return 16;
    }

    @Override
    public long getSqlParquetCacheMemorySize() {
        return 256L * Numbers.SIZE_1MB;
    }

    @Override
    public int getSqlPivotMaxProducedColumns() {
        return 5_000;
    }

    @Override
    public int getSqlSmallMapKeyCapacity() {
        return 64;
    }

    @Override
    public long getSqlSmallMapPageSize() {
        return 4 * 1024;
    }

    @Override
    public int getSqlSmallPageFrameMaxRows() {
        return 1_000;
    }

    @Override
    public int getSqlSmallPageFrameMinRows() {
        return 5;
    }

    @Override
    public long getSqlSortEncodedParallelThreshold() {
        return 1_024_000;
    }

    @Override
    public int getSqlSortKeyMaterializationThreshold() {
        return 3;
    }

    @Override
    public long getSqlSortKeyMaxBytes() {
        return Long.MAX_VALUE;
    }

    @Override
    public long getSqlSortKeyPageSize() {
        return 128 * 1024;
    }

    @Override
    public long getSqlSortLightValueMaxBytes() {
        return Long.MAX_VALUE;
    }

    @Override
    public long getSqlSortLightValuePageSize() {
        return 128 * 1024;
    }

    @Override
    public long getSqlSortValueMaxBytes() {
        return Long.MAX_VALUE;
    }

    @Override
    public long getSqlParallelWindowMaxKeyRows() {
        return 4_194_304;
    }

    @Override
    public int getSqlParallelWindowMaxRounds() {
        return 3;
    }

    @Override
    public long getSqlParallelWindowPrefixRows() {
        return 16_384;
    }

    @Override
    public long getSqlParallelWindowMinRows() {
        return 262_144;
    }

    @Override
    public long getSqlParallelWindowRoundRows() {
        return 2_097_152;
    }

    @Override
    public long getSqlParallelWindowTaskRows() {
        return 131_072;
    }

    @Override
    public int getSqlSortValuePageSize() {
        return Numbers.SIZE_1MB * 16;
    }

    @Override
    public int getSqlUnorderedMapMaxEntrySize() {
        return 16;
    }

    @Override
    public long getSqlWindowCacheMaxBytes() {
        return Long.MAX_VALUE;
    }

    @Override
    public String getSqlWindowCacheMaxPagesConfigKey() {
        return PropertyKey.CAIRO_SQL_WINDOW_CACHE_MAX_BYTES.getPropertyPath();
    }

    @Override
    public int getSqlWindowCacheMaxPagesResolved() {
        final long fromBytes = Math.max(1L, getSqlWindowCacheMaxBytes() / getSqlWindowStorePageSize());
        return (int) Math.min(fromBytes, Integer.MAX_VALUE);
    }

    @Override
    public int getSqlWindowInitialRangeBufferSize() {
        return 32;
    }

    @Override
    public int getSqlWindowMaxRecursion() {
        return 128;
    }

    @Override
    public long getSqlWindowRowIdMaxBytes() {
        return Long.MAX_VALUE;
    }

    @Override
    public int getSqlWindowRowIdPageSize() {
        return 1024;
    }

    @Override
    public int getSqlWindowStoreMaxPages() {
        return 1024;
    }

    @Override
    public int getSqlWindowStorePageSize() {
        return 1024 * 1024;
    }

    @Override
    public long getSqlWindowTreeKeyMaxBytes() {
        return Long.MAX_VALUE;
    }

    @Override
    public int getSqlWindowTreeKeyPageSize() {
        return 4 * 1024;
    }

    @Override
    public int getStrFunctionMaxBufferLength() {
        return 1024 * 1024;
    }

    @Override
    public long getSubsampleMaxRows() {
        return 100_000_000L;
    }

    @Override
    public long getSymbolCacheMaxSize() {
        return 256 * Numbers.SIZE_1MB;
    }

    @Override
    public int getSymbolPatternIndexThreshold() {
        return 100;
    }

    @Override
    public long getSymbolTableMaxAllocationPageSize() {
        return 8 * 1024 * 1024;
    }

    @Override
    public long getSymbolTableMinAllocationPageSize() {
        return Files.PAGE_SIZE;
    }

    @Override
    public long getSystemDataAppendPageSize() {
        return 256 * 1024;
    }

    @Override
    public int getSystemO3ColumnMemorySize() {
        return 256 * 1024;
    }

    @Override
    public @NotNull CharSequence getSystemTableNamePrefix() {
        return "__sys";
    }

    @Override
    public long getSystemWalDataAppendPageSize() {
        return 16 * 1024;
    }

    @Override
    public long getSystemWalEventAppendPageSize() {
        return 128 * 1024;
    }

    @Override
    public long getTableRegistryAutoReloadFrequency() {
        return 500;
    }

    @Override
    public int getTableRegistryCompactionThreshold() {
        return 100;
    }

    @Override
    public long getTableStorageCacheTTL() {
        return 600_000;
    }

    @Override
    public @NotNull TelemetryConfiguration getTelemetryConfiguration() {
        return telemetryConfiguration;
    }

    @Override
    public CharSequence getTempRenamePendingTablePrefix() {
        return "temp_5822f658-31f6-11ee-be56-0242ac120002";
    }

    @Override
    public @NotNull TextConfiguration getTextConfiguration() {
        return textConfiguration;
    }

    @Override
    public int getTimerShardCount() {
        return Math.min(4, Math.max(1, Runtime.getRuntime().availableProcessors() / 4));
    }

    @Override
    public int getTxnScoreboardEntryCount() {
        return 8192;
    }

    @Override
    public int getUnorderedPageFrameReduceQueueCapacity() {
        return 4096;
    }

    @Override
    public int getVectorAggregateQueueCapacity() {
        return 1024;
    }

    @Override
    public long getViewCompileBusyRetryTimeout() {
        return 1000;
    }

    @Override
    public int getViewLexerPoolCapacity() {
        return 8;
    }

    @Override
    public int getViewWalWriterPoolMaxSegments() {
        return 3;
    }

    @Override
    public @NotNull VolumeDefinitions getVolumeDefinitions() {
        return volumeDefinitions;
    }

    @Override
    public long getWalApplyBlockMaxRows() {
        return 100_000_000L;
    }

    @Override
    public int getWalApplyBlockMemoryPercent() {
        return 25;
    }

    @Override
    public long getWalApplyBlockSize() {
        return 75 * Numbers.SIZE_1MB;
    }

    @Override
    public int getWalApplyLookAheadTransactionCount() {
        return 20;
    }

    @Override
    public long getWalApplyMemoryLimitBytes() {
        return 0;
    }

    @Override
    public long getWalApplyTableTimeQuota() {
        return 1000L;
    }

    @Override
    public int getWalApplyWorkerCount() {
        return 1;
    }

    @Override
    public long getWalDataAppendPageSize() {
        return 1024 * 1024;
    }

    @Override
    public boolean getWalEnabledDefault() {
        return false;
    }

    @Override
    public long getWalEventAppendPageSize() {
        return 64 * 1024;
    }

    @Override
    public double getWalLagRowsMultiplier() {
        return 20;
    }

    @Override
    public long getWalMaxLagSize() {
        return 75 * Numbers.SIZE_1MB;
    }

    @Override
    public int getWalMaxLagTxnCount() {
        return 20;
    }

    @Override
    public int getWalMaxSegmentFileDescriptorsCache() {
        return 1000;
    }

    @Override
    public long getWalPurgeInterval() {
        return 30_000;
    }

    @Override
    public int getWalRecreateDistressedSequencerAttempts() {
        return 3;
    }

    @Override
    public long getWalSegmentRolloverRowCount() {
        return 200000;
    }

    @Override
    public long getWalSegmentRolloverSize() {
        return 0;  // watermark level disabled.
    }

    @Override
    public int getWalTxnNotificationQueueCapacity() {
        return 4096;
    }

    @Override
    public int getWalWriterMadviseMode() {
        return -1;
    }

    @Override
    public int getWalWriterPoolMaxSegments() {
        return 5;
    }

    @Override
    public int getWindowColumnPoolCapacity() {
        return 64;
    }

    @Override
    public int getWithClauseModelPoolCapacity() {
        return 128;
    }

    @Override
    public long getWorkStealTimeoutNanos() {
        return 10000;
    }

    @Override
    public long getWriteBackOffTimeoutOnMemPressureMs() {
        return 4000;
    }

    @Override
    public long getWriterAsyncCommandBusyWaitTimeout() {
        return 1000L;
    }

    @Override
    public long getWriterAsyncCommandMaxTimeout() {
        return 30_000L;
    }

    @Override
    public int getWriterCommandQueueCapacity() {
        return 4;
    }

    @Override
    public long getWriterCommandQueueSlotSize() {
        return 1024;
    }

    @Override
    public int getWriterFileOpenOpts() {
        // In some places, we rely on the fact that data written via conventional IO
        // is immediately visible to mapped memory for the same area of a file. While this is the
        // case on Linux, it is absolutely not the case on Windows. We must not enable anything other
        // than MMAP on Windows.
        return Os.type != Os.WINDOWS ? O_ASYNC : O_NONE;
    }

    @Override
    public int getWriterTickRowsCountMod() {
        return 1024 - 1;
    }

    @Override
    public boolean isAllPartitionOperationsAllowed() {
        return false;
    }

    @Override
    public boolean isCairoMetadataCacheSnapshotOrdered() {
        return false;
    }

    @Override
    public boolean isCheckpointRecoveryEnabled() {
        return false;
    }

    @Override
    public boolean isColumnAliasExpressionEnabled() {
        return true;
    }

    @Override
    public boolean isCommitModeAdaptiveDowngrade() {
        return false;
    }

    @Override
    public boolean isCopierChunkedEnabled() {
        return true;
    }

    @Override
    public boolean isDebugWriterInvariantCheckEnabled() {
        return false;
    }

    @Override
    public boolean isDevModeEnabled() {
        return false;
    }

    @Override
    public boolean isGroupByPresizeEnabled() {
        return true;
    }

    @Override
    public boolean isIOURingEnabled() {
        return true;
    }

    @Override
    public boolean isLiveViewCheckpointAdaptiveCadenceEnabled() {
        return true;
    }

    @Override
    public boolean isLiveViewCheckpointRepairIsolatedRuntimeEnabled() {
        return true;
    }

    @Override
    public boolean isLiveViewCheckpointRepairKeyedReplayEnabled() {
        return true;
    }

    @Override
    public boolean isLiveViewCheckpointRepairOpenSegmentKeyedReplayEnabled() {
        return true;
    }

    @Override
    public boolean isLiveViewCheckpointRepairPerSegmentEnabled() {
        return true;
    }

    @Override
    public boolean isLiveViewCheckpointRepairSegmentYieldEnabled() {
        return true;
    }

    @Override
    public boolean isLiveViewCheckpointRepairSparsePublicationEnabled() {
        return true;
    }

    @Override
    public boolean isLiveViewEnabled() {
        return true;
    }

    @Override
    public boolean isLiveViewRebuildRestatementGuardEnabled() {
        return true;
    }

    @Override
    public boolean isMatViewCoveringIndexEnabled() {
        return false;
    }

    @Override
    public boolean isMatViewEnabled() {
        return true;
    }

    @Override
    public boolean isMatViewParallelSqlEnabled() {
        return true;
    }

    @Override
    public boolean isMatViewRefreshMissingWalFilesFatal() {
        return false;
    }

    @Override
    public boolean isMatViewRowExpiryCleanupEnabled() {
        return true;
    }

    @Override
    public boolean isMultiKeyDedupEnabled() {
        return false;
    }

    @Override
    public boolean isO3PartitionMergeAppendEnabled() {
        return false;
    }

    @Override
    public boolean isO3QuickSortEnabled() {
        return false;
    }

    @Override
    public boolean isParallelIndexingEnabled() {
        return true;
    }

    @Override
    public boolean isParquetExportRawArrayEncoding() {
        return false;
    }

    @Override
    public boolean isParquetExportStatisticsEnabled() {
        return true;
    }

    @Override
    public boolean isPartitionEncoderParquetRawArrayEncoding() {
        return true;
    }

    @Override
    public boolean isPartitionEncoderParquetStatisticsEnabled() {
        return true;
    }

    @Override
    public boolean isPartitionO3OverwriteControlEnabled() {
        return false;
    }

    @Override
    public boolean isPostingIndexAutoIncludeTimestamp() {
        return true;
    }

    @Override
    public boolean isQueryTracingEnabled() {
        return false;
    }

    @Override
    public boolean isReadOnlyInstance() {
        return false;
    }

    @Override
    public boolean isSqlDistinctGroupByRewriteEnabled() {
        return true;
    }

    @Override
    public boolean isSqlJitDebugEnabled() {
        return false;
    }

    @Override
    public boolean isSqlJitSymbolInBitsetEnabled() {
        return true;
    }

    @Override
    public boolean isSqlSymbolInBitsetEnabled() {
        return true;
    }

    @Override
    public boolean isSqlLatestByJitEnabled() {
        return true;
    }

    @Override
    public boolean isSqlOrderBySortEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelFilterEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelGroupByBatchKernelsEnabled() {
        return true;
    }

    @Override
    public double getSqlIndexScanChoiceMaxSelectivity() {
        return 0.05;
    }

    @Override
    public double getSqlCoveringScanChoiceMaxSelectivity() {
        return 0.15;
    }

    @Override
    public double getSqlCoveringGroupByScanChoiceMaxSelectivity() {
        return 0.25;
    }

    @Override
    public double getSqlCoveringMultiKeyScanChoiceMaxSelectivity() {
        return 0.0075;
    }

    @Override
    public int getSqlParallelIndexGroupByFrameRows() {
        return Map.BATCH_ROW_INDEX_MASK + 1;
    }

    @Override
    public long getSqlParallelCoveringFrameRows() {
        return 65_536;
    }

    @Override
    public long getSqlParallelCoveringLocalMaxRows() {
        return 8_192;
    }

    @Override
    public boolean isSqlParallelFrameDispatchEnabled() {
        return true;
    }

    @Override
    public long getSqlParallelIndexGroupByTaskRows() {
        return 65_536;
    }

    @Override
    public boolean isSqlIndexScanChoiceEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelIndexGroupByEnabled() {
        return true;
    }

    @Override
    public boolean isSqlDistinctGroupByKeyPruningEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelApproxPercentileEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelGroupByEnabled() {
        return true;
    }

    @Override
    public boolean isSqlPivotFuseSourceEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelHashJoinGroupByEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelHashJoinProbeEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelHorizonJoinEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelReadParquetEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelTopKEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelWindowEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelWindowMinMaxRewriteEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelWindowJoinEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelAsOfJoinEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelWindowKeyRunsEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelWindowChainEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParallelWindowShardEnabled() {
        return true;
    }

    @Override
    public boolean isSqlParquetRowGroupPruningEnabled() {
        return true;
    }

    @Override
    public boolean isSqlStreamGroupByEnabled() {
        return true;
    }

    @Override
    public boolean isSqlWindowCachedLightEnabled() {
        return true;
    }

    @Override
    public boolean isSqlWindowMapFusionEnabled() {
        return true;
    }

    @Override
    public boolean isSymbolPatternIndexEnabled() {
        return true;
    }

    @Override
    public boolean isTableTypeConversionEnabled() {
        return true;
    }

    @Override
    public boolean isWalApplyEnabled() {
        return true;
    }

    @Override
    public boolean isWalApplyParallelSqlEnabled() {
        return true;
    }

    @Override
    public boolean isWalSupported() {
        return true;
    }

    @Override
    public boolean isWriterMixedIOEnabled() {
        return writerMixedIOEnabled;
    }

    @Override
    public boolean mangleTableDirNames() {
        return false;
    }

    @Override
    public int maxArrayElementCount() {
        return 1_000_000;
    }

    @Override
    public boolean useWithinLatestByOptimisation() {
        return false;
    }
}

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

package io.questdb.test;

import io.questdb.BuildInformation;
import io.questdb.BuildInformationHolder;
import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfigurationException;
import io.questdb.TelemetryConfiguration;
import io.questdb.TelemetryConfigurationWrapper;
import io.questdb.TelemetryEndpoint;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SampleBySortStrategy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableUtils;
import io.questdb.cutlass.http.HttpFullFatServerConfiguration;
import io.questdb.cutlass.http.HttpServerConfiguration;
import io.questdb.cutlass.pgwire.DefaultPGConfiguration;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.network.EpollFacadeImpl;
import io.questdb.network.IOOperation;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.network.SelectFacadeImpl;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Utf8SequenceObjHashMap;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.datetime.millitime.MillisecondClockImpl;
import io.questdb.std.datetime.nanotime.NanosecondClockImpl;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.function.Function;

@SuppressWarnings("ClassEscapesDefinedScope")
public class PropServerConfigurationTest {
    @ClassRule
    public static final TemporaryFolder temp = new TemporaryFolder();
    protected static final Log LOG = LogFactory.getLog(PropServerConfigurationTest.class);
    protected static final Rnd rnd = new Rnd();
    protected static final StringSink sink = new StringSink();
    protected static String root;

    @AfterClass
    public static void afterClass() {
        TestUtils.removeTestPath(root);
    }

    @BeforeClass
    public static void setupMimeTypes() throws IOException {
        File root = new File(temp.getRoot(), "root");
        TestUtils.copyMimeTypes(root.getAbsolutePath());
        PropServerConfigurationTest.root = root.getAbsolutePath();
    }

    @Test
    public void testAllDefaults() throws Exception {
        Properties properties = new Properties();
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        FilesFacade ff = configuration.getCairoConfiguration().getFilesFacade();

        Assert.assertEquals(60_000L, configuration.getCairoConfiguration().getAdaptiveEpochIntervalMs());
        Assert.assertEquals(5_000_000L, configuration.getCairoConfiguration().getAdaptiveEpochMaxRows());
        Assert.assertFalse(configuration.getCairoConfiguration().getLogLevelVerbose());
        Assert.assertEquals("Z", configuration.getCairoConfiguration().getLogTimestampTimezone());
        Assert.assertEquals(500, configuration.getHttpServerConfiguration().getAcceptLoopTimeout());
        Assert.assertEquals(4, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getConnectionPoolInitialCapacity());
        Assert.assertEquals(128, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getConnectionStringPoolCapacity());
        Assert.assertEquals(512, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getMultipartHeaderBufferSize());
        Assert.assertEquals(10_000, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getMultipartIdleSpinCount());
        Assert.assertEquals(64448, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getRequestHeaderBufferSize());
        Assert.assertEquals(1_800_000_000L, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getSessionTimeout());
        Assert.assertFalse(configuration.getHttpServerConfiguration().haltOnError());
        Assert.assertEquals(-1, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getJsonQueryConnectionLimit());
        Assert.assertEquals(-1, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getIlpConnectionLimit());
        Assert.assertEquals(SecurityContext.AUTH_TYPE_NONE, configuration.getHttpServerConfiguration().getStaticContentProcessorConfiguration().getRequiredAuthType());
        Assert.assertTrue(configuration.getHttpServerConfiguration().isEnabled());
        Assert.assertFalse(configuration.getHttpServerConfiguration().getHttpContextConfiguration().getDumpNetworkTraffic());
        Assert.assertFalse(configuration.getHttpServerConfiguration().getHttpContextConfiguration().allowDeflateBeforeSend());
        Assert.assertTrue(configuration.getHttpServerConfiguration().isQueryCacheEnabled());
        Assert.assertFalse(configuration.getHttpServerConfiguration().isSettingsReadOnly());
        Assert.assertEquals(32, configuration.getHttpServerConfiguration().getConcurrentCacheConfiguration().getBlocks());
        Assert.assertEquals(Math.max(configuration.getSharedWorkerPoolNetworkConfiguration().getWorkerCount(), 4), configuration.getHttpServerConfiguration().getConcurrentCacheConfiguration().getRows());

        Assert.assertEquals(10, configuration.getSharedWorkerPoolNetworkConfiguration().getYieldThreshold());
        Assert.assertEquals(10000, configuration.getSharedWorkerPoolNetworkConfiguration().getSleepThreshold());
        Assert.assertEquals(7000, configuration.getSharedWorkerPoolNetworkConfiguration().getNapThreshold());
        Assert.assertEquals(10, configuration.getSharedWorkerPoolNetworkConfiguration().getSleepTimeout());

        Assert.assertEquals(10, configuration.getHttpMinServerConfiguration().getYieldThreshold());
        Assert.assertEquals(100, configuration.getHttpMinServerConfiguration().getNapThreshold());
        Assert.assertEquals(100, configuration.getHttpMinServerConfiguration().getSleepThreshold());
        Assert.assertEquals(50, configuration.getHttpMinServerConfiguration().getSleepTimeout());
        Assert.assertEquals(1, configuration.getHttpMinServerConfiguration().getWorkerCount());
        Assert.assertEquals(500, configuration.getHttpMinServerConfiguration().getAcceptLoopTimeout());

        // this is going to need interesting validation logic
        // configuration path is expected to be relative, and we need to check if absolute path is good
        Assert.assertEquals(
                new File(root, "public").getAbsolutePath(),
                configuration.getHttpServerConfiguration().getStaticContentProcessorConfiguration().getPublicDirectory()
        );

        Assert.assertEquals("Keep-Alive: timeout=5, max=10000" + Misc.EOL, configuration.getHttpServerConfiguration().getStaticContentProcessorConfiguration().getKeepAliveHeader());

        Assert.assertEquals(256, configuration.getHttpServerConfiguration().getLimit());
        Assert.assertEquals(256, configuration.getHttpServerConfiguration().getEventCapacity());
        Assert.assertEquals(256, configuration.getHttpServerConfiguration().getIOQueueCapacity());
        Assert.assertEquals(300000, configuration.getHttpServerConfiguration().getTimeout());
        Assert.assertEquals(5000, configuration.getHttpServerConfiguration().getQueueTimeout());
        Assert.assertEquals(256, configuration.getHttpServerConfiguration().getInterestQueueCapacity());
        Assert.assertEquals(IOOperation.READ, configuration.getHttpServerConfiguration().getInitialBias());
        Assert.assertEquals(256, configuration.getHttpServerConfiguration().getListenBacklog());
        Assert.assertEquals(2097152, configuration.getHttpServerConfiguration().getSendBufferSize());
        Assert.assertEquals(-1, configuration.getHttpServerConfiguration().getNetSendBufferSize());
        Assert.assertEquals(2097152, configuration.getHttpServerConfiguration().getRecvBufferSize());
        Assert.assertEquals(-1, configuration.getHttpServerConfiguration().getNetRecvBufferSize());
        Assert.assertEquals(10, configuration.getHttpServerConfiguration().getSleepTimeout());
        Assert.assertEquals(16, configuration.getCairoConfiguration().getTextConfiguration().getDateAdapterPoolCapacity());
        Assert.assertEquals(16384, configuration.getCairoConfiguration().getTextConfiguration().getJsonCacheLimit());
        Assert.assertEquals(8192, configuration.getCairoConfiguration().getTextConfiguration().getJsonCacheSize());
        Assert.assertEquals(0.1222d, configuration.getCairoConfiguration().getTextConfiguration().getMaxRequiredDelimiterStdDev(), 0.000000001);
        Assert.assertEquals(0.8, configuration.getCairoConfiguration().getTextConfiguration().getMaxRequiredLineLengthStdDev(), 0.000000001);
        Assert.assertEquals(128, configuration.getCairoConfiguration().getTextConfiguration().getMetadataStringPoolCapacity());
        Assert.assertEquals(1024 * 4096, configuration.getCairoConfiguration().getTextConfiguration().getRollBufferLimit());
        Assert.assertEquals(1024, configuration.getCairoConfiguration().getTextConfiguration().getRollBufferSize());
        Assert.assertEquals(1000, configuration.getCairoConfiguration().getTextConfiguration().getTextAnalysisMaxLines());
        Assert.assertEquals(64, configuration.getCairoConfiguration().getTextConfiguration().getTextLexerStringPoolCapacity());
        Assert.assertEquals(64, configuration.getCairoConfiguration().getTextConfiguration().getTimestampAdapterPoolCapacity());
        Assert.assertEquals(4096, configuration.getCairoConfiguration().getTextConfiguration().getUtf8SinkSize());
        Assert.assertEquals(0, configuration.getHttpServerConfiguration().getBindIPv4Address());
        Assert.assertEquals(9000, configuration.getHttpServerConfiguration().getBindPort());

        Assert.assertEquals(1_000_000, configuration.getHttpServerConfiguration().getJsonQueryProcessorConfiguration().getConnectionCheckFrequency());
        Assert.assertEquals("Keep-Alive: timeout=5, max=10000" + Misc.EOL, configuration.getHttpServerConfiguration().getJsonQueryProcessorConfiguration().getKeepAliveHeader());

        Assert.assertFalse(configuration.getHttpServerConfiguration().isPessimisticHealthCheckEnabled());
        Assert.assertEquals(SecurityContext.AUTH_TYPE_CREDENTIALS, configuration.getHttpServerConfiguration().getRequiredAuthType());
        Assert.assertFalse(configuration.getHttpMinServerConfiguration().isPessimisticHealthCheckEnabled());
        Assert.assertEquals(SecurityContext.AUTH_TYPE_CREDENTIALS, configuration.getHttpMinServerConfiguration().getRequiredAuthType());

        Assert.assertFalse(configuration.getHttpServerConfiguration().getHttpContextConfiguration().readOnlySecurityContext());
        Assert.assertEquals(Long.MAX_VALUE, configuration.getHttpServerConfiguration().getJsonQueryProcessorConfiguration().getMaxQueryResponseRowLimit());
        Assert.assertTrue(configuration.getCairoConfiguration().getCircuitBreakerConfiguration().isEnabled());
        Assert.assertEquals(2_000_000, configuration.getCairoConfiguration().getCircuitBreakerConfiguration().getCircuitBreakerThrottle());

        Assert.assertTrue(configuration.getCairoConfiguration().getLogSqlQueryProgressExe());

        // The shipped default, which the whole product reads through CommitMode.DEFAULT. The test suite
        // picks its own mode (adaptive unless a run names another), so this assertion is about what a
        // user gets, not what the tests exercise.
        Assert.assertEquals(CommitMode.NOSYNC, configuration.getCairoConfiguration().getCommitMode());
        Assert.assertEquals(CommitMode.DEFAULT, configuration.getCairoConfiguration().getCommitMode());
        // Out of the box every table is locked against older releases; the way down is opt-in.
        Assert.assertFalse(configuration.getCairoConfiguration().isCommitModeAdaptiveDowngrade());
        // RPO of the adaptive group commit out of the box.
        Assert.assertEquals(50_000L, configuration.getCairoConfiguration().getAdaptiveCommitGroupWindowUs());
        Assert.assertEquals(2097152, configuration.getCairoConfiguration().getSqlCopyBufferSize());
        Assert.assertEquals(32, configuration.getCairoConfiguration().getCopyPoolCapacity());
        Assert.assertEquals(5, configuration.getCairoConfiguration().getCreateAsSelectRetryCount());
        Assert.assertEquals(8, configuration.getCairoConfiguration().getViewLexerPoolCapacity());
        // the server and the embedded default retry a view compile that met a table lock after 1 s
        Assert.assertEquals(1_000, configuration.getCairoConfiguration().getViewCompileBusyRetryTimeout());
        Assert.assertEquals(1_000, new DefaultCairoConfiguration(root).getViewCompileBusyRetryTimeout());
        Assert.assertTrue(configuration.getCairoConfiguration().isMatViewEnabled());
        Assert.assertTrue(configuration.getCairoConfiguration().isMatViewRowExpiryCleanupEnabled());
        Assert.assertEquals(16_384, configuration.getCairoConfiguration().getMatViewRowExpiryCleanupMaxCachedPartitions());
        Assert.assertEquals(0.5, configuration.getCairoConfiguration().getMatViewRowExpiryCleanupMinExpiredFraction(), 0.000001);
        Assert.assertFalse(configuration.getCairoConfiguration().isMatViewCoveringIndexEnabled());
        Assert.assertEquals(10, configuration.getCairoConfiguration().getMatViewMaxRefreshRetries());
        Assert.assertEquals(1_000_000, configuration.getCairoConfiguration().getMatViewInsertAsSelectBatchSize());
        Assert.assertEquals(1_000_000, configuration.getCairoConfiguration().getMatViewRowsPerQueryEstimate());
        Assert.assertEquals(100, configuration.getCairoConfiguration().getMatViewMaxRefreshIntervals());
        Assert.assertEquals(Micros.YEAR_MICROS_NONLEAP, configuration.getCairoConfiguration().getMatViewMaxRefreshStepUs());
        Assert.assertEquals(15_000, configuration.getCairoConfiguration().getMatViewRefreshIntervalsUpdatePeriod());
        Assert.assertTrue(configuration.getCairoConfiguration().getDefaultSymbolCacheFlag());
        Assert.assertEquals(256, configuration.getCairoConfiguration().getDefaultSymbolCapacity());
        Assert.assertEquals(30, configuration.getCairoConfiguration().getFileOperationRetryCount());
        Assert.assertEquals(300000, configuration.getCairoConfiguration().getIdleCheckInterval());
        Assert.assertEquals(10000, configuration.getCairoConfiguration().getInactiveReaderMaxOpenPartitions());
        Assert.assertEquals(120_000, configuration.getCairoConfiguration().getInactiveReaderTTL());
        Assert.assertEquals(268_435_456, configuration.getCairoConfiguration().getSymbolCacheMaxSize());
        Assert.assertEquals(600_000, configuration.getCairoConfiguration().getInactiveWriterTTL());
        Assert.assertEquals(256, configuration.getCairoConfiguration().getIndexValueBlockSize());
        Assert.assertEquals(30, configuration.getCairoConfiguration().getMaxSwapFileCount());
        Assert.assertEquals(509, configuration.getCairoConfiguration().getMkDirMode());
        Assert.assertEquals(509, configuration.getCairoConfiguration().getDetachedMkDirMode());
        Assert.assertEquals(8, configuration.getCairoConfiguration().getBindVariablePoolSize());
        Assert.assertEquals(256, configuration.getCairoConfiguration().getQueryRegistryPoolSize());
        Assert.assertEquals(3, configuration.getCairoConfiguration().getCountDistinctCapacity());
        Assert.assertEquals(0.7, configuration.getCairoConfiguration().getCountDistinctLoadFactor(), 0.000001);

        Assert.assertEquals(100000, configuration.getCairoConfiguration().getParallelIndexThreshold());
        Assert.assertEquals(10, configuration.getCairoConfiguration().getReaderPoolMaxSegments());
        Assert.assertEquals(1_000, configuration.getCairoConfiguration().getSpinLockTimeout());
        Assert.assertEquals(1024, configuration.getCairoConfiguration().getSqlCharacterStoreCapacity());
        Assert.assertEquals(64, configuration.getCairoConfiguration().getSqlCharacterStoreSequencePoolCapacity());
        Assert.assertEquals(4096, configuration.getCairoConfiguration().getSqlColumnPoolCapacity());
        Assert.assertEquals(8192, configuration.getCairoConfiguration().getSqlExpressionPoolCapacity());
        Assert.assertEquals(0.7, configuration.getCairoConfiguration().getSqlFastMapLoadFactor(), 0.0000001);
        Assert.assertEquals(64, configuration.getCairoConfiguration().getSqlJoinContextPoolCapacity());
        Assert.assertEquals(2048, configuration.getCairoConfiguration().getSqlLexerPoolCapacity());
        Assert.assertEquals(32, configuration.getCairoConfiguration().getSqlSmallMapKeyCapacity());
        Assert.assertEquals(32 * 1024, configuration.getCairoConfiguration().getSqlSmallMapPageSize());
        Assert.assertEquals(Integer.MAX_VALUE, configuration.getCairoConfiguration().getSqlMapMaxPages());
        Assert.assertEquals(Integer.MAX_VALUE, configuration.getCairoConfiguration().getSqlMapMaxResizes());
        Assert.assertEquals(32, configuration.getCairoConfiguration().getSqlUnorderedMapMaxEntrySize());
        Assert.assertEquals(1024, configuration.getCairoConfiguration().getSqlModelPoolCapacity());
        Assert.assertEquals(10_000, configuration.getCairoConfiguration().getSqlMaxNegativeLimit());
        Assert.assertEquals(4096, configuration.getCairoConfiguration().getSqlMaxGroupingSets());
        Assert.assertEquals(128 * 1024, configuration.getCairoConfiguration().getSqlSortKeyPageSize());
        Assert.assertEquals(Long.MAX_VALUE, configuration.getCairoConfiguration().getSqlSortKeyMaxBytes());
        Assert.assertEquals(128 * 1024, configuration.getCairoConfiguration().getSqlSortLightValuePageSize());
        Assert.assertEquals(Long.MAX_VALUE, configuration.getCairoConfiguration().getSqlSortLightValueMaxBytes());
        Assert.assertEquals(16 * 1024 * 1024, configuration.getCairoConfiguration().getSqlHashJoinValuePageSize());
        Assert.assertEquals(Integer.MAX_VALUE, configuration.getCairoConfiguration().getSqlHashJoinValueMaxPages());
        Assert.assertEquals(131_072, configuration.getCairoConfiguration().getSqlHorizonJoinBwdScanAbsoluteThreshold());
        Assert.assertEquals(1_024, configuration.getCairoConfiguration().getSqlHorizonJoinBwdScanMinGap());
        Assert.assertEquals(8, configuration.getCairoConfiguration().getSqlHorizonJoinBwdScanSwitchFactor());
        Assert.assertEquals(10_000, configuration.getCairoConfiguration().getSqlHorizonJoinMaxOffsets());
        Assert.assertEquals(1000, configuration.getCairoConfiguration().getSqlLatestByRowCount());
        Assert.assertEquals(128 * 1024, configuration.getCairoConfiguration().getSqlHashJoinLightValuePageSize());
        Assert.assertEquals(Integer.MAX_VALUE, configuration.getCairoConfiguration().getSqlHashJoinLightValueMaxPages());
        Assert.assertEquals(64, configuration.getCairoConfiguration().getSqlAsOfJoinLookAhead());
        Assert.assertEquals(10_000_000, configuration.getCairoConfiguration().getSqlAsOfJoinMapEvacuationThreshold());
        Assert.assertEquals(10_000_000, configuration.getCairoConfiguration().getSqlAsOfJoinShortCircuitCacheCapacity());
        Assert.assertEquals(1_000_000, configuration.getCairoConfiguration().getSqlJoinSymbolTranslationCacheCapacity());
        Assert.assertEquals(16 * 1024 * 1024, configuration.getCairoConfiguration().getSqlSortValuePageSize());
        Assert.assertEquals(Long.MAX_VALUE, configuration.getCairoConfiguration().getSqlSortValueMaxBytes());
        Assert.assertEquals(10000, configuration.getCairoConfiguration().getWorkStealTimeoutNanos());
        Assert.assertTrue(configuration.getCairoConfiguration().isParallelIndexingEnabled());
        Assert.assertEquals(16 * 1024, configuration.getCairoConfiguration().getSqlJoinMetadataPageSize());
        Assert.assertEquals(Integer.MAX_VALUE, configuration.getCairoConfiguration().getSqlJoinMetadataMaxResizes());
        Assert.assertEquals(64, configuration.getCairoConfiguration().getWindowColumnPoolCapacity());
        Assert.assertEquals(128, configuration.getCairoConfiguration().getSqlWindowMaxRecursion());
        Assert.assertEquals(1000, configuration.getCairoConfiguration().getSqlExpressionMaxDepth());
        Assert.assertEquals(512 * 1024, configuration.getCairoConfiguration().getSqlWindowTreeKeyPageSize());
        Assert.assertEquals(Long.MAX_VALUE, configuration.getCairoConfiguration().getSqlWindowTreeKeyMaxBytes());
        Assert.assertEquals(1024 * 1024, configuration.getCairoConfiguration().getSqlWindowStorePageSize());
        Assert.assertEquals(Integer.MAX_VALUE, configuration.getCairoConfiguration().getSqlWindowStoreMaxPages());
        Assert.assertEquals(Long.MAX_VALUE, configuration.getCairoConfiguration().getSqlWindowCacheMaxBytes());
        Assert.assertEquals(512 * 1024, configuration.getCairoConfiguration().getSqlWindowRowIdPageSize());
        Assert.assertEquals(Long.MAX_VALUE, configuration.getCairoConfiguration().getSqlWindowRowIdMaxBytes());
        Assert.assertEquals(128, configuration.getCairoConfiguration().getWithClauseModelPoolCapacity());
        Assert.assertEquals(16, configuration.getCairoConfiguration().getRenameTableModelPoolCapacity());
        Assert.assertEquals(64, configuration.getCairoConfiguration().getInsertModelPoolCapacity());
        Assert.assertEquals(8, configuration.getCairoConfiguration().getCompileViewModelPoolCapacity());
        Assert.assertEquals(1_000_000, configuration.getCairoConfiguration().getInsertModelBatchSize());
        Assert.assertEquals(16, configuration.getCairoConfiguration().getCreateTableColumnModelPoolCapacity());
        Assert.assertEquals(1_000_000, configuration.getCairoConfiguration().getCreateTableModelBatchSize());
        Assert.assertEquals(1, configuration.getCairoConfiguration().getPartitionPurgeListCapacity());
        Assert.assertEquals(ff.allowMixedIO(root), configuration.getCairoConfiguration().isWriterMixedIOEnabled());
        Assert.assertEquals(CairoConfiguration.O_NONE, configuration.getCairoConfiguration().getWriterFileOpenOpts());
        Assert.assertTrue(configuration.getCairoConfiguration().isIOURingEnabled());
        Assert.assertEquals(64, configuration.getCairoConfiguration().getPreferencesStringPoolCapacity());

        // cannot assert for exact number as it is platform dependant
        Assert.assertTrue(configuration.getCairoConfiguration().getSqlCompilerPoolCapacity() > 0);

        Assert.assertEquals(0, configuration.getLineUdpReceiverConfiguration().getBindIPv4Address());
        Assert.assertEquals(9009, configuration.getLineUdpReceiverConfiguration().getPort());
        Assert.assertEquals(-402587133, configuration.getLineUdpReceiverConfiguration().getGroupIPv4Address());
        Assert.assertEquals(1000000, configuration.getLineUdpReceiverConfiguration().getCommitRate());
        Assert.assertEquals(PartitionBy.DAY, configuration.getLineUdpReceiverConfiguration().getDefaultPartitionBy());
        Assert.assertEquals(2048, configuration.getLineUdpReceiverConfiguration().getMsgBufferSize());
        Assert.assertEquals(10000, configuration.getLineUdpReceiverConfiguration().getMsgCount());
        Assert.assertEquals(8388608, configuration.getLineUdpReceiverConfiguration().getReceiveBufferSize());
        Assert.assertFalse(configuration.getLineUdpReceiverConfiguration().isEnabled());
        Assert.assertEquals(-1, configuration.getLineUdpReceiverConfiguration().ownThreadAffinity());
        Assert.assertFalse(configuration.getLineUdpReceiverConfiguration().ownThread());

        Assert.assertEquals(0.05, configuration.getCairoConfiguration().getSqlParallelFilterPreTouchThreshold(), 0.000001);
        Assert.assertTrue(configuration.getCairoConfiguration().isSqlParallelTopKEnabled());
        Assert.assertTrue(configuration.getCairoConfiguration().isSqlParallelWindowJoinEnabled());
        Assert.assertTrue(configuration.getCairoConfiguration().isSqlParallelGroupByEnabled());
        Assert.assertTrue(configuration.getCairoConfiguration().isSqlParallelHashJoinGroupByEnabled());
        Assert.assertTrue(configuration.getCairoConfiguration().isSqlStreamGroupByEnabled());
        Assert.assertEquals(300_000, configuration.getCairoConfiguration().getSqlParallelHashJoinGroupByBuildParallelMinRows());
        Assert.assertEquals(32_768, configuration.getCairoConfiguration().getSqlParallelHashJoinGroupByBuildRowsPerPartition());
        Assert.assertEquals(128 * Numbers.SIZE_1MB, configuration.getCairoConfiguration().getSqlParallelHashJoinGroupByPayloadCopyMaxSize());
        Assert.assertEquals(0.4, configuration.getCairoConfiguration().getSqlParallelHashJoinGroupByPayloadCopyMinProbeRatio(), 0.000001);
        Assert.assertEquals(0.125, configuration.getCairoConfiguration().getSqlParallelHashJoinGroupByPayloadCopyParallelMinProbeRatio(), 0.000001);
        Assert.assertTrue(configuration.getCairoConfiguration().isSqlParallelHashJoinEnabled());
        Assert.assertEquals(100_000, configuration.getCairoConfiguration().getSqlParallelHashJoinPageFrameMaxRows());
        // A probe frame's rows: the smaller of the page frame maximum, 1,000,000, and the join's own,
        // 100,000.
        Assert.assertEquals(100_000, configuration.getCairoConfiguration().getSqlParallelHashJoinTaskOutputMaxRows());
        // The query worker count, and with it the dispatch limit and the queue capacity, depends on
        // the host's CPUs: min(dispatch limit, queue capacity) probe frames of 100,000 rows at 48
        // bytes.
        Assert.assertEquals(
                Math.min(
                        configuration.getCairoConfiguration().getSqlParallelFilterDispatchLimit(),
                        configuration.getCairoConfiguration().getPageFrameReduceQueueCapacity()
                ) * 4_800_000L,
                configuration.getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize()
        );
        Assert.assertTrue(configuration.getCairoConfiguration().isSqlParallelReadParquetEnabled());
        Assert.assertTrue(configuration.getCairoConfiguration().isSqlParquetRowGroupPruningEnabled());
        Assert.assertEquals(256L * Numbers.SIZE_1MB, configuration.getCairoConfiguration().getSqlParquetCacheMemorySize());
        Assert.assertEquals(16, configuration.getCairoConfiguration().getSqlParallelWorkStealingThreshold());
        Assert.assertEquals(50_000, configuration.getCairoConfiguration().getSqlParallelWorkStealingSpinTimeout());
        Assert.assertEquals(1_000_000, configuration.getCairoConfiguration().getSqlPageFrameMaxRows());
        Assert.assertEquals(100_000, configuration.getCairoConfiguration().getSqlPageFrameMinRows());
        Assert.assertEquals(1_000, configuration.getCairoConfiguration().getSqlPageFrameRampStartRows());
        Assert.assertEquals(256, configuration.getCairoConfiguration().getPageFrameReduceRowIdListCapacity());
        Assert.assertEquals(16, configuration.getCairoConfiguration().getPageFrameReduceColumnListCapacity());
        Assert.assertEquals(2048, configuration.getCairoConfiguration().getGroupByBatchSize());
        Assert.assertEquals(10_000, configuration.getCairoConfiguration().getGroupByShardingThreshold());
        Assert.assertTrue(configuration.getCairoConfiguration().isGroupByPresizeEnabled());
        Assert.assertEquals(100_000_000, configuration.getCairoConfiguration().getGroupByPresizeMaxCapacity());
        Assert.assertEquals(Numbers.SIZE_1GB, configuration.getCairoConfiguration().getGroupByPresizeMaxHeapSize());
        Assert.assertEquals(128 * 1024, configuration.getCairoConfiguration().getGroupByAllocatorDefaultChunkSize());
        Assert.assertEquals(5_000_000, configuration.getCairoConfiguration().getGroupByParallelTopKThreshold());
        Assert.assertTrue(configuration.getCairoConfiguration().isSqlOrderBySortEnabled());

        Assert.assertEquals(SqlJitMode.JIT_MODE_ENABLED, configuration.getCairoConfiguration().getSqlJitMode());
        Assert.assertEquals(8192, configuration.getCairoConfiguration().getSqlJitIRMemoryPageSize());
        Assert.assertTrue(configuration.getCairoConfiguration().isSqlLatestByJitEnabled());
        Assert.assertEquals(8, configuration.getCairoConfiguration().getSqlJitIRMemoryMaxPages());
        Assert.assertEquals(4096, configuration.getCairoConfiguration().getSqlJitBindVarsMemoryPageSize());
        Assert.assertEquals(8, configuration.getCairoConfiguration().getSqlJitBindVarsMemoryMaxPages());
        Assert.assertFalse(configuration.getCairoConfiguration().isSqlJitDebugEnabled());

        Assert.assertEquals(8192, configuration.getCairoConfiguration().getRndFunctionMemoryPageSize());
        Assert.assertEquals(128, configuration.getCairoConfiguration().getRndFunctionMemoryMaxPages());

        // statics
        Assert.assertSame(FilesFacadeImpl.INSTANCE, configuration.getHttpServerConfiguration().getStaticContentProcessorConfiguration().getFilesFacade());
        Assert.assertSame(MillisecondClockImpl.INSTANCE, configuration.getHttpServerConfiguration().getClock());
        Assert.assertSame(MillisecondClockImpl.INSTANCE, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getMillisecondClock());
        Assert.assertSame(NanosecondClockImpl.INSTANCE, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getNanosecondClock());
        Assert.assertSame(NetworkFacadeImpl.INSTANCE, configuration.getHttpServerConfiguration().getNetworkFacade());
        Assert.assertSame(EpollFacadeImpl.INSTANCE, configuration.getHttpServerConfiguration().getEpollFacade());
        Assert.assertSame(SelectFacadeImpl.INSTANCE, configuration.getHttpServerConfiguration().getSelectFacade());
        Assert.assertTrue(FilesFacadeImpl.class.isAssignableFrom(configuration.getCairoConfiguration().getFilesFacade().getClass()));
        Assert.assertSame(MillisecondClockImpl.INSTANCE, configuration.getCairoConfiguration().getMillisecondClock());
        Assert.assertSame(MicrosecondClockImpl.INSTANCE, configuration.getCairoConfiguration().getMicrosecondClock());
        Assert.assertSame(NetworkFacadeImpl.INSTANCE, configuration.getLineUdpReceiverConfiguration().getNetworkFacade());
        Assert.assertEquals("http-server", configuration.getHttpServerConfiguration().getDispatcherLogName());

        TestUtils.assertEquals(new File(root, "db").getAbsolutePath(), configuration.getCairoConfiguration().getDbRoot());
        TestUtils.assertEquals(new File(root, "conf").getAbsolutePath(), configuration.getCairoConfiguration().getConfRoot());
        TestUtils.assertEquals(new File(root, TableUtils.LEGACY_CHECKPOINT_DIRECTORY).getAbsolutePath(), configuration.getCairoConfiguration().getLegacyCheckpointRoot());
        TestUtils.assertEquals(new File(root, TableUtils.CHECKPOINT_DIRECTORY).getAbsolutePath(), configuration.getCairoConfiguration().getCheckpointRoot());

        Assert.assertEquals("", configuration.getCairoConfiguration().getSnapshotInstanceId());
        Assert.assertTrue(configuration.getCairoConfiguration().isCheckpointRecoveryEnabled());

        // assert mime types
        TestUtils.assertEquals("application/json", configuration.getHttpServerConfiguration().getStaticContentProcessorConfiguration().getMimeTypesCache().get(new Utf8String("json")));

        Assert.assertEquals(500_000, configuration.getCairoConfiguration().getMaxUncommittedRows());
        Assert.assertEquals(1_000_000, configuration.getCairoConfiguration().getO3MinLag());
        Assert.assertEquals(600_000_000, configuration.getCairoConfiguration().getO3MaxLag());
        Assert.assertEquals(8388608, configuration.getCairoConfiguration().getO3ColumnMemorySize());
        Assert.assertEquals(262144, configuration.getCairoConfiguration().getSystemO3ColumnMemorySize());

        // influxdb line TCP protocol
        Assert.assertTrue(configuration.getLineTcpReceiverConfiguration().isEnabled());
        Assert.assertTrue(configuration.getLineTcpReceiverConfiguration().logMessageOnError());
        Assert.assertEquals(256, configuration.getLineTcpReceiverConfiguration().getLimit());
        Assert.assertEquals(0, configuration.getLineTcpReceiverConfiguration().getBindIPv4Address());
        Assert.assertEquals(9009, configuration.getLineTcpReceiverConfiguration().getBindPort());
        Assert.assertEquals(256, configuration.getLineTcpReceiverConfiguration().getEventCapacity());
        Assert.assertEquals(256, configuration.getLineTcpReceiverConfiguration().getIOQueueCapacity());
        Assert.assertEquals(0, configuration.getLineTcpReceiverConfiguration().getTimeout());
        Assert.assertEquals(5000, configuration.getLineTcpReceiverConfiguration().getQueueTimeout());
        Assert.assertEquals(256, configuration.getLineTcpReceiverConfiguration().getInterestQueueCapacity());
        Assert.assertEquals(256, configuration.getLineTcpReceiverConfiguration().getListenBacklog());
        Assert.assertEquals(8, configuration.getLineTcpReceiverConfiguration().getConnectionPoolInitialCapacity());
        Assert.assertEquals(CommonUtils.TIMESTAMP_UNIT_NANOS, configuration.getLineTcpReceiverConfiguration().getTimestampUnit());
        Assert.assertEquals(131072, configuration.getLineTcpReceiverConfiguration().getRecvBufferSize());
        Assert.assertEquals(-1, configuration.getLineTcpReceiverConfiguration().getNetRecvBufferSize());
        Assert.assertEquals(-1, configuration.getLineTcpReceiverConfiguration().getSendBufferSize());
        Assert.assertEquals(-1, configuration.getLineTcpReceiverConfiguration().getNetSendBufferSize());
        Assert.assertEquals(500, configuration.getLineTcpReceiverConfiguration().getAcceptLoopTimeout());
        Assert.assertEquals(32768, configuration.getLineTcpReceiverConfiguration().getMaxMeasurementSize());
        Assert.assertEquals(128, configuration.getLineTcpReceiverConfiguration().getWriterQueueCapacity());
        Assert.assertEquals(0, configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().getWorkerCount());
        Assert.assertEquals(10, configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().getYieldThreshold());
        Assert.assertEquals(7_000, configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().getNapThreshold());
        Assert.assertEquals(10_000, configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().getSleepThreshold());
        Assert.assertArrayEquals(new int[]{}, configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().getWorkerAffinity());
        Assert.assertFalse(configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().haltOnError());
        Assert.assertEquals(10, configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration().getYieldThreshold());
        Assert.assertEquals(7_000, configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration().getNapThreshold());
        Assert.assertEquals(10_000, configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration().getSleepThreshold());
        Assert.assertFalse(configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration().haltOnError());
        Assert.assertEquals(1000, configuration.getLineTcpReceiverConfiguration().getMaintenanceInterval());
        Assert.assertEquals(PropServerConfiguration.COMMIT_INTERVAL_DEFAULT, configuration.getLineTcpReceiverConfiguration().getCommitIntervalDefault());
        Assert.assertEquals(PartitionBy.DAY, configuration.getLineTcpReceiverConfiguration().getDefaultPartitionBy());
        Assert.assertEquals(500, configuration.getLineTcpReceiverConfiguration().getWriterIdleTimeout());
        Assert.assertEquals(0, configuration.getCairoConfiguration().getSampleByIndexSearchPageSize());
        Assert.assertTrue(configuration.getCairoConfiguration().getSampleByDefaultAlignmentCalendar());
        Assert.assertEquals(256, configuration.getCairoConfiguration().getWriterCommandQueueCapacity());
        Assert.assertEquals(2048, configuration.getCairoConfiguration().getWriterCommandQueueSlotSize());
        Assert.assertEquals(500, configuration.getCairoConfiguration().getWriterAsyncCommandBusyWaitTimeout());
        Assert.assertEquals(30_000, configuration.getCairoConfiguration().getWriterAsyncCommandMaxTimeout());
        Assert.assertEquals(1023, configuration.getCairoConfiguration().getWriterTickRowsCountMod());
        Assert.assertEquals(ColumnType.DOUBLE, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForFloat());
        Assert.assertEquals(ColumnType.LONG, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());
        Assert.assertFalse(configuration.getLineTcpReceiverConfiguration().isUseLegacyStringDefault());
        Assert.assertTrue(configuration.getLineTcpReceiverConfiguration().getDisconnectOnError());

        Assert.assertTrue(configuration.getHttpServerConfiguration().getLineHttpProcessorConfiguration().logMessageOnError());

        Assert.assertTrue(configuration.getHttpServerConfiguration().getHttpContextConfiguration().getServerKeepAlive());
        Assert.assertEquals("HTTP/1.1 ", configuration.getHttpServerConfiguration().getHttpContextConfiguration().getHttpVersion());

        Assert.assertEquals("[DEVELOPMENT]", configuration.getCairoConfiguration().getBuildInformation().getSwVersion());
        Assert.assertEquals("unknown", configuration.getCairoConfiguration().getBuildInformation().getJdkVersion());
        Assert.assertEquals("unknown", configuration.getCairoConfiguration().getBuildInformation().getCommitHash());

        Assert.assertFalse(configuration.getMetricsConfiguration().isEnabled());
        Assert.assertTrue(configuration.getMetricsConfiguration().isPersistEnabled());
        Assert.assertFalse(configuration.getMetrics().isScrapeEnabled());
        Assert.assertEquals(1_000_000, configuration.getMetricsConfiguration().getPersistIntervalMicros());
        Assert.assertEquals(-1, configuration.getMetricsConfiguration().getPersistSyncIntervalMicros());
        Assert.assertEquals(60_000_000, configuration.getMetricsConfiguration().getPersistVirtualIntervalMicros());
        Assert.assertTrue(configuration.getMetricsConfiguration().isPersistParquetEnabled());
        TestUtils.assertEquals("1 WEEK", configuration.getMetricsConfiguration().getPersistTtl());
        Assert.assertTrue(configuration.getMemoryConfiguration().isMemoryUsageLogEnabled());
        Assert.assertEquals(60_000, configuration.getMemoryConfiguration().getMemoryUsageLogInterval());
        Assert.assertFalse(configuration.getCairoConfiguration().isQueryTracingEnabled());

        Assert.assertEquals(4, configuration.getCairoConfiguration().getQueryCacheEventQueueCapacity());
        Assert.assertEquals(16777216, configuration.getCairoConfiguration().getDataAppendPageSize());
        Assert.assertEquals(262144, configuration.getCairoConfiguration().getSystemDataAppendPageSize());
        Assert.assertEquals(524288, configuration.getCairoConfiguration().getDataIndexKeyAppendPageSize());
        Assert.assertEquals(16777216, configuration.getCairoConfiguration().getDataIndexValueAppendPageSize());
        Assert.assertEquals(Files.PAGE_SIZE, configuration.getCairoConfiguration().getMiscAppendPageSize());
        Assert.assertEquals(Files.PAGE_SIZE, configuration.getCairoConfiguration().getSymbolTableMinAllocationPageSize());
        Assert.assertEquals(2.0, configuration.getHttpServerConfiguration().getWaitProcessorConfiguration().getExponentialWaitMultiplier(), 0.00001);

        Assert.assertEquals(128, configuration.getCairoConfiguration().getColumnPurgeQueueCapacity());
        Assert.assertEquals(10.0, configuration.getCairoConfiguration().getColumnPurgeRetryDelayMultiplier(), 0.00001);
        Assert.assertEquals(60000000, configuration.getCairoConfiguration().getColumnPurgeRetryDelayLimit());
        Assert.assertEquals(10000, configuration.getCairoConfiguration().getColumnPurgeRetryDelay());

        // PG wire
        Assert.assertEquals(64, configuration.getPGWireConfiguration().getLimit());
        Assert.assertEquals(500, configuration.getPGWireConfiguration().getAcceptLoopTimeout());
        Assert.assertEquals(2, configuration.getPGWireConfiguration().getBinParamCountCapacity());
        Assert.assertTrue(configuration.getPGWireConfiguration().isSelectCacheEnabled());
        Assert.assertEquals(32, configuration.getPGWireConfiguration().getConcurrentCacheConfiguration().getBlocks());
        Assert.assertEquals(Math.max(configuration.getSharedWorkerPoolNetworkConfiguration().getWorkerCount(), 4), configuration.getPGWireConfiguration().getConcurrentCacheConfiguration().getRows());
        Assert.assertTrue(configuration.getPGWireConfiguration().isInsertCacheEnabled());
        Assert.assertEquals(4, configuration.getPGWireConfiguration().getInsertCacheBlockCount());
        Assert.assertEquals(4, configuration.getPGWireConfiguration().getInsertCacheRowCount());
        Assert.assertFalse(configuration.getPGWireConfiguration().readOnlySecurityContext());
        Assert.assertEquals("quest", configuration.getPGWireConfiguration().getDefaultPassword());
        Assert.assertEquals("admin", configuration.getPGWireConfiguration().getDefaultUsername());
        Assert.assertFalse(configuration.getPGWireConfiguration().isReadOnlyUserEnabled());
        Assert.assertEquals("quest", configuration.getPGWireConfiguration().getReadOnlyPassword());
        Assert.assertEquals("user", configuration.getPGWireConfiguration().getReadOnlyUsername());
        Assert.assertEquals(10_000, configuration.getPGWireConfiguration().getNamedStatementLimit());

        Assert.assertEquals(128, configuration.getCairoConfiguration().getColumnPurgeQueueCapacity());
        Assert.assertEquals(127, configuration.getCairoConfiguration().getMaxFileNameLength());
        Assert.assertEquals(127, configuration.getLineTcpReceiverConfiguration().getMaxFileNameLength());
        Assert.assertEquals(127, configuration.getLineUdpReceiverConfiguration().getMaxFileNameLength());

        Assert.assertTrue(configuration.getLineTcpReceiverConfiguration().getAutoCreateNewColumns());
        Assert.assertTrue(configuration.getLineUdpReceiverConfiguration().getAutoCreateNewColumns());
        Assert.assertTrue(configuration.getLineTcpReceiverConfiguration().getAutoCreateNewTables());
        Assert.assertTrue(configuration.getLineUdpReceiverConfiguration().getAutoCreateNewTables());

        Assert.assertEquals(TableUtils.ATTACHABLE_DIR_MARKER, configuration.getCairoConfiguration().getAttachPartitionSuffix());
        Assert.assertFalse(configuration.getCairoConfiguration().attachPartitionCopy());

        Assert.assertEquals(30_000, configuration.getCairoConfiguration().getWalPurgeInterval());
        Assert.assertEquals(3, configuration.getCairoConfiguration().getWalRecreateDistressedSequencerAttempts());
        Assert.assertEquals(120_000, configuration.getCairoConfiguration().getInactiveWalWriterTTL());
        Assert.assertEquals(60_000, configuration.getCairoConfiguration().getInactiveViewWalWriterTTL());
        Assert.assertEquals(4096, configuration.getCairoConfiguration().getWalTxnNotificationQueueCapacity());
        Assert.assertTrue(configuration.getCairoConfiguration().isWalSupported());
        Assert.assertTrue(configuration.getCairoConfiguration().getWalEnabledDefault());
        Assert.assertTrue(configuration.getCairoConfiguration().isWalApplyEnabled());
        Assert.assertTrue(configuration.getWalApplyPoolConfiguration().isEnabled());
        Assert.assertFalse(configuration.getWalApplyPoolConfiguration().haltOnError());
        Assert.assertEquals("wal-apply", configuration.getWalApplyPoolConfiguration().getPoolName());
        Assert.assertTrue(configuration.getWalApplyPoolConfiguration().getWorkerCount() >= 2);
        Assert.assertTrue(configuration.getWalApplyPoolConfiguration().getWorkerCount() <= 4);
        Assert.assertEquals(10, configuration.getWalApplyPoolConfiguration().getSleepTimeout());
        Assert.assertEquals(7_000, configuration.getWalApplyPoolConfiguration().getNapThreshold());
        Assert.assertEquals(10_000, configuration.getWalApplyPoolConfiguration().getSleepThreshold());
        Assert.assertEquals(1000, configuration.getWalApplyPoolConfiguration().getYieldThreshold());
        Assert.assertEquals(200, configuration.getCairoConfiguration().getWalApplyLookAheadTransactionCount());
        Assert.assertEquals(25, configuration.getCairoConfiguration().getWalApplyBlockMemoryPercent());
        Assert.assertEquals(configuration.getWalApplyPoolConfiguration().getWorkerCount(), configuration.getCairoConfiguration().getWalApplyWorkerCount());
        Assert.assertEquals(75 * Numbers.SIZE_1MB, configuration.getCairoConfiguration().getWalApplyBlockSize());
        Assert.assertEquals(100_000_000, configuration.getCairoConfiguration().getWalApplyBlockMaxRows());
        Assert.assertEquals(4, configuration.getCairoConfiguration().getO3LagCalculationWindowsSize());
        Assert.assertEquals(200_000, configuration.getCairoConfiguration().getWalSegmentRolloverRowCount());
        Assert.assertEquals(20.0d, configuration.getCairoConfiguration().getWalLagRowsMultiplier(), 0.00001);
        Assert.assertEquals(-1, configuration.getCairoConfiguration().getWalMaxLagTxnCount());
        Assert.assertEquals(1048576, configuration.getCairoConfiguration().getWalDataAppendPageSize());
        Assert.assertEquals(262144, configuration.getCairoConfiguration().getSystemWalDataAppendPageSize());
        Assert.assertTrue(configuration.getCairoConfiguration().isTableTypeConversionEnabled());
        Assert.assertEquals(-1, configuration.getCairoConfiguration().getWalWriterMadviseMode());
        Assert.assertEquals(10, configuration.getCairoConfiguration().getWalWriterPoolMaxSegments());
        Assert.assertTrue(configuration.getCairoConfiguration().isWalApplyParallelSqlEnabled());

        Assert.assertEquals(20, configuration.getCairoConfiguration().getO3LastPartitionMaxSplits());
        Assert.assertEquals(20, configuration.getCairoConfiguration().getO3PartitionMaxSplits());
        Assert.assertTrue(configuration.getCairoConfiguration().isO3PartitionMergeAppendEnabled());
        Assert.assertTrue(new DefaultCairoConfiguration(root).isO3PartitionMergeAppendEnabled());
        Assert.assertEquals(0.5, configuration.getCairoConfiguration().getPartitionCompactionTablePressureDeadRatio(), 0.0);
        Assert.assertEquals(50 * Numbers.SIZE_1MB, configuration.getCairoConfiguration().getPartitionO3SplitMinSize());
        Assert.assertFalse(configuration.getCairoConfiguration().getTextConfiguration().isUseLegacyStringDefault());

        Assert.assertTrue(configuration.getMatViewRefreshPoolConfiguration().isEnabled());
        Assert.assertTrue(configuration.getMatViewRefreshPoolConfiguration().getWorkerCount() > 0);
        Assert.assertFalse(configuration.getMatViewRefreshPoolConfiguration().haltOnError());
        Assert.assertEquals("mat-view-refresh", configuration.getMatViewRefreshPoolConfiguration().getPoolName());
        Assert.assertEquals(10, configuration.getMatViewRefreshPoolConfiguration().getSleepTimeout());
        Assert.assertEquals(7_000, configuration.getMatViewRefreshPoolConfiguration().getNapThreshold());
        Assert.assertEquals(10_000, configuration.getMatViewRefreshPoolConfiguration().getSleepThreshold());
        Assert.assertEquals(1000, configuration.getMatViewRefreshPoolConfiguration().getYieldThreshold());

        Assert.assertTrue(configuration.getExportPoolConfiguration().isEnabled());
        Assert.assertTrue(configuration.getExportPoolConfiguration().getWorkerCount() > 0);
        Assert.assertFalse(configuration.getExportPoolConfiguration().haltOnError());
        Assert.assertEquals("export", configuration.getExportPoolConfiguration().getPoolName());
        Assert.assertEquals(10, configuration.getExportPoolConfiguration().getSleepTimeout());
        Assert.assertEquals(7_000, configuration.getExportPoolConfiguration().getNapThreshold());
        Assert.assertEquals(10_000, configuration.getExportPoolConfiguration().getSleepThreshold());
        Assert.assertEquals(1000, configuration.getExportPoolConfiguration().getYieldThreshold());

        Assert.assertFalse(configuration.getCairoConfiguration().useWithinLatestByOptimisation());
    }

    @Test
    public void testInvalidCairoCommitModeFailsClosed() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_COMMIT_MODE.getPropertyPath(), "adaptve");
        try {
            newPropServerConfiguration(properties);
            Assert.fail("a commit-mode typo must not silently downgrade the database to nosync");
        } catch (ServerConfigurationException expected) {
            TestUtils.assertContains(expected.getMessage(), "invalid configuration value");
            TestUtils.assertContains(expected.getMessage(), PropertyKey.CAIRO_COMMIT_MODE.getPropertyPath());
            TestUtils.assertContains(expected.getMessage(), "adaptve");
        }
    }

    @Test
    public void testCommitIntervalDefault() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("line.tcp.commit.interval.default", "0");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(PropServerConfiguration.COMMIT_INTERVAL_DEFAULT, configuration.getLineTcpReceiverConfiguration().getCommitIntervalDefault());

        properties.setProperty("line.tcp.commit.interval.default", "-1");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(PropServerConfiguration.COMMIT_INTERVAL_DEFAULT, configuration.getLineTcpReceiverConfiguration().getCommitIntervalDefault());

        properties.setProperty("line.tcp.commit.interval.default", "1000");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(1000, configuration.getLineTcpReceiverConfiguration().getCommitIntervalDefault());
    }

    @Test
    public void testCommitModeAdaptiveDowngrade() throws Exception {
        // NOSYNC takes the downgrade setting: named, in upper case, or as the default mode.
        for (String mode : new String[]{null, "nosync", "NOSYNC"}) {
            final Properties properties = new Properties();
            if (mode != null) {
                properties.setProperty(PropertyKey.CAIRO_COMMIT_MODE.getPropertyPath(), mode);
            }
            Assert.assertFalse(mode, newPropServerConfiguration(properties).getCairoConfiguration().isCommitModeAdaptiveDowngrade());
            properties.setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE.getPropertyPath(), "false");
            Assert.assertFalse(mode, newPropServerConfiguration(properties).getCairoConfiguration().isCommitModeAdaptiveDowngrade());
            properties.setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE.getPropertyPath(), "true");
            final CairoConfiguration configuration = newPropServerConfiguration(properties).getCairoConfiguration();
            Assert.assertTrue(mode, configuration.isCommitModeAdaptiveDowngrade());
            Assert.assertEquals(mode, CommitMode.NOSYNC, configuration.getCommitMode());
        }

        // The setting off, every other mode starts as before.
        for (String mode : new String[]{"async", "sync", "adaptive"}) {
            final Properties properties = new Properties();
            properties.setProperty(PropertyKey.CAIRO_COMMIT_MODE.getPropertyPath(), mode);
            properties.setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE.getPropertyPath(), "false");
            final CairoConfiguration configuration = newPropServerConfiguration(properties).getCairoConfiguration();
            Assert.assertEquals(mode, CommitMode.fromString(mode), configuration.getCommitMode());
            Assert.assertFalse(mode, configuration.isCommitModeAdaptiveDowngrade());
        }
    }

    @Test
    public void testCommitModeAdaptiveDowngradeRefusedOutsideNosync() throws Exception {
        // The start that unlocks the tables for an older release runs NOSYNC only: the server must not start
        // with the setting in any other mode.
        for (String mode : new String[]{"async", "sync", "adaptive", "ADAPTIVE"}) {
            final Properties properties = new Properties();
            properties.setProperty(PropertyKey.CAIRO_COMMIT_MODE.getPropertyPath(), mode);
            properties.setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE.getPropertyPath(), "true");
            try {
                newPropServerConfiguration(properties);
                Assert.fail("the downgrade setting must not start under " + mode);
            } catch (ServerConfigurationException expected) {
                Assert.assertEquals(
                        "cairo.commit.mode.adaptive.downgrade=true requires cairo.commit.mode=nosync [mode=" + mode.toLowerCase() + ']',
                        expected.getMessage()
                );
            }
        }
    }

    @Test
    public void testBatchedColumnSyncForceDisable() throws Exception {
        // cairo.adaptive.epoch.column.sync.batched=false disables the batched save point column flush.
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_COLUMN_SYNC_BATCHED.getPropertyPath(), "false");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertFalse(configuration.getCairoConfiguration().isAdaptiveEpochColumnSyncBatched());
    }

    @Test
    public void testBrowserTlsTerminationEnabled() throws Exception {
        // both HTTP servers compare the Origin of a browser with Host, so both read the setting
        assertBrowserTlsTerminationEnabled(false, new Properties(), null);

        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.BROWSER_TLS_TERMINATION_ENABLED.getPropertyPath(), "true");
        assertBrowserTlsTerminationEnabled(true, properties, null);

        // the deprecated name still enables it, and the new name wins over it
        final Properties deprecated = new Properties();
        deprecated.setProperty(PropertyKey.QWP_BROWSER_TLS_TERMINATION_ENABLED.getPropertyPath(), "true");
        assertBrowserTlsTerminationEnabled(true, deprecated, null);
        deprecated.setProperty(PropertyKey.BROWSER_TLS_TERMINATION_ENABLED.getPropertyPath(), "false");
        assertBrowserTlsTerminationEnabled(false, deprecated, null);

        final Map<String, String> env = new HashMap<>();
        env.put(PropertyKey.BROWSER_TLS_TERMINATION_ENABLED.getEnvVarName(), "true");
        assertBrowserTlsTerminationEnabled(true, new Properties(), env);
        env.clear();
        env.put(PropertyKey.QWP_BROWSER_TLS_TERMINATION_ENABLED.getEnvVarName(), "true");
        assertBrowserTlsTerminationEnabled(true, new Properties(), env);
    }

    @Test
    public void testConfigKeysAreValidInDefaultConfs() throws Exception {
        String[] configFiles = {
                "../core/src/main/resources/io/questdb/site/conf/server.conf",
                "../pkg/ami/marketplace/assets/server.conf"
        };

        Properties properties = new Properties();
        PropServerConfiguration.PropertyValidator validator = new PropServerConfiguration.PropertyValidator();

        for (String configFile : configFiles) {
            java.nio.file.Path path = java.nio.file.Paths.get(configFile);
            if (!java.nio.file.Files.exists(path)) {
                Assert.fail("Config file not found: " + configFile);
            }

            try (java.io.BufferedReader reader = java.nio.file.Files.newBufferedReader(path, java.nio.charset.StandardCharsets.UTF_8)) {
                validateConfigKeys(reader, configFile, properties, validator);
            }
        }
    }

    @Test
    public void testContextPath() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.HTTP_CONTEXT_WEB_CONSOLE.getPropertyPath(), "/context");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals("/context", configuration.getHttpServerConfiguration().getContextPathWebConsole());

        properties.setProperty(PropertyKey.HTTP_CONTEXT_ILP.getPropertyPath(), "/ilp/write");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(1, configuration.getHttpServerConfiguration().getContextPathILP().size());
        Assert.assertEquals("/ilp/write", configuration.getHttpServerConfiguration().getContextPathILP().get(0));

        properties.setProperty(PropertyKey.HTTP_CONTEXT_ILP.getPropertyPath(), "/ilp/write,/write,/ilp");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(3, configuration.getHttpServerConfiguration().getContextPathILP().size());
        Assert.assertEquals("/ilp/write", configuration.getHttpServerConfiguration().getContextPathILP().get(0));
        Assert.assertEquals("/write", configuration.getHttpServerConfiguration().getContextPathILP().get(1));
        Assert.assertEquals("/ilp", configuration.getHttpServerConfiguration().getContextPathILP().get(2));
    }

    @Test
    public void testDefaultAddColumnTypeForFloat() throws Exception {
        Properties properties = new Properties();

        // default
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.DOUBLE, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForFloat());

        // empty
        properties.setProperty("line.float.default.column.type", "");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.DOUBLE, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForFloat());

        // double
        properties.setProperty("line.float.default.column.type", "DOUBLE");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.DOUBLE, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForFloat());

        // float
        properties.setProperty("line.float.default.column.type", "FLOAT");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.FLOAT, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForFloat());

        // lowercase
        properties.setProperty("line.float.default.column.type", "double");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.DOUBLE, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForFloat());

        // camel case
        properties.setProperty("line.float.default.column.type", "Float");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.FLOAT, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForFloat());

        // not allowed
        properties.setProperty("line.float.default.column.type", "STRING");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.DOUBLE, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForFloat());

        // not allowed
        properties.setProperty("line.float.default.column.type", "SHORT");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.DOUBLE, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForFloat());

        // nonexistent type
        properties.setProperty("line.float.default.column.type", "FLAT");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.DOUBLE, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForFloat());
    }

    @Test
    public void testDefaultAddColumnTypeForInteger() throws Exception {
        Properties properties = new Properties();

        // default
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.LONG, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());

        // empty
        properties.setProperty("line.integer.default.column.type", "");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.LONG, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());

        // long
        properties.setProperty("line.integer.default.column.type", "LONG");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.LONG, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());

        // int
        properties.setProperty("line.integer.default.column.type", "INT");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.INT, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());

        // short
        properties.setProperty("line.integer.default.column.type", "SHORT");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.SHORT, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());

        // byte
        properties.setProperty("line.integer.default.column.type", "BYTE");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.BYTE, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());

        // lowercase
        properties.setProperty("line.integer.default.column.type", "int");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.INT, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());

        // camel case
        properties.setProperty("line.integer.default.column.type", "Short");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.SHORT, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());

        // not allowed
        properties.setProperty("line.integer.default.column.type", "SYMBOL");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.LONG, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());

        // not allowed
        properties.setProperty("line.integer.default.column.type", "FLOAT");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.LONG, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());

        // nonexistent type
        properties.setProperty("line.integer.default.column.type", "BITE");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.LONG, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());
    }

    @Test
    public void testDefaultTimestampColumnType() throws Exception {
        Properties properties = new Properties();

        // default
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, configuration.getLineTcpReceiverConfiguration().getDefaultCreateTimestampColumnType());

        // empty
        properties.setProperty("line.timestamp.default.column.type", "");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, configuration.getLineTcpReceiverConfiguration().getDefaultCreateTimestampColumnType());

        // timestamp
        properties.setProperty("line.timestamp.default.column.type", "TIMESTAMP");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, configuration.getLineTcpReceiverConfiguration().getDefaultCreateTimestampColumnType());

        // timestamp_ns
        properties.setProperty("line.timestamp.default.column.type", "TIMESTAMP_NS");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.TIMESTAMP_NANO, configuration.getLineTcpReceiverConfiguration().getDefaultCreateTimestampColumnType());

        // lowercase
        properties.setProperty("line.timestamp.default.column.type", "timestamp");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, configuration.getLineTcpReceiverConfiguration().getDefaultCreateTimestampColumnType());

        // camel case
        properties.setProperty("line.timestamp.default.column.type", "Timestamp_Ns");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.TIMESTAMP_NANO, configuration.getLineTcpReceiverConfiguration().getDefaultCreateTimestampColumnType());

        // not allowed
        properties.setProperty("line.timestamp.default.column.type", "STRING");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, configuration.getLineTcpReceiverConfiguration().getDefaultCreateTimestampColumnType());

        // not allowed
        properties.setProperty("line.timestamp.default.column.type", "SHORT");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, configuration.getLineTcpReceiverConfiguration().getDefaultCreateTimestampColumnType());

        // nonexistent type
        properties.setProperty("line.timestamp.default.column.type", "TIMESTAMP_MS");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, configuration.getLineTcpReceiverConfiguration().getDefaultCreateTimestampColumnType());
    }

    @Test
    public void testDeprecatedConfigKeys() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("config.validation.strict", "true");
        properties.setProperty("http.min.bind.to", "0.0.0.0:0");

        // Using deprecated settings will not throw an exception, despite validation enabled.
        newPropServerConfiguration(properties);
    }

    @Test
    public void testDeprecatedMatViewOomRetryTimeoutKey() throws Exception {
        // cairo.mat.view.refresh.oom.retry.timeout is a removed live setting kept as a deprecated no-op
        // so that an existing server.conf carrying it still validates and starts, even under strict
        // validation. It must not throw and must not affect the live busy-retry backoff that supersedes it.
        Properties properties = new Properties();
        properties.setProperty("config.validation.strict", "true");
        properties.setProperty("cairo.mat.view.refresh.oom.retry.timeout", "200");
        properties.setProperty("cairo.mat.view.refresh.busy.retry.timeout", "5000");

        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        // The deprecated key is inert: only the live busy-retry timeout takes effect.
        Assert.assertEquals(5000, configuration.getCairoConfiguration().getMatViewRefreshBusyRetryTimeout());

        PropServerConfiguration.ValidationResult result = validate(properties);
        Assert.assertNotNull(result);
        Assert.assertFalse(result.isError());
        Assert.assertNotEquals(-1, result.message().indexOf("Deprecated settings"));
        Assert.assertNotEquals(-1, result.message().indexOf("cairo.mat.view.refresh.oom.retry.timeout"));
        Assert.assertNotEquals(-1, result.message().indexOf("`cairo.mat.view.refresh.busy.retry.timeout`"));
    }

    @Test
    public void testDeprecatedValidationResult() {
        Properties properties = new Properties();
        properties.setProperty("http.net.rcv.buf.size", "10000");
        PropServerConfiguration.ValidationResult result = validate(properties);
        Assert.assertNotNull(result);
        Assert.assertFalse(result.isError());
        Assert.assertNotEquals(-1, result.message().indexOf("Deprecated settings"));
        Assert.assertNotEquals(-1, result.message().indexOf(
                "Replaced by `http.min.net.connection.rcvbuf` and `http.net.connection.rcvbuf`"));
    }

    @Test
    public void testDeprecatedLegacyUnionColumnPropagationKey() throws Exception {
        // cairo.sql.legacy.union.column.propagation shipped in 9.4.2 - 10.2.0, so a server.conf that carries it still
        // starts under strict validation, whatever its value, and only gets a warning
        for (String value : new String[]{"true", "false"}) {
            Properties properties = new Properties();
            properties.setProperty(PropertyKey.CONFIG_VALIDATION_STRICT.getPropertyPath(), "true");
            properties.setProperty("cairo.sql.legacy.union.column.propagation", value);
            Assert.assertNotNull(newPropServerConfiguration(properties));

            PropServerConfiguration.ValidationResult result = validate(properties);
            Assert.assertNotNull(result);
            Assert.assertFalse(result.isError());
            TestUtils.assertContains(result.message(), "Deprecated settings");
            TestUtils.assertContains(result.message(), "cairo.sql.legacy.union.column.propagation: No longer used");
            Assert.assertEquals(-1, result.message().indexOf("Obsolete settings"));
        }
    }

    @Test
    public void testDeprecatedMaxPagesDerivesMaxBytes() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.sort.key.page.size", "128k");
        properties.setProperty("cairo.sql.sort.key.max.pages", "10");
        // The older analytic.* aliases still derive the new max.bytes defaults too.
        properties.setProperty("cairo.sql.window.tree.page.size", "512k");
        properties.setProperty("cairo.sql.analytic.tree.max.pages", "200");
        properties.setProperty("cairo.sql.window.rowid.page.size", "256k");
        properties.setProperty("cairo.sql.analytic.rowid.max.pages", "50");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        Assert.assertEquals(10L * 128 * 1024, cairo.getSqlSortKeyMaxBytes());
        Assert.assertEquals(200L * 512 * 1024, cairo.getSqlWindowTreeKeyMaxBytes());
        Assert.assertEquals(50L * 256 * 1024, cairo.getSqlWindowRowIdMaxBytes());
        // Keys whose deprecated max.pages remained unset stay uncapped.
        Assert.assertEquals(Long.MAX_VALUE, cairo.getSqlSortValueMaxBytes());
        Assert.assertEquals(Long.MAX_VALUE, cairo.getSqlWindowCacheMaxBytes());
    }

    @Test
    public void testDeprecatedMaxPagesAndAliasBothExplicitMainWins() throws Exception {
        // When both the modern deprecated key (cairo.sql.window.tree.max.pages) and the
        // older analytic.* alias are set with conflicting values, the modern key wins.
        // This matches the pre-PR behaviour where the alias only served as a default for
        // the modern key.
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.window.tree.page.size", "512k");
        properties.setProperty("cairo.sql.analytic.tree.max.pages", "100");
        properties.setProperty("cairo.sql.window.tree.max.pages", "200");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        Assert.assertEquals(200L * 512 * 1024, cairo.getSqlWindowTreeKeyMaxBytes());
    }

    @Test
    public void testDeprecatedMaxPagesHonorsExplicitIntegerMaxValue() throws Exception {
        // An explicit deprecated *.max.pages value must carry over as a byte cap rather than
        // collapsing back to the uncapped default.
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.sort.key.page.size", "128k");
        properties.setProperty("cairo.sql.sort.key.max.pages", Integer.toString(Integer.MAX_VALUE));

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        Assert.assertEquals(128L * 1024 * Integer.MAX_VALUE, cairo.getSqlSortKeyMaxBytes());
    }

    @Test
    public void testDeprecatedMaxPagesAcceptsSizeSuffix() throws Exception {
        // The deprecated sort.* max.pages keys were historically read with getIntSize, so size-suffixed
        // values like "2k" parsed. The byte-cap derivation must preserve that, else a previously valid
        // config fails to start.
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.sort.key.page.size", "128k");
        properties.setProperty("cairo.sql.sort.key.max.pages", "2k");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        // 2k (2048) pages of 128k.
        Assert.assertEquals(2048L * 128 * 1024, cairo.getSqlSortKeyMaxBytes());
    }

    @Test
    public void testDeprecatedMaxPagesAcceptsUnderscore() throws Exception {
        // The deprecated window.* max.pages keys were historically read with getInt, so underscore-
        // separated values like "1_000_000" parsed. The byte-cap derivation must preserve that.
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.window.tree.page.size", "512k");
        properties.setProperty("cairo.sql.window.tree.max.pages", "1_000");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        Assert.assertEquals(1_000L * 512 * 1024, cairo.getSqlWindowTreeKeyMaxBytes());
    }

    @Test
    public void testDeprecatedMaxPagesNegativeValueDerivesNegativeBytes() throws Exception {
        // A legacy *.max.pages=-1 (historically a pathological "fail fast" probe) parses to -1 and
        // derives a negative byte cap. The config layer accepts it; downstream consumers floor the
        // negative cap to one page (or throw a clean LimitOverflowException), never crashing. Pins
        // that contract, which lost its only coverage when the SampleByFillTest probe was rewritten.
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.sort.key.page.size", "128k");
        properties.setProperty("cairo.sql.sort.key.max.pages", "-1");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        Assert.assertEquals(128L * 1024 * -1, cairo.getSqlSortKeyMaxBytes());
    }

    @Test
    public void testDeprecatedParquetFrameCacheCapacityAcceptedButIgnored() throws Exception {
        // cairo.sql.parquet.frame.cache.capacity is deprecated in favour of the byte budget
        // cairo.sql.parquet.cache.memory.size. Supplying the old key alone must parse without a
        // ServerConfigurationException, even under strict validation, yet no longer affect
        // behaviour: the byte budget stays at its 256 MB default.
        Properties properties = new Properties();
        properties.setProperty("config.validation.strict", "true");
        properties.setProperty("http.min.bind.to", "0.0.0.0:0");
        properties.setProperty("cairo.sql.parquet.frame.cache.capacity", "8");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();
        Assert.assertEquals(256L * Numbers.SIZE_1MB, cairo.getSqlParquetCacheMemorySize());
    }

    @Test
    public void testDeprecatedParquetFrameCacheCapacityYieldsToByteBudget() throws Exception {
        // The deprecated count key and the new byte-budget key may both be present; the new key
        // controls behaviour and the old one is silently ignored.
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.parquet.frame.cache.capacity", "8");
        properties.setProperty("cairo.sql.parquet.cache.memory.size", "64m");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();
        Assert.assertEquals(64L * Numbers.SIZE_1MB, cairo.getSqlParquetCacheMemorySize());
    }

    @Test
    public void testDeprecatedQwpBrowserTlsTerminationKey() throws Exception {
        // qwp.browser.tls.termination.enabled shipped before the setting applied to every HTTP
        // endpoint, so a server.conf that carries it still starts under strict validation
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CONFIG_VALIDATION_STRICT.getPropertyPath(), "true");
        properties.setProperty(PropertyKey.QWP_BROWSER_TLS_TERMINATION_ENABLED.getPropertyPath(), "true");
        Assert.assertTrue(newPropServerConfiguration(properties).getHttpServerConfiguration().isBrowserTlsTerminationEnabled());

        PropServerConfiguration.ValidationResult result = validate(properties);
        Assert.assertNotNull(result);
        Assert.assertFalse(result.isError());
        TestUtils.assertContains(result.message(), "Deprecated settings");
        TestUtils.assertContains(result.message(), "qwp.browser.tls.termination.enabled: Replaced by `browser.tls.termination.enabled`");
    }

    @Test
    public void testLiveViewConfigKeysAreDocumentedInDefaultConf() throws Exception {
        // conf/server.conf is the only place an operator meets a key before setting it, and
        // cairo.live.view.checkpoint.repair.sparse.publication.enabled is the one that cannot
        // wait: CREATE reads it once and the view carries the resulting dedup keys - and the
        // forward commits they stop coalescing - for its lifetime, so an operator who wants it
        // off has to learn it exists before creating the view, not after.
        // The guard covers cairo.live.view.* only. Other prefixes carry pre-existing
        // undocumented keys, and documenting them is a separate piece of work.
        final ObjList<String> lines = readShippedServerConfLines();
        final ObjList<String> undocumented = new ObjList<>();
        int matched = 0;
        for (PropertyKey key : PropertyKey.values()) {
            final String path = key.getPropertyPath();
            if (path.startsWith("cairo.live.view.")) {
                matched++;
                if (!isKeyDocumentedIn(lines, path)) {
                    undocumented.add(path);
                }
            }
        }
        // The failure below fires only on a NON-EMPTY list, so an empty filter passes it
        // silently: rename the prefix, or change the shape PropertyKey reports paths in, and
        // this test guards nothing while still claiming to guard the template. Pin the
        // population first. The floor sits below the 27 keys the prefix carries today, so a
        // retired key does not turn the guard into a chore, and far above the zero a rename
        // would leave behind.
        Assert.assertTrue(
                "the cairo.live.view. filter matched " + matched + " keys: the prefix or the way"
                        + " PropertyKey reports paths has moved, and this test no longer guards"
                        + " conf/server.conf",
                matched >= 20
        );
        if (undocumented.size() > 0) {
            Assert.fail("live view keys missing from conf/server.conf: " + undocumented);
        }
    }

    @Test
    public void testLiveViewDefaults() throws Exception {
        // Pin every live-view default through the real parser. Tests that set these keys
        // on a test configuration object never exercise PropServerConfiguration, so an
        // ignored key or a getter wired to the wrong field would go unnoticed there.
        CairoConfiguration cairo = newPropServerConfiguration(new Properties()).getCairoConfiguration();

        Assert.assertTrue(cairo.isLiveViewCheckpointAdaptiveCadenceEnabled());
        Assert.assertTrue(cairo.isLiveViewCheckpointRepairIsolatedRuntimeEnabled());
        Assert.assertEquals(5 * Micros.MINUTE_MICROS, cairo.getLiveViewCheckpointMaxDurationMicros());
        Assert.assertEquals(1_000_000L, cairo.getLiveViewCheckpointRows());
        Assert.assertTrue(cairo.isLiveViewEnabled());
        Assert.assertEquals(5, cairo.getLiveViewFlushRetryMax());
        Assert.assertEquals(60 * Micros.SECOND_MICROS, cairo.getLiveViewFlushRetryMaxDurationMicros());
        Assert.assertEquals(16L * 1024 * 1024, cairo.getLiveViewInMemoryBufferGrowthBytes());
        Assert.assertEquals(64L * 1024, cairo.getLiveViewInMemoryBufferInitialBytes());
        Assert.assertEquals(60 * Micros.MINUTE_MICROS, cairo.getLiveViewInMemoryMaxMicros());
        Assert.assertEquals(50, cairo.getLiveViewPartitionCompactStalePercent());
        Assert.assertEquals(100_000, cairo.getLiveViewPartitionCompactThreshold());
        Assert.assertEquals(0L, cairo.getLiveViewRefreshMemoryLimitBytes());
        Assert.assertEquals(64, cairo.getLiveViewRefreshTurnMaxCommits());
        Assert.assertEquals(50_000L, cairo.getLiveViewRefreshTurnMaxDurationMicros());
    }

    @Test
    public void testLiveViewEnvOverrides() throws Exception {
        // The environment must win over server.conf on the live-view keys, and the
        // duration/size units must convert on the env path too.
        final Properties properties = new Properties();
        final Map<String, String> env = new HashMap<>();

        properties.setProperty("cairo.live.view.checkpoint.adaptive.cadence.enabled", "true");
        env.put("QDB_CAIRO_LIVE_VIEW_CHECKPOINT_ADAPTIVE_CADENCE_ENABLED", "false");

        properties.setProperty("cairo.live.view.checkpoint.rows", "250000");
        env.put("QDB_CAIRO_LIVE_VIEW_CHECKPOINT_ROWS", "777000");

        properties.setProperty("cairo.live.view.enabled", "true");
        env.put("QDB_CAIRO_LIVE_VIEW_ENABLED", "false");

        properties.setProperty("cairo.live.view.in.memory.max", "45m");
        env.put("QDB_CAIRO_LIVE_VIEW_IN_MEMORY_MAX", "90m");

        properties.setProperty("cairo.live.view.in.memory.buffer.growth.bytes", "32M");
        env.put("QDB_CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES", "64M");

        CairoConfiguration cairo = newPropServerConfiguration(root, properties, env, new BuildInformationHolder())
                .getCairoConfiguration();

        Assert.assertFalse(cairo.isLiveViewCheckpointAdaptiveCadenceEnabled());
        Assert.assertEquals(777_000L, cairo.getLiveViewCheckpointRows());
        Assert.assertFalse(cairo.isLiveViewEnabled());
        Assert.assertEquals(90 * Micros.MINUTE_MICROS, cairo.getLiveViewInMemoryMaxMicros());
        Assert.assertEquals(64L * 1024 * 1024, cairo.getLiveViewInMemoryBufferGrowthBytes());
    }

    @Test
    public void testLiveViewInMemoryBufferGrowthBytesAcceptsZero() throws Exception {
        // Zero (and negative) growth budget is a supported "compact on every publish" sentinel
        // (LiveViewRefreshJob.isCompactionWorthwhile treats growthBudget <= 0 that way), so it must
        // parse cleanly rather than being rejected. Locks the contract so the initial-bytes minimum
        // is never mistakenly extended to the growth budget.
        final Properties properties = new Properties();
        properties.setProperty("cairo.live.view.in.memory.buffer.growth.bytes", "0");
        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();
        Assert.assertEquals(0, cairo.getLiveViewInMemoryBufferGrowthBytes());
    }

    @Test
    public void testLiveViewInMemoryBufferInitialBytesRejectsNonPositive() throws Exception {
        // A zero or negative in-memory buffer initial size reaches MemoryCARWImpl.setPageSize as
        // Numbers.msb(ceilPow2(size)) -- a negative shift -- corrupting the first refresh instead of
        // failing the server start. Reject it at config parse time with a message naming the key.
        for (String value : new String[]{"0", "-1"}) {
            final Properties properties = new Properties();
            properties.setProperty("cairo.live.view.in.memory.buffer.initial.bytes", value);
            try {
                newPropServerConfiguration(properties);
                Assert.fail("expected rejection for initial.bytes=" + value);
            } catch (ServerConfigurationException e) {
                TestUtils.assertContains(e.getMessage(), "cairo.live.view.in.memory.buffer.initial.bytes");
            }
        }
    }

    @Test
    public void testLiveViewPartitionCompactStalePercentAcceptsBothEndpoints() throws Exception {
        // 0 and 100 are the two values the trigger gives their own meaning to - 0 leaves the
        // percentage arm satisfied by anything, 100 satisfies it only when every entry in the
        // map is stale - so both have to survive parse time. Only the values outside the range
        // are rejected, and the sibling case below is what pins that.
        for (String value : new String[]{"0", "100"}) {
            final Properties properties = new Properties();
            properties.setProperty("cairo.live.view.partition.compact.stale.percent", value);
            final CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();
            Assert.assertEquals(Integer.parseInt(value), cairo.getLiveViewPartitionCompactStalePercent());
        }
    }

    @Test
    public void testLiveViewPartitionCompactStalePercentRejectsOutOfRange() throws Exception {
        // It is a share of the anchor map and stalePartitionCount counts entries of that same
        // map, so only 0..100 means anything. Parse time is where a value outside the range
        // fails, with the key named, rather than reaching the trigger.
        for (String value : new String[]{"-1", "101"}) {
            final Properties properties = new Properties();
            properties.setProperty("cairo.live.view.partition.compact.stale.percent", value);
            try {
                newPropServerConfiguration(properties);
                Assert.fail("expected rejection for stale.percent=" + value);
            } catch (ServerConfigurationException e) {
                TestUtils.assertContains(e.getMessage(), "cairo.live.view.partition.compact.stale.percent");
            }
        }
    }

    @Test
    public void testLiveViewMalformedDurationRejected() throws Exception {
        // A duration key that cannot be parsed must fail the server start with a message
        // naming the offending key, not fall back to the default.
        final Properties properties = new Properties();
        properties.setProperty("cairo.live.view.refresh.turn.max.duration.micros", "not-a-duration");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "cairo.live.view.refresh.turn.max.duration.micros");
        }
    }

    @Test
    public void testLiveViewNonDefaults() throws Exception {
        // Every live-view key gets a value that differs from its default AND from every
        // other key's parsed value, so a key that is ignored, misspelled or swapped with
        // its neighbour cannot satisfy these assertions. The duration and size keys carry
        // unit suffixes, exercising the getMicros()/getLongSize() conversions.
        Properties properties = new Properties();
        properties.setProperty("cairo.live.view.checkpoint.adaptive.cadence.enabled", "false");
        properties.setProperty("cairo.live.view.checkpoint.max.duration.micros", "90s");
        properties.setProperty("cairo.live.view.checkpoint.rows", "640000");
        properties.setProperty("cairo.live.view.enabled", "false");
        properties.setProperty("cairo.live.view.flush.retry.max", "9");
        properties.setProperty("cairo.live.view.flush.retry.max.duration.micros", "2m");
        properties.setProperty("cairo.live.view.in.memory.buffer.growth.bytes", "32M");
        properties.setProperty("cairo.live.view.in.memory.buffer.initial.bytes", "128k");
        properties.setProperty("cairo.live.view.in.memory.max", "45m");
        properties.setProperty("cairo.live.view.partition.compact.stale.percent", "25");
        properties.setProperty("cairo.live.view.partition.compact.threshold", "333000");
        properties.setProperty("cairo.live.view.refresh.turn.max.commits", "128");
        properties.setProperty("cairo.live.view.refresh.turn.max.duration.micros", "250ms");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        Assert.assertFalse(cairo.isLiveViewCheckpointAdaptiveCadenceEnabled());
        Assert.assertEquals(90 * Micros.SECOND_MICROS, cairo.getLiveViewCheckpointMaxDurationMicros());
        Assert.assertEquals(640_000L, cairo.getLiveViewCheckpointRows());
        Assert.assertFalse(cairo.isLiveViewEnabled());
        Assert.assertEquals(9, cairo.getLiveViewFlushRetryMax());
        Assert.assertEquals(2 * Micros.MINUTE_MICROS, cairo.getLiveViewFlushRetryMaxDurationMicros());
        Assert.assertEquals(32L * 1024 * 1024, cairo.getLiveViewInMemoryBufferGrowthBytes());
        Assert.assertEquals(128L * 1024, cairo.getLiveViewInMemoryBufferInitialBytes());
        Assert.assertEquals(45 * Micros.MINUTE_MICROS, cairo.getLiveViewInMemoryMaxMicros());
        Assert.assertEquals(25, cairo.getLiveViewPartitionCompactStalePercent());
        Assert.assertEquals(333_000, cairo.getLiveViewPartitionCompactThreshold());
        Assert.assertEquals(128, cairo.getLiveViewRefreshTurnMaxCommits());
        Assert.assertEquals(250_000L, cairo.getLiveViewRefreshTurnMaxDurationMicros());
    }

    @Test
    public void testMaxBytesBelowPageSizeAccepted() throws Exception {
        // The implementation floors each operator's effective cap at one *.page.size, so a
        // *.max.bytes below the page size is silently raised at runtime. The config layer
        // accepts the value (the floor produces a valid cap), and stores it verbatim in the
        // field; an advisory log entry is emitted at init so the operator knows.
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.sort.key.page.size", "128k");
        properties.setProperty("cairo.sql.sort.key.max.bytes", "1024");
        properties.setProperty("cairo.sql.window.store.page.size", "1m");
        properties.setProperty("cairo.sql.window.cache.max.bytes", "100");
        properties.setProperty("cairo.sql.window.tree.page.size", "512k");
        properties.setProperty("cairo.sql.window.tree.max.bytes", "4096");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        Assert.assertEquals(1024L, cairo.getSqlSortKeyMaxBytes());
        Assert.assertEquals(100L, cairo.getSqlWindowCacheMaxBytes());
        Assert.assertEquals(4096L, cairo.getSqlWindowTreeKeyMaxBytes());
        // CachedWindow resolved cap goes through Math.max(1L, bytes/pageSize), so it floors at
        // 1 page even with the sub-page bytes value above.
        Assert.assertEquals(1, cairo.getSqlWindowCacheMaxPagesResolved());
    }

    @Test
    public void testPageSizeAboveCompressedOffsetCeilingRejected() throws Exception {
        // These three heaps are addressed by 32-bit compressed offsets, and the initial page is
        // allocated before any growth guard runs, so a page above the encoding ceiling truncates the
        // offset of everything in its top region. The key heap and the map heap scale offsets by 8
        // and cap at (2^32 - 2) * 8; the value chain scales by 4 and caps at half that. Only these
        // three read their page size with getLongSize() - every other page size here goes through
        // getIntSize() and so cannot reach 2GB, let alone either ceiling.
        assertPageSizeRejected("cairo.sql.small.map.page.size", "34359738360");
        assertPageSizeRejected("cairo.sql.sort.key.page.size", "34359738360");
        assertPageSizeRejected("cairo.sql.sort.light.value.page.size", "17179869180");

        // The two ceilings differ, so a page between them is legal for the 8-byte-scaled heaps and
        // not for the value chain. Without that split one bound would silently cover both.
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.small.map.page.size", "34359738352");
        properties.setProperty("cairo.sql.sort.key.page.size", "34359738352");
        properties.setProperty("cairo.sql.sort.light.value.page.size", "17179869176");
        newPropServerConfiguration(properties); // exactly at each ceiling must build
        assertPageSizeRejected("cairo.sql.sort.light.value.page.size", "34359738352");
    }

    @Test
    public void testPageSizeAtMinimumAccepted() throws Exception {
        // Exactly at each minimum must build (off-by-one guard). window.rowid (>=12, ceilPow2 -> 16)
        // and window.tree (>=24, ceilPow2 -> 32) are rounded up by the config's ceilPow2.
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.sort.key.page.size", "64");
        properties.setProperty("cairo.sql.sort.light.value.page.size", "12");
        properties.setProperty("cairo.sql.hash.join.light.value.page.size", "12");
        properties.setProperty("cairo.sql.small.map.page.size", "4");
        properties.setProperty("cairo.sql.join.metadata.page.size", "4");
        properties.setProperty("cairo.sql.window.store.page.size", "64");
        properties.setProperty("cairo.sql.window.rowid.page.size", "16");
        properties.setProperty("cairo.sql.window.tree.page.size", "32");

        newPropServerConfiguration(properties); // must not throw
    }

    @Test
    public void testPageSizeBelowBlockSizeRejected() throws Exception {
        // Heap operators need a page holding one fixed-size block: sort.key -> RecordTreeChain
        // MemoryPages (41B node, ceilPow2 -> 64), window.tree -> 24B node, value chains -> 12B entry,
        // window.store -> 64 (store/RECORD_SIZE widest 40, and store >> 4). A sub-block page.size is
        // rejected at startup rather than corrupting the heap at query time. The window keys ceilPow2,
        // so e.g. 16 stays 16 and 32 stays 32.
        assertPageSizeRejected("cairo.sql.sort.key.page.size", "0");
        assertPageSizeRejected("cairo.sql.sort.key.page.size", "32");
        assertPageSizeRejected("cairo.sql.window.tree.page.size", "0");
        assertPageSizeRejected("cairo.sql.window.tree.page.size", "16");
        assertPageSizeRejected("cairo.sql.sort.light.value.page.size", "0");
        assertPageSizeRejected("cairo.sql.sort.light.value.page.size", "8");
        assertPageSizeRejected("cairo.sql.window.rowid.page.size", "0");
        assertPageSizeRejected("cairo.sql.window.rowid.page.size", "8");
        assertPageSizeRejected("cairo.sql.window.store.page.size", "0");
        assertPageSizeRejected("cairo.sql.window.store.page.size", "32");
        assertPageSizeRejected("cairo.sql.hash.join.light.value.page.size", "0");
        assertPageSizeRejected("cairo.sql.hash.join.light.value.page.size", "8");
        // small.map sizes OrderedMap's heap. The floor is only the map's structural bound, which
        // asserts heapSize > 3; anything above it that a query cannot fit is rejected per query by
        // the map's own check, which names the property. Values between the two - 24 bytes against a
        // LONG key plus a LONG value, say - run their queries, so the floor must not reject them:
        // OrderedMapTest.testHeapSizeBetweenStructuralMinimumAndEntrySize pins the accepted side.
        assertPageSizeRejected("cairo.sql.small.map.page.size", "0");
        assertPageSizeRejected("cairo.sql.small.map.page.size", "3");
        // join.metadata sizes the other configured OrderedMap - two STRING keys and one INT value.
        // Below four bytes the map's own assertion fired while SQL compilation built join metadata,
        // so a configuration mistake surfaced as an AssertionError out of the compiler with nothing
        // naming the property. It takes small.map's floor for the same reason small.map has one.
        assertPageSizeRejected("cairo.sql.join.metadata.page.size", "0");
        assertPageSizeRejected("cairo.sql.join.metadata.page.size", "3");
    }

    @Test
    public void testParquetExportTablePrefixNonBlankLoads() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_PARQUET_EXPORT_TABLE_PREFIX.getPropertyPath(), "qdb.export.");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        TestUtils.assertEquals("qdb.export.", configuration.getCairoConfiguration().getParquetExportTableNamePrefix());
    }

    @Test
    public void testHashJoinValuePageSizeClampedToOne() throws Exception {
        // hash.join.value.page.size is a RecordChain page like sort.value.page.size, which runs at 1 byte
        // and has no fixed block. A page of 0 never extends, so its first write lands outside the chain.
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.hash.join.value.page.size", "0");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        Assert.assertEquals(1, cairo.getSqlHashJoinValuePageSize());
    }

    @Test
    public void testSortValuePageSizeClampedToOne() throws Exception {
        // sort.value.page.size is a divisor-only RecordChain page (no fixed block), so 0 clamps to 1
        // rather than being rejected - see testPageSizeBelowBlockSizeRejected for the heap-backed keys.
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.sort.value.page.size", "0");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        Assert.assertEquals(1, cairo.getSqlSortValuePageSize());
    }

    @Test
    public void testWindowInitialRangeBufferSizeValidation() throws Exception {
        final String key = PropertyKey.CAIRO_SQL_ANALYTIC_INITIAL_RANGE_BUFFER_SIZE.getPropertyPath();
        final String envKey = PropertyKey.CAIRO_SQL_ANALYTIC_INITIAL_RANGE_BUFFER_SIZE.getEnvVarName();

        final ObjList<String> invalidValues = new ObjList<>("0", "-1", Integer.toString(Integer.MIN_VALUE));
        for (int i = 0, n = invalidValues.size(); i < n; i++) {
            final String invalid = invalidValues.getQuick(i);
            final String expectedMessage = "invalid configuration value [key=" + key + ", value=" + invalid + ", expected 1 or more]";

            final Properties properties = new Properties();
            properties.setProperty(key, invalid);
            try {
                newPropServerConfiguration(properties);
                Assert.fail("expected ServerConfigurationException for " + key + '=' + invalid);
            } catch (ServerConfigurationException expected) {
                Assert.assertEquals(expectedMessage, expected.getMessage());
            }

            final Map<String, String> env = Map.of(envKey, invalid);
            try {
                newPropServerConfiguration(root, new Properties(), env, new BuildInformationHolder());
                Assert.fail("expected ServerConfigurationException for " + envKey + '=' + invalid);
            } catch (ServerConfigurationException expected) {
                Assert.assertEquals(expectedMessage, expected.getMessage());
            }
        }

        final Properties minProps = new Properties();
        minProps.setProperty(key, "1");
        Assert.assertEquals(1, newPropServerConfiguration(minProps).getCairoConfiguration().getSqlWindowInitialRangeBufferSize());

        final Map<String, String> minEnv = Map.of(envKey, "1");
        Assert.assertEquals(1, newPropServerConfiguration(root, new Properties(), minEnv, new BuildInformationHolder())
                .getCairoConfiguration().getSqlWindowInitialRangeBufferSize());
    }

    @Test
    public void testWindowCacheResolvedDefault() throws Exception {
        Properties properties = new Properties();

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        // No explicit keys: uncapped, saturating to Integer.MAX_VALUE pages; the error message
        // names the new bytes key.
        Assert.assertEquals(Integer.MAX_VALUE, cairo.getSqlWindowCacheMaxPagesResolved());
        Assert.assertEquals("cairo.sql.window.cache.max.bytes", cairo.getSqlWindowCacheMaxPagesConfigKey());
    }

    @Test
    public void testWindowCacheResolvedExplicitBytesWinsOverExplicitStorePages() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.window.store.page.size", "1m");
        properties.setProperty("cairo.sql.window.store.max.pages", "64");
        properties.setProperty("cairo.sql.window.cache.max.bytes", "8m");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        // Both explicit: the new bytes key wins, error names it.
        Assert.assertEquals(8, cairo.getSqlWindowCacheMaxPagesResolved());
        Assert.assertEquals("cairo.sql.window.cache.max.bytes", cairo.getSqlWindowCacheMaxPagesConfigKey());
    }

    @Test
    public void testWindowCacheResolvedLegacyAnalyticStorePagesWins() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.window.store.page.size", "1m");
        // Legacy analytic.* alias is the only explicit cap.
        properties.setProperty("cairo.sql.analytic.store.max.pages", "32");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        // Bytes unset: the legacy alias drives the cap and the error names the legacy pages key.
        Assert.assertEquals(32, cairo.getSqlWindowCacheMaxPagesResolved());
        Assert.assertEquals("cairo.sql.window.store.max.pages", cairo.getSqlWindowCacheMaxPagesConfigKey());
    }

    @Test
    public void testWindowCacheResolvedLegacyStorePagesWinsWhenBytesUnset() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.window.store.page.size", "1m");
        properties.setProperty("cairo.sql.window.store.max.pages", "64");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        // Bytes unset: the legacy pages key drives the cap and the error message names it,
        // matching what the user would actually need to raise.
        Assert.assertEquals(64, cairo.getSqlWindowCacheMaxPagesResolved());
        Assert.assertEquals("cairo.sql.window.store.max.pages", cairo.getSqlWindowCacheMaxPagesConfigKey());
    }

    @Test
    public void testEmptyTimestampTimezone() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("log.timestamp.timezone", "");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertEquals("Invalid log timezone: ''", e.getMessage());
        }
    }

    @Test
    public void testEnvOverrides() throws Exception {
        final Properties properties = new Properties();
        final Map<String, String> env = new HashMap<>();

        // double
        properties.setProperty("http.text.max.required.delimiter.stddev", "1.2");
        env.put("QDB_HTTP_TEXT_MAX_REQUIRED_DELIMITER_STDDEV", "1.5");

        // int
        properties.setProperty("http.connection.string.pool.capacity", "1200");
        env.put("QDB_HTTP_CONNECTION_STRING_POOL_CAPACITY", "3000");

        // string
        properties.setProperty("http.version", "1.0");
        env.put("QDB_HTTP_VERSION", "2.0");

        // affinity
        properties.setProperty("shared.worker.count", "2");
        env.put("QDB_SHARED_WORKER_COUNT", "3");
        env.put("QDB_SHARED_NETWORK_WORKER_AFFINITY", "5,6,7");

        // int size
        properties.setProperty("http.send.buffer.size", "4k");
        env.put("QDB_HTTP_SEND_BUFFER_SIZE", "12k");

        // long
        properties.setProperty("http.multipart.idle.spin.count", "400");
        env.put("QDB_HTTP_MULTIPART_IDLE_SPIN_COUNT", "900");

        // boolean
        properties.setProperty("http.security.readonly", "true");
        env.put("QDB_HTTP_SECURITY_READONLY", "false");

        // long size
        properties.setProperty("cairo.writer.data.append.page.size", "3G");
        env.put("QDB_CAIRO_WRITER_DATA_APPEND_PAGE_SIZE", "9G");

        properties.setProperty("cairo.o3.max.lag", "60");

        properties.setProperty("cairo.legacy.string.column.type.default", "false");
        env.put("QDB_CAIRO_LEGACY_STRING_COLUMN_TYPE_DEFAULT", "true");

        properties.setProperty("http.json.query.connection.limit", "6");
        env.put("QDB_HTTP_JSON_QUERY_CONNECTION_LIMIT", "12");
        properties.setProperty("http.ilp.connection.limit", "4");
        env.put("QDB_HTTP_ILP_CONNECTION_LIMIT", "8");

        properties.setProperty("http.session.timeout", "30m");
        env.put("QDB_HTTP_SESSION_TIMEOUT", "15m");

        properties.setProperty("telemetry.db.size.estimate.timeout", "2000");
        env.put("QDB_TELEMETRY_DB_SIZE_ESTIMATE_TIMEOUT", "3000");

        PropServerConfiguration configuration = newPropServerConfiguration(root, properties, env, new BuildInformationHolder());
        Assert.assertEquals(1.5, configuration.getCairoConfiguration().getTextConfiguration().getMaxRequiredDelimiterStdDev(), 0.000001);
        Assert.assertEquals(3000, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getConnectionStringPoolCapacity());
        Assert.assertEquals("2.0 ", configuration.getHttpServerConfiguration().getHttpContextConfiguration().getHttpVersion());
        Assert.assertEquals(3, configuration.getSharedWorkerPoolNetworkConfiguration().getWorkerCount());
        Assert.assertArrayEquals(new int[]{5, 6, 7}, configuration.getSharedWorkerPoolNetworkConfiguration().getWorkerAffinity());
        Assert.assertEquals(12288, configuration.getHttpServerConfiguration().getSendBufferSize());
        Assert.assertEquals(12, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getJsonQueryConnectionLimit());
        Assert.assertEquals(8, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getIlpConnectionLimit());
        Assert.assertEquals(900, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getMultipartIdleSpinCount());
        Assert.assertEquals(900_000_000L, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getSessionTimeout());
        Assert.assertFalse(configuration.getHttpServerConfiguration().getHttpContextConfiguration().readOnlySecurityContext());
        Assert.assertEquals(9663676416L, configuration.getCairoConfiguration().getDataAppendPageSize());
        Assert.assertEquals(60_000, configuration.getCairoConfiguration().getO3MaxLag());
        Assert.assertTrue(configuration.getCairoConfiguration().getTextConfiguration().isUseLegacyStringDefault());
        Assert.assertEquals(3000, configuration.getCairoConfiguration().getTelemetryConfiguration().getDbSizeEstimateTimeout());
    }

    @Test
    public void testExportTimeoutDependsOnQueryTimeout() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.QUERY_TIMEOUT.getPropertyPath(), "600s");
        var propConf = newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
        Assert.assertEquals(600_000, propConf.getHttpServerConfiguration().getJsonQueryProcessorConfiguration().getExportTimeout());

        properties = new Properties();
        propConf = newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
        Assert.assertEquals(300_000, propConf.getHttpServerConfiguration().getJsonQueryProcessorConfiguration().getExportTimeout());
    }

    @Test
    public void testHttpAllowedHosts() throws Exception {
        Properties properties = new Properties();
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        // both HTTP servers serve the names public DNS cannot point at them, and no other
        for (HttpServerConfiguration httpConfiguration : new HttpServerConfiguration[]{
                configuration.getHttpServerConfiguration(),
                configuration.getHttpMinServerConfiguration()
        }) {
            Assert.assertTrue(httpConfiguration.getAllowedHosts().isAllowed(new Utf8String("localhost:9000")));
            Assert.assertFalse(httpConfiguration.getAllowedHosts().isAllowed(new Utf8String("questdb.example.com:9000")));
        }

        properties.setProperty(PropertyKey.HTTP_ALLOWED_HOSTS.getPropertyPath(), "questdb.example.com");
        configuration = newPropServerConfiguration(properties);
        for (HttpServerConfiguration httpConfiguration : new HttpServerConfiguration[]{
                configuration.getHttpServerConfiguration(),
                configuration.getHttpMinServerConfiguration()
        }) {
            Assert.assertTrue(httpConfiguration.getAllowedHosts().isAllowed(new Utf8String("questdb.example.com:9000")));
            Assert.assertFalse(httpConfiguration.getAllowedHosts().isAllowed(new Utf8String("rebind.example.com:9000")));
        }
    }

    @Test
    public void testHttpAllowedHostsRejectsInvalidEntry() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.HTTP_ALLOWED_HOSTS.getPropertyPath(), "questdb.example.com:9000");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertEquals(
                    "http.allowed.hosts: expected comma-separated host names, domains written with a leading dot such as .example.com, or *; host names are listed without a port: questdb.example.com:9000",
                    e.getMessage()
            );
        }
    }

    @Test
    public void testHttpBrowserAllowedOrigins() throws Exception {
        Properties properties = new Properties();
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        for (HttpServerConfiguration httpConfiguration : new HttpServerConfiguration[]{
                configuration.getHttpServerConfiguration(),
                configuration.getHttpMinServerConfiguration()
        }) {
            Assert.assertFalse(httpConfiguration.getBrowserAllowedOrigins().isAllowed(new Utf8String("https://app.example.com")));
        }

        properties.setProperty(PropertyKey.HTTP_BROWSER_ALLOWED_ORIGINS.getPropertyPath(), "https://app.example.com");
        configuration = newPropServerConfiguration(properties);
        for (HttpServerConfiguration httpConfiguration : new HttpServerConfiguration[]{
                configuration.getHttpServerConfiguration(),
                configuration.getHttpMinServerConfiguration()
        }) {
            Assert.assertTrue(httpConfiguration.getBrowserAllowedOrigins().isAllowed(new Utf8String("https://app.example.com")));
            Assert.assertFalse(httpConfiguration.getBrowserAllowedOrigins().isAllowed(new Utf8String("https://other.example.com")));
        }
        // the QWP WebSocket allowlist is a separate setting
        Assert.assertFalse(configuration.getHttpServerConfiguration().getQwpBrowserAllowedOrigins().isAllowed(
                new Utf8String("https://app.example.com")));
    }

    @Test
    public void testHttpBrowserAllowedOriginsRejectsInvalidEntry() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.HTTP_BROWSER_ALLOWED_ORIGINS.getPropertyPath(), "https://app.example.com/");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "http.browser.allowed.origins: expected comma-separated http(s) origins");
            TestUtils.assertContains(e.getMessage(), ": https://app.example.com/");
        }
    }

    @Test
    public void testHttpConnectionLimits() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.HTTP_NET_CONNECTION_LIMIT.getPropertyPath(), "10");
        properties.setProperty(PropertyKey.HTTP_JSON_QUERY_CONNECTION_LIMIT.getPropertyPath(), "6");
        newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
        properties.setProperty(PropertyKey.HTTP_JSON_QUERY_CONNECTION_LIMIT.getPropertyPath(), "10");
        newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
        properties.setProperty(PropertyKey.HTTP_JSON_QUERY_CONNECTION_LIMIT.getPropertyPath(), "11");
        try {
            newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "Json query connection limit cannot be greater than the overall " +
                    "HTTP connection limit [http.json.query.connection.limit=11, http.net.connection.limit=10]");
        }

        properties = new Properties();
        properties.setProperty(PropertyKey.HTTP_NET_CONNECTION_LIMIT.getPropertyPath(), "10");
        properties.setProperty(PropertyKey.HTTP_ILP_CONNECTION_LIMIT.getPropertyPath(), "4");
        newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
        properties.setProperty(PropertyKey.HTTP_ILP_CONNECTION_LIMIT.getPropertyPath(), "10");
        newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
        properties.setProperty(PropertyKey.HTTP_ILP_CONNECTION_LIMIT.getPropertyPath(), "11");
        try {
            newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "HTTP over ILP connection limit cannot be greater than the overall " +
                    "HTTP connection limit [http.ilp.connection.limit=11, http.net.connection.limit=10]");
        }

        properties = new Properties();
        properties.setProperty(PropertyKey.HTTP_NET_CONNECTION_LIMIT.getPropertyPath(), "10");

        properties.setProperty(PropertyKey.HTTP_JSON_QUERY_CONNECTION_LIMIT.getPropertyPath(), "6");
        properties.setProperty(PropertyKey.HTTP_ILP_CONNECTION_LIMIT.getPropertyPath(), "1");
        newPropServerConfiguration(root, properties, null, new BuildInformationHolder());

        properties.setProperty(PropertyKey.HTTP_JSON_QUERY_CONNECTION_LIMIT.getPropertyPath(), "7");
        properties.setProperty(PropertyKey.HTTP_ILP_CONNECTION_LIMIT.getPropertyPath(), "4");
        try {
            newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "The sum of the json query, export and HTTP over ILP connection limits " +
                    "cannot be greater than the overall HTTP connection limit " +
                    "[http.json.query.connection.limit=7, http.ilp.connection.limit=4, http.net.connection.limit=10]");
        }

        properties.setProperty(PropertyKey.HTTP_JSON_QUERY_CONNECTION_LIMIT.getPropertyPath(), "5");
        properties.setProperty(PropertyKey.HTTP_ILP_CONNECTION_LIMIT.getPropertyPath(), "6");
        try {
            newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "The sum of the json query, export and HTTP over ILP connection limits " +
                    "cannot be greater than the overall HTTP connection limit [http.json.query.connection.limit=5, " +
                    "http.ilp.connection.limit=6, http.net.connection.limit=10]");
        }

        properties = new Properties();
        properties.setProperty(PropertyKey.HTTP_NET_CONNECTION_LIMIT.getPropertyPath(), "10");
        properties.setProperty(PropertyKey.HTTP_JSON_QUERY_CONNECTION_LIMIT.getPropertyPath(), "7");
        properties.setProperty(PropertyKey.HTTP_ILP_CONNECTION_LIMIT.getPropertyPath(), "4");
        try {
            newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "The sum of the json query, export and HTTP over ILP connection limits " +
                    "cannot be greater than the overall HTTP connection limit [http.json.query.connection.limit=7, " +
                    "http.ilp.connection.limit=4, http.net.connection.limit=10]");
        }

        properties = new Properties();
        properties.setProperty(PropertyKey.HTTP_NET_CONNECTION_LIMIT.getPropertyPath(), "10");
        properties.setProperty(PropertyKey.HTTP_EXPORT_CONNECTION_LIMIT.getPropertyPath(), "20");
        try {
            newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "HTTP export connection limit cannot be greater than " +
                    "the overall HTTP connection limit [http.export.connection.limit=20, http.net.connection.limit=10]");
        }

        properties = new Properties();
        properties.setProperty(PropertyKey.HTTP_NET_CONNECTION_LIMIT.getPropertyPath(), "10");
        properties.setProperty(PropertyKey.HTTP_JSON_QUERY_CONNECTION_LIMIT.getPropertyPath(), "7");
        properties.setProperty(PropertyKey.HTTP_ILP_CONNECTION_LIMIT.getPropertyPath(), "3");
        properties.setProperty(PropertyKey.HTTP_EXPORT_CONNECTION_LIMIT.getPropertyPath(), "1");
        try {
            newPropServerConfiguration(root, properties, null, new BuildInformationHolder());
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "The sum of the json query, export and HTTP over ILP connection limits" +
                    " cannot be greater than the overall HTTP connection limit [http.json.query.connection.limit=7, " +
                    "http.ilp.connection.limit=3, http.export.connection.limit=1, http.net.connection.limit=10]");
        }
    }

    @Test
    public void testHttpDisabled() throws Exception {
        try (InputStream is = PropServerConfigurationTest.class.getResourceAsStream("/server-http-disabled.conf")) {
            Properties properties = new Properties();
            properties.load(is);
            PropServerConfiguration configuration = newPropServerConfiguration(properties);
            Assert.assertFalse(configuration.getHttpServerConfiguration().isEnabled());
        }
    }

    @Test
    public void testHttpRedirects() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.HTTP_REDIRECT_COUNT.getPropertyPath(), "2");
        properties.setProperty(PropertyKey.HTTP_REDIRECT_PREFIX.getPropertyPath() + "1", "/ -> /index.html");
        properties.setProperty(PropertyKey.HTTP_REDIRECT_PREFIX.getPropertyPath() + "2", "/x -> /x/index.html");

        final PropServerConfiguration configuration = newPropServerConfiguration(properties);
        final Utf8SequenceObjHashMap<Utf8Sequence> redirects = configuration.getHttpServerConfiguration()
                .getStaticContentProcessorConfiguration().getRedirectMap();

        Assert.assertEquals(3, redirects.size());
        Assert.assertEquals("/index.html", Utf8s.toString(redirects.get(new Utf8String(""))));
        Assert.assertEquals("/index.html", Utf8s.toString(redirects.get(new Utf8String("/"))));
        Assert.assertEquals("/x/index.html", Utf8s.toString(redirects.get(new Utf8String("/x"))));
    }

    @Test
    public void testILPMsgBufferSizeAdjustment() throws Exception {
        Properties properties = new Properties();

        properties.setProperty(PropertyKey.LINE_TCP_MAX_MEASUREMENT_SIZE.getPropertyPath(), "1024");
        properties.setProperty(PropertyKey.LINE_TCP_MSG_BUFFER_SIZE.getPropertyPath(), "8192");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(1024, configuration.getLineTcpReceiverConfiguration().getMaxMeasurementSize());
        Assert.assertEquals(8192, configuration.getLineTcpReceiverConfiguration().getRecvBufferSize());

        properties.setProperty(PropertyKey.LINE_TCP_MAX_MEASUREMENT_SIZE.getPropertyPath(), "1024");
        properties.setProperty(PropertyKey.LINE_TCP_MSG_BUFFER_SIZE.getPropertyPath(), "1024");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(1024, configuration.getLineTcpReceiverConfiguration().getMaxMeasurementSize());
        Assert.assertEquals(1024, configuration.getLineTcpReceiverConfiguration().getRecvBufferSize());

        // if the msg buffer size is smaller than the max measurement size,
        // then msg buffer size is adjusted to have enough space at least for a single measurement
        properties.setProperty(PropertyKey.LINE_TCP_MAX_MEASUREMENT_SIZE.getPropertyPath(), "1024");
        properties.setProperty(PropertyKey.LINE_TCP_MSG_BUFFER_SIZE.getPropertyPath(), "256");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(1024, configuration.getLineTcpReceiverConfiguration().getMaxMeasurementSize());
        Assert.assertEquals(1024, configuration.getLineTcpReceiverConfiguration().getRecvBufferSize());
    }

    @Test
    public void testImportWorkRootCantBeTheSameAsOtherInstanceDirectories() throws Exception {
        Properties properties = new Properties();

        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertTrue(Chars.endsWith(configuration.getCairoConfiguration().getSqlCopyInputWorkRoot(), "tmp"));

        //direct cases
        assertInputWorkRootCantBeSetTo(properties, root);
        assertInputWorkRootCantBeSetTo(properties, configuration.getCairoConfiguration().getDbRoot());
        assertInputWorkRootCantBeSetTo(properties, configuration.getCairoConfiguration().getCheckpointRoot().toString());
        assertInputWorkRootCantBeSetTo(properties, configuration.getCairoConfiguration().getConfRoot().toString());

        //relative cases
        assertInputWorkRootCantBeSetTo(properties, getRelativePath(root));
        assertInputWorkRootCantBeSetTo(properties, getRelativePath(configuration.getCairoConfiguration().getDbRoot()));
        assertInputWorkRootCantBeSetTo(properties, getRelativePath(configuration.getCairoConfiguration().getCheckpointRoot().toString()));
        assertInputWorkRootCantBeSetTo(properties, getRelativePath(configuration.getCairoConfiguration().getConfRoot().toString()));
    }

    @Test
    public void testImportWorkRootCantBeTheSameAsOtherInstanceDirectories2() throws Exception {
        Assume.assumeTrue(Os.isWindows());

        Properties properties = new Properties();

        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertTrue(Chars.endsWith(configuration.getCairoConfiguration().getSqlCopyInputWorkRoot(), "tmp"));

        assertInputWorkRootCantBeSetTo(properties, configuration.getCairoConfiguration().getDbRoot().toUpperCase());
        assertInputWorkRootCantBeSetTo(properties, configuration.getCairoConfiguration().getDbRoot().toLowerCase());
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidBindToAddress() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("http.bind.to", "10.5.6:8990");
        newPropServerConfiguration(properties);
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidBindToMissingColon() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("http.bind.to", "10.5.6.1");
        newPropServerConfiguration(properties);
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidBindToPort() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("http.bind.to", "10.5.6.1:");
        newPropServerConfiguration(properties);
    }

    @Test
    public void testInvalidBoolean() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty("pg.enabled", "tru");
        // Without strict validation a malformed boolean reads as false.
        Assert.assertFalse(newPropServerConfiguration(properties).getPGWireConfiguration().isEnabled());

        properties.setProperty("config.validation.strict", "true");
        properties.setProperty("pg.enabled", "FALSE");
        Assert.assertFalse(newPropServerConfiguration(properties).getPGWireConfiguration().isEnabled());
        properties.setProperty("pg.enabled", "True");
        Assert.assertTrue(newPropServerConfiguration(properties).getPGWireConfiguration().isEnabled());

        properties.setProperty("pg.enabled", "tru");
        TestUtils.assertContains(
                Assert.assertThrows(ServerConfigurationException.class, () -> newPropServerConfiguration(properties)).getMessage(),
                "invalid configuration value [key=pg.enabled, value=tru, expected true or false]"
        );

        // An environment override is checked the same way.
        properties.setProperty("pg.enabled", "true");
        final Map<String, String> env = new HashMap<>();
        env.put("QDB_PG_ENABLED", "1");
        TestUtils.assertContains(
                Assert.assertThrows(ServerConfigurationException.class,
                        () -> newPropServerConfiguration(root, properties, env, new BuildInformationHolder())).getMessage(),
                "invalid configuration value [key=pg.enabled, value=1, expected true or false]"
        );
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidConfigKeys() throws Exception {
        try (InputStream inputStream = PropServerConfigurationTest.class.getResourceAsStream("/server.conf")) {
            Properties properties = new Properties();
            properties.load(inputStream);
            properties.setProperty("this.will.throw", "Test");
            properties.setProperty("this.will.also", "throw");

            newPropServerConfiguration(properties);
        }
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidDouble() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("http.text.max.required.delimiter.stddev", "abc");
        newPropServerConfiguration(properties);
    }

    @Test
    public void testInvalidExpressionMaxDepth() throws Exception {
        for (String value : new String[]{"0", "-1"}) {
            final Properties properties = new Properties();
            properties.setProperty("cairo.sql.expression.max.depth", value);
            try {
                newPropServerConfiguration(properties);
                Assert.fail(value);
            } catch (ServerConfigurationException e) {
                TestUtils.assertContains(e.getMessage(), "cairo.sql.expression.max.depth must be between 1 and 2147483647");
            }
        }
        final Properties properties = new Properties();
        properties.setProperty("cairo.sql.expression.max.depth", "1");
        Assert.assertEquals(1, newPropServerConfiguration(properties).getCairoConfiguration().getSqlExpressionMaxDepth());
    }

    @Test
    public void testInvalidGroupByBatchSizeNegative() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.parallel.groupby.batch.size", "-1");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "cairo.sql.parallel.groupby.batch.size must be between 1 and");
        }
    }

    @Test
    public void testInvalidGroupByBatchSizeTooLarge() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.parallel.groupby.batch.size", String.valueOf(io.questdb.cairo.map.Map.BATCH_ROW_INDEX_MASK + 2));
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "cairo.sql.parallel.groupby.batch.size must be between 1 and");
        }
    }

    @Test
    public void testInvalidGroupByBatchSizeZero() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.parallel.groupby.batch.size", "0");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "cairo.sql.parallel.groupby.batch.size must be between 1 and");
        }
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidIPv4Address() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("line.udp.join", "12a.990.00");
        newPropServerConfiguration(properties);
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidInt() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("http.connection.string.pool.capacity", "1234a");
        newPropServerConfiguration(properties);
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidIntSize() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("http.request.header.buffer.size", "22g");
        newPropServerConfiguration(properties);
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidLineTcpBufferSize() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("line.tcp.max.measurement.size", "14");
        properties.setProperty("line.tcp.recv.buffer.size", "14");
        newPropServerConfiguration(properties);
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidLong() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.idle.check.interval", "1234a");
        newPropServerConfiguration(properties);
    }

    @Test
    public void testInvalidParquetExportTablePrefixBlank() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_PARQUET_EXPORT_TABLE_PREFIX.getPropertyPath(), "");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "cairo.parquet.export.table.prefix");
            TestUtils.assertContains(e.getMessage(), "prefix must not be blank");
        }
    }

    @Test
    public void testInvalidParquetExportTablePrefixWhitespace() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_PARQUET_EXPORT_TABLE_PREFIX.getPropertyPath(), "   ");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "cairo.parquet.export.table.prefix");
            TestUtils.assertContains(e.getMessage(), "prefix must not be blank");
        }
    }

    @Test
    public void testInvalidTimestampLocale() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("log.timestamp.locale", "jp");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertEquals("Invalid log locale: 'jp'", e.getMessage());
        }
    }

    @Test
    public void testInvalidTimestampTimezone() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("log.timestamp.timezone", "HKK");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertEquals("Invalid log timezone: 'HKK'", e.getMessage());
        }
    }

    @Test
    public void testInvalidWalApplyBlockMaxRows() throws Exception {
        for (String value : new String[]{"0", "-1", "2_000_000_001", "abc"}) {
            Properties properties = new Properties();
            properties.setProperty("cairo.wal.apply.block.max.rows", value);
            try {
                newPropServerConfiguration(properties);
                Assert.fail("expected failure for " + value);
            } catch (ServerConfigurationException e) {
                TestUtils.assertContains(e.getMessage(), "cairo.wal.apply.block.max.rows");
            }
        }
        Properties properties = new Properties();
        properties.setProperty("cairo.wal.apply.block.max.rows", "2_000_000_000");
        Assert.assertEquals(2_000_000_000L, newPropServerConfiguration(properties).getCairoConfiguration().getWalApplyBlockMaxRows());
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidWalApplyBlockMemoryPercent() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.wal.apply.block.memory.percent", "101");
        newPropServerConfiguration(properties);
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidWalApplyBlockSizeNegative() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.wal.apply.block.size", "-1");
        newPropServerConfiguration(properties);
    }

    @Test(expected = ServerConfigurationException.class)
    public void testInvalidWalMaxLagSizeNegative() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.wal.max.lag.size", "-1");
        newPropServerConfiguration(properties);
    }

    @Test
    public void testWalApplyWorkerCountFallsBackToSharedWritePool() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("wal.apply.worker.count", "0");
        properties.setProperty("shared.worker.count", "5");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertFalse(configuration.getWalApplyPoolConfiguration().isEnabled());
        Assert.assertEquals(configuration.getSharedWorkerPoolWriteConfiguration().getWorkerCount(), configuration.getCairoConfiguration().getWalApplyWorkerCount());

        properties.setProperty("wal.apply.worker.count", "3");
        Assert.assertEquals(3, newPropServerConfiguration(properties).getCairoConfiguration().getWalApplyWorkerCount());
    }

    @Test
    public void testWalMaxLagSizeZeroAccepted() throws Exception {
        // 0 is the minimum accepted value (the guard rejects only negatives), so it must pass and
        // round-trip unchanged. Guards against a > vs >= regression in getLongSize(..., minValue).
        Properties properties = new Properties();
        properties.setProperty("cairo.wal.max.lag.size", "0");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(0, configuration.getCairoConfiguration().getWalMaxLagSize());
    }

    @Test
    public void testInvalidValidationResult() {
        Properties properties = new Properties();
        properties.setProperty("invalid.key", "value");
        PropServerConfiguration.ValidationResult result = validate(properties);
        Assert.assertNotNull(result);
        Assert.assertTrue(result.isError());
        Assert.assertNotEquals(-1, result.message().indexOf("Invalid settings"));
        Assert.assertNotEquals(-1, result.message().indexOf("* invalid.key"));
    }

    @Test
    public void testJpTimestampTimezoneCustomUtcOffset() throws Exception {
        assertTimestampTimezone(
                "月, 11 3月 2024 06:11:40 UTC+08",
                "UTC+08",
                "ja",
                "E, d MMM yyyy HH:mm:ss Z",
                "2024-03-10T22:11:40.000000Z"
        );

        assertTimestampTimezone(
                "lun, 11 mar 2024 00:11:40 CET",
                "CET",
                "it",
                "E, d MMM yyyy HH:mm:ss Z",
                "2024-03-10T23:11:40.000000Z"
        );

        assertTimestampTimezone(
                "周日, 10 3月 2024 13:11:40.222555 -10:00",
                "-10:00",
                "zh",
                "E, d MMM yyyy HH:mm:ss.SSSUUU Z",
                "2024-03-10T23:11:40.222555Z"
        );
    }

    @Test
    public void testLineUdpTimestamp() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("http.enabled", "false");
        properties.setProperty("line.udp.timestamp", "");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(CommonUtils.TIMESTAMP_UNIT_NANOS, configuration.getLineUdpReceiverConfiguration().getTimestampUnit());

        properties.setProperty("line.udp.timestamp", "n");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(CommonUtils.TIMESTAMP_UNIT_NANOS, configuration.getLineUdpReceiverConfiguration().getTimestampUnit());

        properties.setProperty("line.udp.timestamp", "u");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(CommonUtils.TIMESTAMP_UNIT_MICROS, configuration.getLineUdpReceiverConfiguration().getTimestampUnit());

        properties.setProperty("line.udp.timestamp", "ms");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(CommonUtils.TIMESTAMP_UNIT_MILLIS, configuration.getLineUdpReceiverConfiguration().getTimestampUnit());

        properties.setProperty("line.udp.timestamp", "s");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(CommonUtils.TIMESTAMP_UNIT_SECONDS, configuration.getLineUdpReceiverConfiguration().getTimestampUnit());

        properties.setProperty("line.udp.timestamp", "m");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(CommonUtils.TIMESTAMP_UNIT_MINUTES, configuration.getLineUdpReceiverConfiguration().getTimestampUnit());

        properties.setProperty("line.udp.timestamp", "h");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(CommonUtils.TIMESTAMP_UNIT_HOURS, configuration.getLineUdpReceiverConfiguration().getTimestampUnit());
    }

    @Test
    public void testMatViewRowExpiryCleanupMaxCachedPartitionsAcceptsZero() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MAX_CACHED_PARTITIONS.getPropertyPath(), "0");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(0, configuration.getCairoConfiguration().getMatViewRowExpiryCleanupMaxCachedPartitions());
    }

    @Test
    public void testMatViewRowExpiryCleanupMaxCachedPartitionsRejectsNegative() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MAX_CACHED_PARTITIONS.getPropertyPath(), "-1");
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MAX_CACHED_PARTITIONS);
    }

    @Test
    public void testMatViewRowExpiryCleanupMinExpiredFractionRejectsAboveOne() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MIN_EXPIRED_FRACTION.getPropertyPath(), "1.1");
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MIN_EXPIRED_FRACTION);
    }

    @Test
    public void testMatViewRowExpiryCleanupMinExpiredFractionRejectsNaN() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MIN_EXPIRED_FRACTION.getPropertyPath(), "NaN");
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MIN_EXPIRED_FRACTION);
    }

    @Test
    public void testMatViewRowExpiryCleanupMinExpiredFractionRejectsNegative() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MIN_EXPIRED_FRACTION.getPropertyPath(), "-0.1");
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_MAT_VIEW_ROW_EXPIRY_CLEANUP_MIN_EXPIRED_FRACTION);
    }

    @Test
    public void testMinimum2SharedWorkers() throws Exception {
        final Properties properties = new Properties();
        final PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals("shared-network", configuration.getSharedWorkerPoolNetworkConfiguration().getPoolName());
        Assert.assertTrue("must be minimum of 2 shared workers", configuration.getSharedWorkerPoolNetworkConfiguration().getWorkerCount() >= 2);

        Assert.assertEquals("shared-query", configuration.getSharedWorkerPoolQueryConfiguration().getPoolName());
        Assert.assertTrue("must be minimum of 2 shared workers", configuration.getSharedWorkerPoolQueryConfiguration().getWorkerCount() >= 2);

        Assert.assertEquals("shared-write", configuration.getSharedWorkerPoolWriteConfiguration().getPoolName());
        Assert.assertTrue("must be minimum of 2 shared workers", configuration.getSharedWorkerPoolWriteConfiguration().getWorkerCount() >= 2);
    }

    @Test
    public void testNetworkPoolFiberHostFollowsSharedProtocolFlags() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.PG_WORKER_FIBER_ENABLED.getPropertyPath(), "false");
        properties.setProperty(PropertyKey.HTTP_WORKER_FIBER_ENABLED.getPropertyPath(), "false");
        Assert.assertEquals(
                WorkerPoolMode.LEGACY,
                newPropServerConfiguration(properties).getSharedWorkerPoolNetworkConfiguration().getWorkerPoolMode()
        );

        properties.setProperty(PropertyKey.PG_WORKER_FIBER_ENABLED.getPropertyPath(), "true");
        Assert.assertEquals(
                WorkerPoolMode.FIBER_HOST,
                newPropServerConfiguration(properties).getSharedWorkerPoolNetworkConfiguration().getWorkerPoolMode()
        );

        properties.setProperty(PropertyKey.PG_WORKER_FIBER_ENABLED.getPropertyPath(), "false");
        properties.setProperty(PropertyKey.HTTP_WORKER_FIBER_ENABLED.getPropertyPath(), "true");
        Assert.assertEquals(
                WorkerPoolMode.FIBER_HOST,
                newPropServerConfiguration(properties).getSharedWorkerPoolNetworkConfiguration().getWorkerPoolMode()
        );

        properties.setProperty(PropertyKey.HTTP_ENABLED.getPropertyPath(), "false");
        Assert.assertEquals(
                WorkerPoolMode.LEGACY,
                newPropServerConfiguration(properties).getSharedWorkerPoolNetworkConfiguration().getWorkerPoolMode()
        );

        properties.clear();
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_FIBER_ENABLED.getPropertyPath(), "false");
        Assert.assertEquals(
                WorkerPoolMode.LEGACY,
                newPropServerConfiguration(properties).getSharedWorkerPoolNetworkConfiguration().getWorkerPoolMode()
        );

        properties.setProperty(PropertyKey.PG_WORKER_FIBER_ENABLED.getPropertyPath(), "false");
        properties.setProperty(PropertyKey.HTTP_WORKER_FIBER_ENABLED.getPropertyPath(), "false");
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_FIBER_ENABLED.getPropertyPath(), "true");
        Assert.assertEquals(
                WorkerPoolMode.FIBER_HOST,
                newPropServerConfiguration(properties).getSharedWorkerPoolNetworkConfiguration().getWorkerPoolMode()
        );
    }

    @Test
    public void testNewMaxBytesWinsOverDeprecatedMaxPages() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.window.tree.page.size", "512k");
        properties.setProperty("cairo.sql.window.tree.max.pages", "200");
        properties.setProperty("cairo.sql.window.tree.max.bytes", "1g");

        CairoConfiguration cairo = newPropServerConfiguration(properties).getCairoConfiguration();

        // The new key takes precedence over the deprecated alias.
        Assert.assertEquals(Numbers.SIZE_1GB, cairo.getSqlWindowTreeKeyMaxBytes());
    }

    @Test
    public void testNotValidAllowedVolumePaths0() throws Exception {
        File volumeA = temp.newFolder("volumeA");
        try {
            String aliasA = "volumeA";
            String aliasB = "volumeB";
            String volumeAPath = volumeA.getAbsolutePath();
            String volumeBPath = "banana";

            Properties properties = new Properties();
            sink.clear();
            loadVolumePath(aliasA, volumeAPath);
            sink.put(',');
            loadVolumePath(aliasB, volumeBPath);
            properties.setProperty(PropertyKey.CAIRO_VOLUMES.getPropertyPath(), sink.toString());
            try {
                newPropServerConfiguration(properties);
            } catch (ServerConfigurationException e) {
                TestUtils.assertContains(e.getMessage(), "inaccessible volume [path=banana]");
            }
        } finally {
            Assert.assertTrue(volumeA.delete());
        }
    }

    @Test
    public void testNotValidAllowedVolumePaths1() throws Exception {
        File volumeB = temp.newFolder("volumeB");
        try {
            String aliasA = "volumeA";
            String aliasB = "volumeB";
            String volumeAPath = "coconut";
            String volumeBPath = volumeB.getAbsolutePath();
            Properties properties = new Properties();
            sink.clear();
            loadVolumePath(aliasA, volumeAPath);
            sink.put(',');
            loadVolumePath(aliasB, volumeBPath);
            properties.setProperty(PropertyKey.CAIRO_VOLUMES.getPropertyPath(), sink.toString());
            try {
                newPropServerConfiguration(properties);
            } catch (ServerConfigurationException e) {
                TestUtils.assertContains(e.getMessage(), "inaccessible volume [path=coconut]");
            }
        } finally {
            Assert.assertTrue(volumeB.delete());
        }
    }

    @Test
    public void testNotValidAllowedVolumePaths2() throws Exception {
        String p = ",";
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_VOLUMES.getPropertyPath(), p);
        try {
            newPropServerConfiguration(properties);
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "invalid syntax, missing alias at offset 0");
        }
    }

    @Test
    public void testObsoleteValidationResult() {
        Properties properties = new Properties();
        properties.setProperty("line.tcp.commit.timeout", "10000");
        PropServerConfiguration.ValidationResult result = validate(properties);
        Assert.assertNotNull(result);
        Assert.assertTrue(result.isError());
        Assert.assertNotEquals(-1, result.message().indexOf("Obsolete settings"));
        Assert.assertNotEquals(-1, result.message().indexOf(
                "Replaced by `line.tcp.commit.interval.default` and `line.tcp.commit.interval.fraction`"));
    }

    @Test
    public void testPageFrameMaxRowsAcceptsBatchedProbeUpperBound() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS.getPropertyPath(), Integer.toString(1 << 24));
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(1 << 24, configuration.getCairoConfiguration().getSqlPageFrameMaxRows());
    }

    @Test
    public void testPageFrameMaxRowsRejectsOversize() throws Exception {
        Properties properties = new Properties();
        // One more than the 24-bit rowIndex field can represent; the batched GROUP BY
        // probe would silently truncate, so we reject at config time.
        properties.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS.getPropertyPath(), Integer.toString((1 << 24) + 1));
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS);
    }

    @Test
    public void testPageFrameMaxRowsRejectsZero() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS.getPropertyPath(), "0");
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS);
    }

    @Test
    public void testPageFrameMinRowsRejectsOversize() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS.getPropertyPath(), Integer.toString((1 << 24) + 1));
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS);
    }

    @Test
    public void testPageFrameMinRowsRejectsZero() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS.getPropertyPath(), "0");
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS);
    }

    @Test
    public void testPageFrameRampStartRowsAcceptsZero() throws Exception {
        // 0 gives every page frame its regular size
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS.getPropertyPath(), "0");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(0, configuration.getCairoConfiguration().getSqlPageFrameRampStartRows());
    }

    @Test
    public void testPageFrameRampStartRowsRejectsNegative() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS.getPropertyPath(), "-1");
        try {
            newPropServerConfiguration(properties);
            Assert.fail("expected ServerConfigurationException");
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "cairo.sql.page.frame.ramp.start.rows must not be negative");
        }
    }

    @Test
    public void testPageFrameSmallMaxRowsRejectsOversize() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS.getPropertyPath(), Integer.toString((1 << 24) + 1));
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS);
    }

    @Test
    public void testPageFrameSmallMinRowsRejectsOversize() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS.getPropertyPath(), Integer.toString((1 << 24) + 1));
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS);
    }

    @Test
    public void testO3UnifiedSplitCapAndLegacyAliases() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Properties properties = new Properties();
            properties.setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS.getPropertyPath(), "7");
            Assert.assertEquals(7, newPropServerConfiguration(properties).getCairoConfiguration().getO3PartitionMaxSplits());
            properties.setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS.getPropertyPath(), "3");
            Assert.assertEquals(3, newPropServerConfiguration(properties).getCairoConfiguration().getO3PartitionMaxSplits());
            // The mid cap is independent of the unified cap: it applies only to non-WAL tables.
            Assert.assertEquals(1, newPropServerConfiguration(properties).getCairoConfiguration().getO3MidPartitionMaxSplits());
            properties.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS.getPropertyPath(), "1000");
            Assert.assertEquals(3, newPropServerConfiguration(properties).getCairoConfiguration().getO3PartitionMaxSplits());
            Assert.assertEquals(1000, newPropServerConfiguration(properties).getCairoConfiguration().getO3MidPartitionMaxSplits());
        });
    }

    @Test
    public void testPartitionCompactionPressureRatio() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Properties properties = new Properties();
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO.getPropertyPath(), "0.2");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_TABLE_PRESSURE_DEAD_RATIO.getPropertyPath(), "0.1");
            Assert.assertEquals(0.1, newPropServerConfiguration(properties).getCairoConfiguration().getPartitionCompactionTablePressureDeadRatio(), 0.0);
        });
    }

    @Test
    public void testPartitionCompactionPressureRatioDefaultsBelowDeadRowsRatio() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Properties properties = new Properties();
            Assert.assertEquals(0.5, newPropServerConfiguration(properties).getCairoConfiguration().getPartitionCompactionTablePressureDeadRatio(), 0.0);
            // Only the waste ratio is set: the pressure ratio follows it down rather than failing startup.
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO.getPropertyPath(), "0.5");
            Assert.assertEquals(0.25, newPropServerConfiguration(properties).getCairoConfiguration().getPartitionCompactionTablePressureDeadRatio(), 0.0);
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO.getPropertyPath(), "0.2");
            Assert.assertEquals(0.1, newPropServerConfiguration(properties).getCairoConfiguration().getPartitionCompactionTablePressureDeadRatio(), 0.0);
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO.getPropertyPath(), "3");
            Assert.assertEquals(0.5, newPropServerConfiguration(properties).getCairoConfiguration().getPartitionCompactionTablePressureDeadRatio(), 0.0);
        });
    }

    @Test
    public void testPartitionCompactionPressureRatioRejectsInvalidValues() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Properties properties = new Properties();
            for (String value : new String[]{"0", "-0.1", "NaN", "Infinity", "1", "1.1"}) {
                properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_TABLE_PRESSURE_DEAD_RATIO.getPropertyPath(), value);
                try {
                    newPropServerConfiguration(properties);
                    Assert.fail("accepted invalid pressure ratio: " + value);
                } catch (ServerConfigurationException e) {
                    TestUtils.assertContains(e.getMessage(), PropertyKey.CAIRO_PARTITION_COMPACTION_TABLE_PRESSURE_DEAD_RATIO.getPropertyPath());
                }
            }
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_TABLE_PRESSURE_DEAD_RATIO.getPropertyPath(), "0.5");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO.getPropertyPath(), "NaN");
            try {
                newPropServerConfiguration(properties);
                Assert.fail("a pressure ratio cannot be below NaN");
            } catch (ServerConfigurationException e) {
                TestUtils.assertContains(e.getMessage(), PropertyKey.CAIRO_PARTITION_COMPACTION_TABLE_PRESSURE_DEAD_RATIO.getPropertyPath());
            }
        });
    }

    @Test
    public void testPartitionCompactionTuning() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Properties properties = new Properties();
            CairoConfiguration cfg = newPropServerConfiguration(properties).getCairoConfiguration();
            Assert.assertEquals(Micros.MINUTE_MICROS, cfg.getO3PartitionClusterBinWidth());
            Assert.assertEquals(4096, cfg.getO3PartitionClusterMaxBins());
            Assert.assertEquals(2, cfg.getO3PartitionPreSplitMinPieceMultiple());
            Assert.assertEquals(Micros.MINUTE_MICROS, cfg.getPartitionCompactionDeclineBackoffMin());
            Assert.assertEquals(2, cfg.getPartitionCompactionDeclineBackoffMultiplier());
            Assert.assertEquals(2, cfg.getPartitionCompactionIoCostMultiplier());
            Assert.assertEquals(10, cfg.getPartitionCompactionMoveTailDeadRowsPercent());
            Assert.assertEquals(1_000, cfg.getPartitionCompactionMoveTailPieceThreshold());
            Assert.assertEquals(2, cfg.getPartitionCompactionMoveTailPrefixMultiple());
            Assert.assertEquals(4, cfg.getPartitionCompactionSquashTargetSizeMultiple());
            Assert.assertEquals(30 * Micros.MINUTE_MICROS, cfg.getPartitionCompactionSwapTimeout());
            Assert.assertEquals(50, cfg.getPartitionCompactionTableDeadStopTriggerPercent());

            properties.setProperty(PropertyKey.CAIRO_O3_PARTITION_CLUSTER_BIN_WIDTH.getPropertyPath(), "5s");
            properties.setProperty(PropertyKey.CAIRO_O3_PARTITION_CLUSTER_MAX_BINS.getPropertyPath(), "100");
            properties.setProperty(PropertyKey.CAIRO_O3_PARTITION_PRESPLIT_MIN_PIECE_MULTIPLE.getPropertyPath(), "3");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DECLINE_BACKOFF_MIN.getPropertyPath(), "10s");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DECLINE_BACKOFF_MULTIPLIER.getPropertyPath(), "4");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IO_COST_MULTIPLIER.getPropertyPath(), "3");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_MOVE_TAIL_DEAD_ROWS_PERCENT.getPropertyPath(), "25");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_MOVE_TAIL_PIECE_THRESHOLD.getPropertyPath(), "500");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_MOVE_TAIL_PREFIX_MULTIPLE.getPropertyPath(), "5");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_SQUASH_TARGET_SIZE_MULTIPLE.getPropertyPath(), "8");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_SWAP_TIMEOUT.getPropertyPath(), "5m");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_TABLE_DEAD_STOP_TRIGGER_PERCENT.getPropertyPath(), "25");
            cfg = newPropServerConfiguration(properties).getCairoConfiguration();
            Assert.assertEquals(5 * Micros.SECOND_MICROS, cfg.getO3PartitionClusterBinWidth());
            Assert.assertEquals(100, cfg.getO3PartitionClusterMaxBins());
            Assert.assertEquals(3, cfg.getO3PartitionPreSplitMinPieceMultiple());
            Assert.assertEquals(10 * Micros.SECOND_MICROS, cfg.getPartitionCompactionDeclineBackoffMin());
            Assert.assertEquals(4, cfg.getPartitionCompactionDeclineBackoffMultiplier());
            Assert.assertEquals(3, cfg.getPartitionCompactionIoCostMultiplier());
            Assert.assertEquals(25, cfg.getPartitionCompactionMoveTailDeadRowsPercent());
            Assert.assertEquals(500, cfg.getPartitionCompactionMoveTailPieceThreshold());
            Assert.assertEquals(5, cfg.getPartitionCompactionMoveTailPrefixMultiple());
            Assert.assertEquals(8, cfg.getPartitionCompactionSquashTargetSizeMultiple());
            Assert.assertEquals(5 * Micros.MINUTE_MICROS, cfg.getPartitionCompactionSwapTimeout());
            Assert.assertEquals(25, cfg.getPartitionCompactionTableDeadStopTriggerPercent());

            // Out-of-range values are clamped rather than rejected...
            properties.setProperty(PropertyKey.CAIRO_O3_PARTITION_CLUSTER_MAX_BINS.getPropertyPath(), "100000000");
            properties.setProperty(PropertyKey.CAIRO_O3_PARTITION_PRESPLIT_MIN_PIECE_MULTIPLE.getPropertyPath(), "0");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DECLINE_BACKOFF_MIN.getPropertyPath(), "2h");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DECLINE_BACKOFF_MULTIPLIER.getPropertyPath(), "0");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IO_COST_MULTIPLIER.getPropertyPath(), "-1");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_MOVE_TAIL_PIECE_THRESHOLD.getPropertyPath(), "-1");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_MOVE_TAIL_PREFIX_MULTIPLE.getPropertyPath(), "0");
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_SQUASH_TARGET_SIZE_MULTIPLE.getPropertyPath(), "-1");
            cfg = newPropServerConfiguration(properties).getCairoConfiguration();
            Assert.assertEquals(1 << 20, cfg.getO3PartitionClusterMaxBins());
            Assert.assertEquals(1, cfg.getO3PartitionPreSplitMinPieceMultiple());
            // The minimum back-off never exceeds the maximum.
            Assert.assertEquals(cfg.getPartitionCompactionDeclineBackoffMax(), cfg.getPartitionCompactionDeclineBackoffMin());
            Assert.assertEquals(1, cfg.getPartitionCompactionDeclineBackoffMultiplier());
            Assert.assertEquals(1, cfg.getPartitionCompactionIoCostMultiplier());
            Assert.assertEquals(0, cfg.getPartitionCompactionMoveTailPieceThreshold());
            Assert.assertEquals(1, cfg.getPartitionCompactionMoveTailPrefixMultiple());
            Assert.assertEquals(0, cfg.getPartitionCompactionSquashTargetSizeMultiple());

            // ...except the stop-trigger percentage, which must be a percentage.
            properties.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_TABLE_DEAD_STOP_TRIGGER_PERCENT.getPropertyPath(), "101");
            try {
                newPropServerConfiguration(properties);
                Assert.fail("accepted a stop-trigger percentage above 100");
            } catch (ServerConfigurationException e) {
                TestUtils.assertContains(e.getMessage(), PropertyKey.CAIRO_PARTITION_COMPACTION_TABLE_DEAD_STOP_TRIGGER_PERCENT.getPropertyPath());
            }
        });
    }

    @Test
    public void testPartitionBy() throws Exception {
        Properties properties = new Properties();
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(PartitionBy.DAY, configuration.getLineTcpReceiverConfiguration().getDefaultPartitionBy());
        Assert.assertEquals(PartitionBy.DAY, configuration.getLineUdpReceiverConfiguration().getDefaultPartitionBy());

        properties.setProperty("line.tcp.default.partition.by", "YEAR");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(PartitionBy.YEAR, configuration.getLineTcpReceiverConfiguration().getDefaultPartitionBy());
        Assert.assertEquals(PartitionBy.DAY, configuration.getLineUdpReceiverConfiguration().getDefaultPartitionBy());

        properties.setProperty("line.default.partition.by", "WEEK");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(PartitionBy.WEEK, configuration.getLineTcpReceiverConfiguration().getDefaultPartitionBy());
        Assert.assertEquals(PartitionBy.WEEK, configuration.getLineUdpReceiverConfiguration().getDefaultPartitionBy());

        properties.setProperty("line.default.partition.by", "MONTH");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(PartitionBy.MONTH, configuration.getLineTcpReceiverConfiguration().getDefaultPartitionBy());
        Assert.assertEquals(PartitionBy.MONTH, configuration.getLineUdpReceiverConfiguration().getDefaultPartitionBy());

        properties.setProperty("line.default.partition.by", "DAY");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(PartitionBy.DAY, configuration.getLineTcpReceiverConfiguration().getDefaultPartitionBy());
        Assert.assertEquals(PartitionBy.DAY, configuration.getLineUdpReceiverConfiguration().getDefaultPartitionBy());

        properties.setProperty("line.default.partition.by", "YEAR");
        properties.setProperty("line.tcp.default.partition.by", "MONTH");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(PartitionBy.YEAR, configuration.getLineTcpReceiverConfiguration().getDefaultPartitionBy());
        Assert.assertEquals(PartitionBy.YEAR, configuration.getLineUdpReceiverConfiguration().getDefaultPartitionBy());

        properties.setProperty("line.default.partition.by", "15 MINUTES");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(PartitionBy.MINUTE_15, configuration.getLineTcpReceiverConfiguration().getDefaultPartitionBy());
        Assert.assertEquals(PartitionBy.MINUTE_15, configuration.getLineUdpReceiverConfiguration().getDefaultPartitionBy());

        properties.setProperty("line.default.partition.by", "5minute");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(PartitionBy.MINUTE_5, configuration.getLineTcpReceiverConfiguration().getDefaultPartitionBy());

        // an unsupported size falls back to DAY
        properties.setProperty("line.default.partition.by", "7 MINUTES");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(PartitionBy.DAY, configuration.getLineTcpReceiverConfiguration().getDefaultPartitionBy());
    }

    @Test
    public void testQwpBrowserAllowedOrigins() throws Exception {
        Properties properties = new Properties();
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertFalse(configuration.getHttpServerConfiguration().getQwpBrowserAllowedOrigins().isAllowed(
                new Utf8String("https://app.example.com")));

        properties.setProperty(PropertyKey.QWP_BROWSER_ALLOWED_ORIGINS.getPropertyPath(), "https://app.example.com");
        configuration = newPropServerConfiguration(properties);
        Assert.assertTrue(configuration.getHttpServerConfiguration().getQwpBrowserAllowedOrigins().isAllowed(
                new Utf8String("https://app.example.com")));
    }

    @Test(expected = ServerConfigurationException.class)
    public void testQwpBrowserAllowedOriginsRejectsInvalidEntry() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.QWP_BROWSER_ALLOWED_ORIGINS.getPropertyPath(), "https://app.example.com/*");
        newPropServerConfiguration(properties);
    }

    @Test
    public void testQwpMaxRowsPerTable() throws Exception {
        Properties properties = new Properties();
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(QwpConstants.DEFAULT_MAX_ROWS_PER_TABLE, configuration.getQwpUdpReceiverConfiguration().getMaxRowsPerTable());
        Assert.assertEquals(
                QwpConstants.DEFAULT_MAX_ROWS_PER_TABLE,
                configuration.getHttpServerConfiguration().getLineHttpProcessorConfiguration().getQwpMaxRowsPerTable()
        );

        properties.setProperty(PropertyKey.QWP_MAX_ROWS_PER_TABLE.getPropertyPath(), "512");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(512, configuration.getQwpUdpReceiverConfiguration().getMaxRowsPerTable());
        Assert.assertEquals(512, configuration.getHttpServerConfiguration().getLineHttpProcessorConfiguration().getQwpMaxRowsPerTable());
    }

    @Test(expected = ServerConfigurationException.class)
    public void testQwpMaxRowsPerTableRejectsValuesAboveProtocolDefault() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(
                PropertyKey.QWP_MAX_ROWS_PER_TABLE.getPropertyPath(),
                Integer.toString(QwpConstants.DEFAULT_MAX_ROWS_PER_TABLE + 1)
        );
        newPropServerConfiguration(properties);
    }

    @Test
    public void testQwpMaxTablesPerConnection() throws Exception {
        Properties properties = new Properties();
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(QwpConstants.DEFAULT_MAX_TABLES_PER_CONNECTION, configuration.getQwpUdpReceiverConfiguration().getMaxTablesPerConnection());
        Assert.assertEquals(
                QwpConstants.DEFAULT_MAX_TABLES_PER_CONNECTION,
                configuration.getHttpServerConfiguration().getLineHttpProcessorConfiguration().getQwpMaxTablesPerConnection()
        );

        properties.setProperty(PropertyKey.QWP_MAX_TABLES_PER_CONNECTION.getPropertyPath(), "500");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(500, configuration.getQwpUdpReceiverConfiguration().getMaxTablesPerConnection());
        Assert.assertEquals(500, configuration.getHttpServerConfiguration().getLineHttpProcessorConfiguration().getQwpMaxTablesPerConnection());
    }

    @Test(expected = ServerConfigurationException.class)
    public void testQwpMaxTablesPerConnectionRejectsZero() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.QWP_MAX_TABLES_PER_CONNECTION.getPropertyPath(), "0");
        newPropServerConfiguration(properties);
    }

    @Test
    public void testQwpMinIdleMsBeforeWriterRelease() throws Exception {
        Properties properties = new Properties();
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(
                30_000,
                configuration.getHttpServerConfiguration().getLineHttpProcessorConfiguration().getQwpMinIdleMsBeforeWriterRelease()
        );

        properties.setProperty(PropertyKey.QWP_MIN_IDLE_MS_BEFORE_WRITER_RELEASE.getPropertyPath(), "5s");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(
                5_000,
                configuration.getHttpServerConfiguration().getLineHttpProcessorConfiguration().getQwpMinIdleMsBeforeWriterRelease()
        );

        properties.setProperty(PropertyKey.QWP_MIN_IDLE_MS_BEFORE_WRITER_RELEASE.getPropertyPath(), "0");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(
                0,
                configuration.getHttpServerConfiguration().getLineHttpProcessorConfiguration().getQwpMinIdleMsBeforeWriterRelease()
        );
    }

    @Test
    public void testMemoryUsageLogConfiguration() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.MEMORY_USAGE_LOG_ENABLED.getPropertyPath(), "false");
        properties.setProperty(PropertyKey.MEMORY_USAGE_LOG_INTERVAL.getPropertyPath(), "5s");

        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertFalse(configuration.getMemoryConfiguration().isMemoryUsageLogEnabled());
        Assert.assertEquals(5_000, configuration.getMemoryConfiguration().getMemoryUsageLogInterval());
    }

    @Test
    public void testMetricsPersistenceConfiguration() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("metrics.persist.enabled", "true");
        properties.setProperty("metrics.persist.exclude", "foo.*");
        properties.setProperty("metrics.persist.interval", "2s");
        properties.setProperty("metrics.persist.parquet.enabled", "false");
        properties.setProperty("metrics.persist.sync.interval", "5m");
        properties.setProperty("metrics.persist.ttl", "2 DAYS");
        properties.setProperty("metrics.persist.virtual.interval", "3m");

        final PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertFalse(configuration.getMetricsConfiguration().isEnabled());
        Assert.assertTrue(configuration.getMetrics().isEnabled());
        Assert.assertFalse(configuration.getMetrics().isScrapeEnabled());
        Assert.assertTrue(configuration.getMetricsConfiguration().isPersistEnabled());
        Assert.assertFalse(configuration.getMetricsConfiguration().isPersistParquetEnabled());
        Assert.assertEquals(2_000_000, configuration.getMetricsConfiguration().getPersistIntervalMicros());
        Assert.assertEquals(300_000_000, configuration.getMetricsConfiguration().getPersistSyncIntervalMicros());
        Assert.assertEquals(180_000_000, configuration.getMetricsConfiguration().getPersistVirtualIntervalMicros());
        TestUtils.assertEquals("foo.*", configuration.getMetricsConfiguration().getPersistExclude());
        TestUtils.assertEquals("2 DAYS", configuration.getMetricsConfiguration().getPersistTtl());
    }

    @Test
    public void testMetricsPersistenceExcludeAcceptsEmptyValue() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.METRICS_PERSIST_ENABLED.getPropertyPath(), "true");
        properties.setProperty(PropertyKey.METRICS_PERSIST_EXCLUDE.getPropertyPath(), "");

        final PropServerConfiguration configuration = newPropServerConfiguration(properties);
        TestUtils.assertEquals("", configuration.getMetricsConfiguration().getPersistExclude());
    }

    @Test
    public void testMetricsPersistenceExcludeRejectsInvalidEnvironmentValue() throws Exception {
        final Map<String, String> env = new HashMap<>();
        env.put(PropertyKey.METRICS_PERSIST_EXCLUDE.getEnvVarName(), "worker_pool_fiber_(");
        try {
            newPropServerConfiguration(root, new Properties(), env, new BuildInformationHolder());
            Assert.fail("expected ServerConfigurationException");
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), PropertyKey.METRICS_PERSIST_EXCLUDE.getPropertyPath());
        }
    }

    @Test
    public void testMetricsPersistenceExcludeRejectsInvalidValues() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.METRICS_PERSIST_EXCLUDE.getPropertyPath(), "worker_pool_fiber_(");
        assertInvalidConfiguration(properties, PropertyKey.METRICS_PERSIST_EXCLUDE);
        properties.setProperty(PropertyKey.METRICS_PERSIST_EXCLUDE.getPropertyPath(), "[");
        assertInvalidConfiguration(properties, PropertyKey.METRICS_PERSIST_EXCLUDE);
        properties.setProperty(PropertyKey.METRICS_PERSIST_ENABLED.getPropertyPath(), "true");
        properties.setProperty(PropertyKey.METRICS_PERSIST_EXCLUDE.getPropertyPath(), "*foo");
        assertInvalidConfiguration(properties, PropertyKey.METRICS_PERSIST_EXCLUDE);
    }

    @Test
    public void testMetricsPersistenceSyncInterval() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.METRICS_PERSIST_SYNC_INTERVAL.getPropertyPath(), "-5s");
        Assert.assertEquals(-1, newPropServerConfiguration(properties).getMetricsConfiguration().getPersistSyncIntervalMicros());

        properties.setProperty(PropertyKey.METRICS_PERSIST_SYNC_INTERVAL.getPropertyPath(), "0");
        Assert.assertEquals(0, newPropServerConfiguration(properties).getMetricsConfiguration().getPersistSyncIntervalMicros());

        properties.setProperty(PropertyKey.METRICS_PERSIST_SYNC_INTERVAL.getPropertyPath(), "5m");
        Assert.assertEquals(300_000_000, newPropServerConfiguration(properties).getMetricsConfiguration().getPersistSyncIntervalMicros());
    }

    @Test
    public void testMetricsPersistenceTtlRejectsInvalidEnvironmentValue() throws Exception {
        final Map<String, String> env = new HashMap<>();
        env.put(PropertyKey.METRICS_PERSIST_TTL.getEnvVarName(), "7 DAYZ");
        try {
            newPropServerConfiguration(root, new Properties(), env, new BuildInformationHolder());
            Assert.fail("expected ServerConfigurationException");
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), PropertyKey.METRICS_PERSIST_TTL.getPropertyPath());
        }
    }

    @Test
    public void testMetricsPersistenceTtlRejectsInvalidValues() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.METRICS_PERSIST_TTL.getPropertyPath(), "7 DAYZ");
        assertInvalidConfiguration(properties, PropertyKey.METRICS_PERSIST_TTL);
        properties.setProperty(PropertyKey.METRICS_PERSIST_TTL.getPropertyPath(), "1 HOUR");
        assertInvalidConfiguration(properties, PropertyKey.METRICS_PERSIST_TTL);
        properties.setProperty(PropertyKey.METRICS_PERSIST_TTL.getPropertyPath(), "1 DAY extra");
        assertInvalidConfiguration(properties, PropertyKey.METRICS_PERSIST_TTL);
    }

    @Test
    public void testMemoryUsageLogIntervalAcceptsMax() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.MEMORY_USAGE_LOG_INTERVAL.getPropertyPath(), "86_400_000");

        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(86_400_000, configuration.getMemoryConfiguration().getMemoryUsageLogInterval());
    }

    @Test
    public void testMemoryUsageLogIntervalRejectsZero() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.MEMORY_USAGE_LOG_INTERVAL.getPropertyPath(), "0");
        assertInvalidConfiguration(properties, PropertyKey.MEMORY_USAGE_LOG_INTERVAL);
    }

    @Test
    public void testMemoryUsageLogIntervalRejectsAboveMax() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.MEMORY_USAGE_LOG_INTERVAL.getPropertyPath(), "86_400_001");
        assertInvalidConfiguration(properties, PropertyKey.MEMORY_USAGE_LOG_INTERVAL);
    }

    @Test
    public void testMemoryUsageLogIntervalRejectsNegative() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.MEMORY_USAGE_LOG_INTERVAL.getPropertyPath(), "-1");
        assertInvalidConfiguration(properties, PropertyKey.MEMORY_USAGE_LOG_INTERVAL);
    }

    @Test
    public void testStreamGroupByPropertyAndEnvironment() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.stream.groupby.enabled", "false");
        Assert.assertFalse(newPropServerConfiguration(properties).getCairoConfiguration().isSqlStreamGroupByEnabled());
        Map<String, String> env = new HashMap<>();
        env.put("QDB_CAIRO_SQL_STREAM_GROUPBY_ENABLED", "true");
        Assert.assertTrue(newPropServerConfiguration(root, properties, env, new BuildInformationHolder())
                .getCairoConfiguration().isSqlStreamGroupByEnabled());
    }

    @Test
    public void testQwpUdpCommitIntervalRejectsZero() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.QWP_UDP_COMMIT_INTERVAL.getPropertyPath(), "0");
        assertInvalidConfiguration(properties, PropertyKey.QWP_UDP_COMMIT_INTERVAL);
    }

    @Test
    public void testParallelHashJoinEnabledPropertyAndEnvironment() throws Exception {
        Properties properties = new Properties();
        // On by default with shared query workers, as the other parallel SQL switches are.
        properties.setProperty("shared.query.worker.count", "4");
        Assert.assertTrue(newPropServerConfiguration(properties).getCairoConfiguration().isSqlParallelHashJoinEnabled());
        // Off by default without them.
        properties.setProperty("shared.query.worker.count", "0");
        Assert.assertFalse(newPropServerConfiguration(properties).getCairoConfiguration().isSqlParallelHashJoinEnabled());
        // The property wins over the default either way.
        properties.setProperty("cairo.sql.parallel.hash.join.enabled", "true");
        Assert.assertTrue(newPropServerConfiguration(properties).getCairoConfiguration().isSqlParallelHashJoinEnabled());
        properties.setProperty("shared.query.worker.count", "4");
        properties.setProperty("cairo.sql.parallel.hash.join.enabled", "false");
        Assert.assertFalse(newPropServerConfiguration(properties).getCairoConfiguration().isSqlParallelHashJoinEnabled());
        // The environment wins over the property.
        Map<String, String> env = new HashMap<>();
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_ENABLED", "true");
        Assert.assertTrue(newPropServerConfiguration(root, properties, env, new BuildInformationHolder())
                .getCairoConfiguration().isSqlParallelHashJoinEnabled());
        properties.remove("cairo.sql.parallel.hash.join.enabled");
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_ENABLED", "false");
        Assert.assertFalse(newPropServerConfiguration(root, properties, env, new BuildInformationHolder())
                .getCairoConfiguration().isSqlParallelHashJoinEnabled());
    }

    @Test
    public void testParallelHashJoinAloneKeepsSharedQueryPool() throws Exception {
        // Every other parallel SQL kind is off. The parallel hash join runs on the shared query pool,
        // and a context with no query workers turns it off, so the pool must start for it.
        final Properties properties = parallelSqlKindsOff();
        properties.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_ENABLED.getPropertyPath(), "true");
        final PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertTrue(configuration.getCairoConfiguration().isSqlParallelHashJoinEnabled());
        Assert.assertEquals(4, configuration.getSharedWorkerPoolQueryConfiguration().getWorkerCount());
    }

    @Test
    public void testSharedQueryPoolFollowsParallelSqlKinds() throws Exception {
        // With every parallel SQL kind off, the server starts no query worker.
        Properties properties = parallelSqlKindsOff();
        Assert.assertEquals(0, newPropServerConfiguration(properties).getSharedWorkerPoolQueryConfiguration().getWorkerCount());
        // Any one kind on its own keeps the 4 configured workers. The parallel hash join has a test
        // of its own, testParallelHashJoinAloneKeepsSharedQueryPool.
        for (PropertyKey kind : new PropertyKey[]{
                PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED,
                PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED,
                PropertyKey.CAIRO_SQL_PARALLEL_HORIZON_JOIN_ENABLED,
                PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED,
                PropertyKey.CAIRO_SQL_PARALLEL_TOP_K_ENABLED,
                PropertyKey.CAIRO_SQL_PARALLEL_WINDOW_JOIN_ENABLED,
        }) {
            properties = parallelSqlKindsOff();
            properties.setProperty(kind.getPropertyPath(), "true");
            Assert.assertEquals(kind.getPropertyPath(), 4, newPropServerConfiguration(properties).getSharedWorkerPoolQueryConfiguration().getWorkerCount());
        }
    }

    @Test
    public void testParallelHashJoinPageFrameMaxRows() throws Exception {
        Properties properties = new Properties();
        Assert.assertEquals(100_000, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinPageFrameMaxRows());
        // The value stands whatever cairo.sql.page.frame.max.rows, which the join's frames also
        // respect.
        properties.setProperty("cairo.sql.page.frame.max.rows", "4096");
        Assert.assertEquals(100_000, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinPageFrameMaxRows());
        properties.setProperty("cairo.sql.parallel.hash.join.page.frame.max.rows", "1");
        Assert.assertEquals(1, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinPageFrameMaxRows());
        // The largest page frame the server accepts, 2^24 rows.
        properties.setProperty("cairo.sql.parallel.hash.join.page.frame.max.rows", "16777216");
        Assert.assertEquals(16_777_216, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinPageFrameMaxRows());
        Map<String, String> env = new HashMap<>();
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_PAGE_FRAME_MAX_ROWS", "250_000");
        Assert.assertEquals(250_000, newPropServerConfiguration(root, properties, env, new BuildInformationHolder())
                .getCairoConfiguration().getSqlParallelHashJoinPageFrameMaxRows());

        properties.clear();
        for (String value : new String[]{"0", "-1", "-2147483648", "16777217", "2147483647"}) {
            properties.setProperty("cairo.sql.parallel.hash.join.page.frame.max.rows", value);
            assertConfigurationError(properties, "cairo.sql.parallel.hash.join.page.frame.max.rows must be between 1 and 16777216");
        }
        for (String value : new String[]{"2147483648", "lots", ""}) {
            properties.setProperty("cairo.sql.parallel.hash.join.page.frame.max.rows", value);
            assertConfigurationError(properties, "invalid configuration value [key=cairo.sql.parallel.hash.join.page.frame.max.rows, value=" + value + "]");
        }
        properties.clear();
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_PAGE_FRAME_MAX_ROWS", "0");
        try {
            newPropServerConfiguration(root, properties, env, new BuildInformationHolder());
            Assert.fail("expected ServerConfigurationException");
        } catch (ServerConfigurationException e) {
            TestUtils.assertEquals("cairo.sql.parallel.hash.join.page.frame.max.rows must be between 1 and 16777216", e.getMessage());
        }
    }

    @Test
    public void testParallelHashJoinTaskOutputMaxRows() throws Exception {
        Properties properties = new Properties();
        // The default is a probe frame's rows: the smaller of cairo.sql.page.frame.max.rows and
        // cairo.sql.parallel.hash.join.page.frame.max.rows, 1,000,000 and 100,000 by default.
        Assert.assertEquals(100_000, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTaskOutputMaxRows());
        properties.setProperty("cairo.sql.parallel.hash.join.page.frame.max.rows", "250000");
        Assert.assertEquals(250_000, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTaskOutputMaxRows());
        properties.setProperty("cairo.sql.parallel.hash.join.page.frame.max.rows", "2000000");
        Assert.assertEquals(1_000_000, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTaskOutputMaxRows());
        properties.remove("cairo.sql.parallel.hash.join.page.frame.max.rows");
        properties.setProperty("cairo.sql.page.frame.max.rows", "4096");
        Assert.assertEquals(4096, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTaskOutputMaxRows());
        properties.setProperty("cairo.sql.parallel.hash.join.task.output.max.rows", "1");
        Assert.assertEquals(1, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTaskOutputMaxRows());
        properties.setProperty("cairo.sql.parallel.hash.join.task.output.max.rows", "2147483647");
        Assert.assertEquals(Integer.MAX_VALUE, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTaskOutputMaxRows());
        Map<String, String> env = new HashMap<>();
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS", "250_000");
        Assert.assertEquals(250_000, newPropServerConfiguration(root, properties, env, new BuildInformationHolder())
                .getCairoConfiguration().getSqlParallelHashJoinTaskOutputMaxRows());

        properties.clear();
        properties.setProperty("cairo.sql.parallel.hash.join.task.output.max.rows", "0");
        assertConfigurationError(properties, "invalid configuration value [key=cairo.sql.parallel.hash.join.task.output.max.rows, value=0]");
        properties.setProperty("cairo.sql.parallel.hash.join.task.output.max.rows", "-1");
        assertConfigurationError(properties, "invalid configuration value [key=cairo.sql.parallel.hash.join.task.output.max.rows, value=-1]");
        properties.setProperty("cairo.sql.parallel.hash.join.task.output.max.rows", "-2147483648");
        assertConfigurationError(properties, "invalid configuration value [key=cairo.sql.parallel.hash.join.task.output.max.rows, value=-2147483648]");
        properties.setProperty("cairo.sql.parallel.hash.join.task.output.max.rows", "2147483648");
        assertConfigurationError(properties, "invalid configuration value [key=cairo.sql.parallel.hash.join.task.output.max.rows, value=2147483648]");
        properties.setProperty("cairo.sql.parallel.hash.join.task.output.max.rows", "lots");
        assertConfigurationError(properties, "invalid configuration value [key=cairo.sql.parallel.hash.join.task.output.max.rows, value=lots]");
        properties.setProperty("cairo.sql.parallel.hash.join.task.output.max.rows", "");
        assertConfigurationError(properties, "invalid configuration value [key=cairo.sql.parallel.hash.join.task.output.max.rows, value=]");
        properties.clear();
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS", "0");
        try {
            newPropServerConfiguration(root, properties, env, new BuildInformationHolder());
            Assert.fail("expected ServerConfigurationException");
        } catch (ServerConfigurationException e) {
            TestUtils.assertEquals("invalid configuration value [key=cairo.sql.parallel.hash.join.task.output.max.rows, value=0]", e.getMessage());
        }
    }

    @Test
    public void testParallelHashJoinTupleRingMaxSize() throws Exception {
        Properties properties = new Properties();
        // 32 query workers: dispatch limit min(32, 32) = 32, queue capacity min(4 * 32, 256) = 128,
        // so 32 probe frames of 100,000 rows, the smaller of cairo.sql.page.frame.max.rows and
        // cairo.sql.parallel.hash.join.page.frame.max.rows, at 48 bytes per row, the tuples of a
        // five-join stack.
        properties.setProperty("shared.query.worker.count", "32");
        Assert.assertEquals(153_600_000, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());
        // 4 query workers: dispatch limit 4, queue capacity 16.
        properties.setProperty("shared.query.worker.count", "4");
        Assert.assertEquals(19_200_000, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());
        // A dispatch limit above the queue capacity: the queue's 16 frames bound the ring.
        properties.setProperty("cairo.sql.parallel.filter.dispatch.limit", "100");
        Assert.assertEquals(76_800_000, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());
        // A queue capacity below the dispatch limit of 4.
        properties.remove("cairo.sql.parallel.filter.dispatch.limit");
        properties.setProperty("cairo.page.frame.reduce.queue.capacity", "2");
        Assert.assertEquals(9_600_000, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());
        // Larger probe frames: 2 frames of 250,000 rows, and, past the page frame maximum, of its
        // 1,000,000 rows.
        properties.setProperty("cairo.sql.parallel.hash.join.page.frame.max.rows", "250000");
        Assert.assertEquals(24_000_000, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());
        properties.setProperty("cairo.sql.parallel.hash.join.page.frame.max.rows", "2000000");
        Assert.assertEquals(96_000_000, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());
        // Smaller page frames: 2 frames of 1,000 rows.
        properties.setProperty("cairo.sql.page.frame.max.rows", "1000");
        Assert.assertEquals(96_000, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());
        // The largest page frames the server accepts, 2^24 rows, with the largest dispatch limit and
        // a queue capacity of 2^30, do not overflow.
        properties.setProperty("cairo.sql.page.frame.max.rows", "16777216");
        properties.setProperty("cairo.sql.parallel.hash.join.page.frame.max.rows", "16777216");
        properties.setProperty("cairo.sql.parallel.filter.dispatch.limit", "2147483647");
        properties.setProperty("cairo.page.frame.reduce.queue.capacity", "1073741824");
        Assert.assertEquals(
                864_691_128_455_135_232L,
                newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize()
        );
        properties.clear();
        // No query workers: the dispatch limit is 0, and the join still dispatches one frame.
        properties.setProperty("shared.query.worker.count", "0");
        Assert.assertEquals(0, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());
        // A negative dispatch limit does not make the default negative, which would fail the start.
        properties.setProperty("shared.query.worker.count", "4");
        properties.setProperty("cairo.sql.parallel.filter.dispatch.limit", "-1");
        Assert.assertEquals(0, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());

        properties.clear();
        properties.setProperty("cairo.sql.parallel.hash.join.tuple.ring.max.size", "64M");
        Assert.assertEquals(64 * Numbers.SIZE_1MB, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());
        properties.setProperty("cairo.sql.parallel.hash.join.tuple.ring.max.size", "0");
        Assert.assertEquals(0, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());
        properties.setProperty("cairo.sql.parallel.hash.join.tuple.ring.max.size", "1");
        Assert.assertEquals(1, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());
        properties.setProperty("cairo.sql.parallel.hash.join.tuple.ring.max.size", "9223372036854775807");
        Assert.assertEquals(Long.MAX_VALUE, newPropServerConfiguration(properties).getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());
        Map<String, String> env = new HashMap<>();
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_TUPLE_RING_MAX_SIZE", "2G");
        Assert.assertEquals(2 * Numbers.SIZE_1GB, newPropServerConfiguration(root, properties, env, new BuildInformationHolder())
                .getCairoConfiguration().getSqlParallelHashJoinTupleRingMaxSize());

        properties.setProperty("cairo.sql.parallel.hash.join.tuple.ring.max.size", "-1");
        assertConfigurationError(properties, "invalid configuration value [key=cairo.sql.parallel.hash.join.tuple.ring.max.size, value=-1]");
        properties.setProperty("cairo.sql.parallel.hash.join.tuple.ring.max.size", "-9223372036854775807");
        assertConfigurationError(properties, "invalid configuration value [key=cairo.sql.parallel.hash.join.tuple.ring.max.size, value=-9223372036854775807]");
        properties.setProperty("cairo.sql.parallel.hash.join.tuple.ring.max.size", "big");
        assertConfigurationError(properties, "invalid configuration value [key=cairo.sql.parallel.hash.join.tuple.ring.max.size, value=big]");
        properties.setProperty("cairo.sql.parallel.hash.join.tuple.ring.max.size", "64X");
        assertConfigurationError(properties, "invalid configuration value [key=cairo.sql.parallel.hash.join.tuple.ring.max.size, value=64X]");
        properties.setProperty("cairo.sql.parallel.hash.join.tuple.ring.max.size", "");
        assertConfigurationError(properties, "invalid configuration value [key=cairo.sql.parallel.hash.join.tuple.ring.max.size, value=]");
        properties.clear();
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_TUPLE_RING_MAX_SIZE", "-5");
        try {
            newPropServerConfiguration(root, properties, env, new BuildInformationHolder());
            Assert.fail("expected ServerConfigurationException");
        } catch (ServerConfigurationException e) {
            TestUtils.assertEquals("invalid configuration value [key=cairo.sql.parallel.hash.join.tuple.ring.max.size, value=-5]", e.getMessage());
        }
    }

    @Test
    public void testParallelHashJoinGroupByPropertyAndEnvironment() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.enabled", "false");
        Assert.assertFalse(newPropServerConfiguration(properties).getCairoConfiguration().isSqlParallelHashJoinGroupByEnabled());
        Map<String, String> env = new HashMap<>();
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_ENABLED", "true");
        Assert.assertTrue(newPropServerConfiguration(root, properties, env, new BuildInformationHolder())
                .getCairoConfiguration().isSqlParallelHashJoinGroupByEnabled());
        properties.clear();
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_ENABLED", "false");
        Assert.assertFalse(newPropServerConfiguration(root, properties, env, new BuildInformationHolder())
                .getCairoConfiguration().isSqlParallelHashJoinGroupByEnabled());
    }

    @Test
    public void testParallelHashJoinGroupByBuild() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.build.parallel.min.rows", "250000");
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.build.rows.per.partition", "4096");
        CairoConfiguration configuration = newPropServerConfiguration(properties).getCairoConfiguration();
        Assert.assertEquals(250_000, configuration.getSqlParallelHashJoinGroupByBuildParallelMinRows());
        Assert.assertEquals(4096, configuration.getSqlParallelHashJoinGroupByBuildRowsPerPartition());
        Map<String, String> env = new HashMap<>();
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS", "0");
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION", "1");
        configuration = newPropServerConfiguration(root, properties, env, new BuildInformationHolder()).getCairoConfiguration();
        Assert.assertEquals(0, configuration.getSqlParallelHashJoinGroupByBuildParallelMinRows());
        Assert.assertEquals(1, configuration.getSqlParallelHashJoinGroupByBuildRowsPerPartition());
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.build.parallel.min.rows", "-1");
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS);
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.build.parallel.min.rows", "250000");
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.build.rows.per.partition", "0");
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION);
    }

    @Test
    public void testParallelHashJoinGroupByPayloadCopy() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.payload.copy.max.size", "8M");
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.payload.copy.min.probe.ratio", "1.5");
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.payload.copy.parallel.min.probe.ratio", "0.25");
        CairoConfiguration configuration = newPropServerConfiguration(properties).getCairoConfiguration();
        Assert.assertEquals(8 * Numbers.SIZE_1MB, configuration.getSqlParallelHashJoinGroupByPayloadCopyMaxSize());
        Assert.assertEquals(1.5, configuration.getSqlParallelHashJoinGroupByPayloadCopyMinProbeRatio(), 0.000001);
        Assert.assertEquals(0.25, configuration.getSqlParallelHashJoinGroupByPayloadCopyParallelMinProbeRatio(), 0.000001);
        Map<String, String> env = new HashMap<>();
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MAX_SIZE", "0");
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MIN_PROBE_RATIO", "0");
        env.put("QDB_CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_PARALLEL_MIN_PROBE_RATIO", "0");
        configuration = newPropServerConfiguration(root, properties, env, new BuildInformationHolder()).getCairoConfiguration();
        Assert.assertEquals(0, configuration.getSqlParallelHashJoinGroupByPayloadCopyMaxSize());
        Assert.assertEquals(0, configuration.getSqlParallelHashJoinGroupByPayloadCopyMinProbeRatio(), 0.000001);
        Assert.assertEquals(0, configuration.getSqlParallelHashJoinGroupByPayloadCopyParallelMinProbeRatio(), 0.000001);
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.payload.copy.max.size", "-1");
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MAX_SIZE);
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.payload.copy.max.size", "8M");
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.payload.copy.min.probe.ratio", "-0.5");
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MIN_PROBE_RATIO);
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.payload.copy.min.probe.ratio", "1.5");
        properties.setProperty("cairo.sql.parallel.hash.join.groupby.payload.copy.parallel.min.probe.ratio", "NaN");
        assertInvalidConfiguration(properties, PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_PARALLEL_MIN_PROBE_RATIO);
    }

    @Test
    public void testQwpUdpCommitIntervalUsesOwnProperties() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.LINE_TCP_ENABLED.getPropertyPath(), "false");
        properties.setProperty(PropertyKey.LINE_HTTP_ENABLED.getPropertyPath(), "false");

        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(PropServerConfiguration.COMMIT_INTERVAL_DEFAULT, configuration.getQwpUdpReceiverConfiguration().getCommitInterval());

        properties.setProperty(PropertyKey.QWP_UDP_COMMIT_INTERVAL.getPropertyPath(), "2500");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(2500, configuration.getQwpUdpReceiverConfiguration().getCommitInterval());
    }

    @Test
    public void testQwpUdpMaxUncommittedDatagramsRejectsZero() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.QWP_UDP_MAX_UNCOMMITTED_DATAGRAMS.getPropertyPath(), "0");
        assertInvalidConfiguration(properties, PropertyKey.QWP_UDP_MAX_UNCOMMITTED_DATAGRAMS);
    }

    @Test
    public void testQwpUdpMaxUncommittedDatagramsUsesOwnProperty() throws Exception {
        Properties properties = new Properties();
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(1_048_576, configuration.getQwpUdpReceiverConfiguration().getMaxUncommittedDatagrams());

        properties.setProperty(PropertyKey.QWP_UDP_MAX_UNCOMMITTED_DATAGRAMS.getPropertyPath(), "123");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(123, configuration.getQwpUdpReceiverConfiguration().getMaxUncommittedDatagrams());
    }

    @Test
    public void testQwpUdpMsgBufferSizeRejectsValuesBelowHeaderSize() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.QWP_UDP_MSG_BUFFER_SIZE.getPropertyPath(), Integer.toString(QwpConstants.HEADER_SIZE - 1));
        assertInvalidConfiguration(properties, PropertyKey.QWP_UDP_MSG_BUFFER_SIZE);
    }

    @Test
    public void testQwpUdpMsgCountRejectsZero() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.QWP_UDP_MSG_COUNT.getPropertyPath(), "0");
        assertInvalidConfiguration(properties, PropertyKey.QWP_UDP_MSG_COUNT);
    }

    @Test
    public void testQwpUdpOwnThreadAffinityRejectsValuesBelowMinusOne() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.QWP_UDP_OWN_THREAD_AFFINITY.getPropertyPath(), "-2");
        assertInvalidConfiguration(properties, PropertyKey.QWP_UDP_OWN_THREAD_AFFINITY);
    }

    @Test
    public void testQwpUdpReceiveBufferSizeRejectsZero() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.QWP_UDP_RECEIVE_BUFFER_SIZE.getPropertyPath(), "0");
        assertInvalidConfiguration(properties, PropertyKey.QWP_UDP_RECEIVE_BUFFER_SIZE);
    }

    @Test
    public void testQwpUdpReceiveBufferSizeUsesSentinelMinusOne() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.QWP_UDP_RECEIVE_BUFFER_SIZE.getPropertyPath(), "-1");

        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(-1, configuration.getQwpUdpReceiverConfiguration().getReceiveBufferSize());
    }

    @Test
    public void testRepeatMigrationFromVersionDefault() throws Exception {
        // The default must never equal ColumnType.VERSION. When it does, EngineMigration
        // resets currentMigrationVersion to the table version (EngineMigration.java:110) and
        // never short-circuits, so every forward-compatible migration registered above VERSION
        // re-runs on every startup instead of once. -1 disables forced repeats by default.
        Properties properties = new Properties();
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(-1, configuration.getCairoConfiguration().getRepeatMigrationsFromVersion());
        Assert.assertNotEquals(ColumnType.VERSION, configuration.getCairoConfiguration().getRepeatMigrationsFromVersion());
    }

    @Test
    public void testSetAllFromFile() throws Exception {
        try (InputStream is = PropServerConfigurationTest.class.getResourceAsStream("/server.conf")) {
            Properties properties = new Properties();
            properties.load(is);

            PropServerConfiguration configuration = newPropServerConfiguration(properties);
            testSetAllFromFile(configuration.getCairoConfiguration());
            testSetAllFromFile(new CairoConfigurationWrapper(configuration.getCairoConfiguration()));

            Assert.assertEquals(1000, configuration.getHttpServerConfiguration().getAcceptLoopTimeout());
            Assert.assertEquals(64, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getConnectionPoolInitialCapacity());
            Assert.assertEquals(512, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getConnectionStringPoolCapacity());
            Assert.assertEquals(256, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getMultipartHeaderBufferSize());
            Assert.assertEquals(100_000, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getMultipartIdleSpinCount());
            Assert.assertEquals(2048, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getRequestHeaderBufferSize());
            Assert.assertEquals(6, configuration.getHttpServerConfiguration().getWorkerCount());
            Assert.assertArrayEquals(new int[]{1, 2, 3, 4, 5, 6}, configuration.getHttpServerConfiguration().getWorkerAffinity());
            Assert.assertTrue(configuration.getHttpServerConfiguration().haltOnError());
            Assert.assertEquals(6, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getJsonQueryConnectionLimit());
            Assert.assertEquals(2, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getIlpConnectionLimit());
            Assert.assertEquals(1_200_000_000L, configuration.getHttpServerConfiguration().getHttpContextConfiguration().getSessionTimeout());
            Assert.assertEquals(SecurityContext.AUTH_TYPE_NONE, configuration.getHttpServerConfiguration().getStaticContentProcessorConfiguration().getRequiredAuthType());
            Assert.assertFalse(configuration.getHttpServerConfiguration().isQueryCacheEnabled());
            Assert.assertTrue(configuration.getHttpServerConfiguration().isSettingsReadOnly());
            Assert.assertEquals(32, configuration.getHttpServerConfiguration().getConcurrentCacheConfiguration().getBlocks());
            Assert.assertEquals(16, configuration.getHttpServerConfiguration().getConcurrentCacheConfiguration().getRows());

            Assert.assertTrue(configuration.getHttpServerConfiguration().isPessimisticHealthCheckEnabled());
            Assert.assertEquals(SecurityContext.AUTH_TYPE_NONE, configuration.getHttpServerConfiguration().getRequiredAuthType());
            Assert.assertTrue(configuration.getHttpMinServerConfiguration().isPessimisticHealthCheckEnabled());
            Assert.assertEquals(SecurityContext.AUTH_TYPE_NONE, configuration.getHttpMinServerConfiguration().getRequiredAuthType());

            Assert.assertTrue(configuration.getHttpServerConfiguration().getHttpContextConfiguration().readOnlySecurityContext());
            Assert.assertEquals(50000, configuration.getHttpServerConfiguration().getJsonQueryProcessorConfiguration().getMaxQueryResponseRowLimit());

            Assert.assertEquals(100, configuration.getSharedWorkerPoolNetworkConfiguration().getYieldThreshold());
            Assert.assertEquals(90000, configuration.getSharedWorkerPoolNetworkConfiguration().getNapThreshold());
            Assert.assertEquals(100000, configuration.getSharedWorkerPoolNetworkConfiguration().getSleepThreshold());
            Assert.assertEquals(1000, configuration.getSharedWorkerPoolNetworkConfiguration().getSleepTimeout());

            Assert.assertEquals(101, configuration.getHttpServerConfiguration().getYieldThreshold());
            Assert.assertEquals(90001, configuration.getHttpServerConfiguration().getNapThreshold());
            Assert.assertEquals(100001, configuration.getHttpServerConfiguration().getSleepThreshold());
            Assert.assertEquals(1001, configuration.getHttpServerConfiguration().getSleepTimeout());

            Assert.assertEquals(102, configuration.getHttpMinServerConfiguration().getYieldThreshold());
            Assert.assertEquals(90002, configuration.getHttpMinServerConfiguration().getNapThreshold());
            Assert.assertEquals(100002, configuration.getHttpMinServerConfiguration().getSleepThreshold());
            Assert.assertEquals(1002, configuration.getHttpMinServerConfiguration().getSleepTimeout());
            Assert.assertEquals(4, configuration.getHttpMinServerConfiguration().getWorkerCount());
            Assert.assertEquals(750, configuration.getHttpMinServerConfiguration().getAcceptLoopTimeout());

            Assert.assertEquals(
                    new File(root, "public_ok").getAbsolutePath(),
                    configuration.getHttpServerConfiguration().getStaticContentProcessorConfiguration().getPublicDirectory()
            );

            Assert.assertEquals("Keep-Alive: timeout=10, max=50000" + Misc.EOL, configuration.getHttpServerConfiguration().getStaticContentProcessorConfiguration().getKeepAliveHeader());
            Assert.assertTrue(configuration.getHttpServerConfiguration().getHttpContextConfiguration().allowDeflateBeforeSend());

            Assert.assertEquals(63, configuration.getHttpServerConfiguration().getLimit());
            Assert.assertEquals(64, configuration.getHttpServerConfiguration().getEventCapacity());
            Assert.assertEquals(64, configuration.getHttpServerConfiguration().getIOQueueCapacity());
            Assert.assertEquals(7000000, configuration.getHttpServerConfiguration().getTimeout());
            Assert.assertEquals(1001, configuration.getHttpServerConfiguration().getQueueTimeout());
            Assert.assertEquals(64, configuration.getHttpServerConfiguration().getInterestQueueCapacity());
            Assert.assertEquals(IOOperation.READ, configuration.getHttpServerConfiguration().getInitialBias());
            Assert.assertEquals(63, configuration.getHttpServerConfiguration().getListenBacklog());
            Assert.assertEquals(4096, configuration.getHttpServerConfiguration().getSendBufferSize());
            Assert.assertEquals(4194304, configuration.getHttpServerConfiguration().getNetSendBufferSize());
            Assert.assertEquals(8192, configuration.getHttpServerConfiguration().getRecvBufferSize());
            Assert.assertEquals(8388608, configuration.getHttpServerConfiguration().getNetRecvBufferSize());
            Assert.assertEquals(168101918, configuration.getHttpServerConfiguration().getBindIPv4Address());
            Assert.assertEquals(9900, configuration.getHttpServerConfiguration().getBindPort());
            Assert.assertEquals(2_000, configuration.getHttpServerConfiguration().getJsonQueryProcessorConfiguration().getConnectionCheckFrequency());
            Assert.assertSame(FilesFacadeImpl.INSTANCE, configuration.getHttpServerConfiguration().getJsonQueryProcessorConfiguration().getFilesFacade());
            Assert.assertEquals("Keep-Alive: timeout=10, max=50000" + Misc.EOL, configuration.getHttpServerConfiguration().getJsonQueryProcessorConfiguration().getKeepAliveHeader());

            Assert.assertEquals(167903521, configuration.getLineUdpReceiverConfiguration().getBindIPv4Address());
            Assert.assertEquals(9915, configuration.getLineUdpReceiverConfiguration().getPort());
            Assert.assertEquals(-536805119, configuration.getLineUdpReceiverConfiguration().getGroupIPv4Address());
            Assert.assertEquals(100_000, configuration.getLineUdpReceiverConfiguration().getCommitRate());
            Assert.assertEquals(4 * 1024 * 1024, configuration.getLineUdpReceiverConfiguration().getMsgBufferSize());
            Assert.assertEquals(4000, configuration.getLineUdpReceiverConfiguration().getMsgCount());
            Assert.assertEquals(512, configuration.getLineUdpReceiverConfiguration().getReceiveBufferSize());
            Assert.assertEquals(PartitionBy.MONTH, configuration.getLineUdpReceiverConfiguration().getDefaultPartitionBy());
            Assert.assertFalse(configuration.getLineUdpReceiverConfiguration().isEnabled());
            Assert.assertEquals(2, configuration.getLineUdpReceiverConfiguration().ownThreadAffinity());
            Assert.assertTrue(configuration.getLineUdpReceiverConfiguration().ownThread());

            // influxdb line TCP protocol
            Assert.assertTrue(configuration.getLineTcpReceiverConfiguration().isEnabled());
            Assert.assertFalse(configuration.getLineTcpReceiverConfiguration().logMessageOnError());
            Assert.assertEquals(1500, configuration.getLineTcpReceiverConfiguration().getAcceptLoopTimeout());
            Assert.assertEquals(11, configuration.getLineTcpReceiverConfiguration().getLimit());
            Assert.assertEquals(167903521, configuration.getLineTcpReceiverConfiguration().getBindIPv4Address());
            Assert.assertEquals(9916, configuration.getLineTcpReceiverConfiguration().getBindPort());
            Assert.assertEquals(64, configuration.getLineTcpReceiverConfiguration().getEventCapacity());
            Assert.assertEquals(64, configuration.getLineTcpReceiverConfiguration().getIOQueueCapacity());
            Assert.assertEquals(400_000, configuration.getLineTcpReceiverConfiguration().getTimeout());
            Assert.assertEquals(1_002, configuration.getLineTcpReceiverConfiguration().getQueueTimeout());
            Assert.assertEquals(64, configuration.getLineTcpReceiverConfiguration().getInterestQueueCapacity());
            Assert.assertEquals(11, configuration.getLineTcpReceiverConfiguration().getListenBacklog());
            Assert.assertEquals(32, configuration.getLineTcpReceiverConfiguration().getConnectionPoolInitialCapacity());
            Assert.assertEquals(CommonUtils.TIMESTAMP_UNIT_MICROS, configuration.getLineTcpReceiverConfiguration().getTimestampUnit());
            Assert.assertEquals(2049, configuration.getLineTcpReceiverConfiguration().getRecvBufferSize());
            Assert.assertEquals(32768, configuration.getLineTcpReceiverConfiguration().getNetRecvBufferSize());
            Assert.assertEquals(128, configuration.getLineTcpReceiverConfiguration().getMaxMeasurementSize());
            Assert.assertEquals(256, configuration.getLineTcpReceiverConfiguration().getWriterQueueCapacity());
            Assert.assertEquals(2, configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().getWorkerCount());
            Assert.assertArrayEquals(new int[]{1, 2}, configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().getWorkerAffinity());
            Assert.assertEquals(20, configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().getYieldThreshold());
            Assert.assertEquals(9_002, configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().getNapThreshold());
            Assert.assertEquals(10_002, configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().getSleepThreshold());
            Assert.assertTrue(configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().haltOnError());
            Assert.assertEquals(3, configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration().getWorkerCount());
            Assert.assertArrayEquals(new int[]{3, 4, 5}, configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration().getWorkerAffinity());
            Assert.assertEquals(30, configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration().getYieldThreshold());
            Assert.assertEquals(9_003, configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration().getNapThreshold());
            Assert.assertEquals(10_003, configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration().getSleepThreshold());
            Assert.assertTrue(configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration().haltOnError());
            Assert.assertEquals(1000, configuration.getLineTcpReceiverConfiguration().getMaintenanceInterval());
            Assert.assertEquals(PartitionBy.MONTH, configuration.getLineTcpReceiverConfiguration().getDefaultPartitionBy());
            Assert.assertEquals(5_000, configuration.getLineTcpReceiverConfiguration().getWriterIdleTimeout());
            Assert.assertEquals(ColumnType.FLOAT, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForFloat());
            Assert.assertEquals(ColumnType.INT, configuration.getLineTcpReceiverConfiguration().getDefaultColumnTypeForInteger());
            Assert.assertFalse(configuration.getLineTcpReceiverConfiguration().getDisconnectOnError());

            Assert.assertFalse(configuration.getHttpServerConfiguration().getLineHttpProcessorConfiguration().logMessageOnError());

            Assert.assertFalse(configuration.getHttpServerConfiguration().getHttpContextConfiguration().getServerKeepAlive());
            Assert.assertEquals("HTTP/1.0 ", configuration.getHttpServerConfiguration().getHttpContextConfiguration().getHttpVersion());
            Assert.assertEquals(32, configuration.getCairoConfiguration().getQueryCacheEventQueueCapacity());
            Assert.assertEquals(1.5, configuration.getHttpServerConfiguration().getWaitProcessorConfiguration().getExponentialWaitMultiplier(), 0.00001);

            Assert.assertTrue(configuration.getMetricsConfiguration().isEnabled());
            Assert.assertTrue(configuration.getMetrics().isScrapeEnabled());

            Assert.assertFalse(configuration.getCairoConfiguration().isMatViewEnabled());
            Assert.assertFalse(configuration.getCairoConfiguration().isMatViewRowExpiryCleanupEnabled());
            Assert.assertEquals(1000, configuration.getCairoConfiguration().getMatViewRowExpiryCleanupMaxCachedPartitions());
            Assert.assertEquals(0.25, configuration.getCairoConfiguration().getMatViewRowExpiryCleanupMinExpiredFraction(), 0.000001);
            Assert.assertEquals(100, configuration.getCairoConfiguration().getMatViewMaxRefreshRetries());
            Assert.assertEquals(1000, configuration.getCairoConfiguration().getMatViewInsertAsSelectBatchSize());
            Assert.assertEquals(10000, configuration.getCairoConfiguration().getMatViewRowsPerQueryEstimate());
            Assert.assertFalse(configuration.getCairoConfiguration().isMatViewParallelSqlEnabled());
            Assert.assertTrue(configuration.getCairoConfiguration().isMatViewCoveringIndexEnabled());
            Assert.assertEquals(10, configuration.getCairoConfiguration().getMatViewMaxRefreshIntervals());
            Assert.assertEquals(4200, configuration.getCairoConfiguration().getMatViewRefreshIntervalsUpdatePeriod());
            Assert.assertEquals(1_000_000, configuration.getCairoConfiguration().getMatViewMaxRefreshStepUs());

            // PG wire
            Assert.assertEquals(9, configuration.getPGWireConfiguration().getBinParamCountCapacity());
            Assert.assertFalse(configuration.getPGWireConfiguration().isSelectCacheEnabled());
            Assert.assertEquals(1, configuration.getPGWireConfiguration().getConcurrentCacheConfiguration().getBlocks());
            Assert.assertEquals(2, configuration.getPGWireConfiguration().getConcurrentCacheConfiguration().getRows());
            Assert.assertFalse(configuration.getPGWireConfiguration().isInsertCacheEnabled());
            Assert.assertEquals(128, configuration.getPGWireConfiguration().getInsertCacheBlockCount());
            Assert.assertEquals(256, configuration.getPGWireConfiguration().getInsertCacheRowCount());
            Assert.assertTrue(configuration.getPGWireConfiguration().readOnlySecurityContext());
            Assert.assertEquals("my_quest", configuration.getPGWireConfiguration().getDefaultPassword());
            Assert.assertEquals("my_admin", configuration.getPGWireConfiguration().getDefaultUsername());
            Assert.assertTrue(configuration.getPGWireConfiguration().isReadOnlyUserEnabled());
            Assert.assertEquals("my_quest_ro", configuration.getPGWireConfiguration().getReadOnlyPassword());
            Assert.assertEquals("my_user", configuration.getPGWireConfiguration().getReadOnlyUsername());
            Assert.assertEquals(new DefaultPGConfiguration().getServerVersion(), configuration.getPGWireConfiguration().getServerVersion());
            Assert.assertEquals(10, configuration.getPGWireConfiguration().getNamedStatementLimit());
            Assert.assertEquals(250, configuration.getPGWireConfiguration().getAcceptLoopTimeout());

            Assert.assertEquals(255, configuration.getLineTcpReceiverConfiguration().getMaxFileNameLength());
            Assert.assertEquals(255, configuration.getLineUdpReceiverConfiguration().getMaxFileNameLength());

            Assert.assertFalse(configuration.getLineTcpReceiverConfiguration().getAutoCreateNewColumns());
            Assert.assertFalse(configuration.getLineUdpReceiverConfiguration().getAutoCreateNewColumns());
            Assert.assertFalse(configuration.getLineTcpReceiverConfiguration().getAutoCreateNewTables());
            Assert.assertFalse(configuration.getLineUdpReceiverConfiguration().getAutoCreateNewTables());

            Assert.assertTrue(configuration.getWalApplyPoolConfiguration().isEnabled());
            Assert.assertTrue(configuration.getWalApplyPoolConfiguration().haltOnError());
            Assert.assertEquals("wal-apply", configuration.getWalApplyPoolConfiguration().getPoolName());
            Assert.assertEquals(3, configuration.getWalApplyPoolConfiguration().getWorkerCount());
            Assert.assertArrayEquals(new int[]{1, 2, 3}, configuration.getWalApplyPoolConfiguration().getWorkerAffinity());
            Assert.assertEquals(55, configuration.getWalApplyPoolConfiguration().getSleepTimeout());
            Assert.assertEquals(23, configuration.getWalApplyPoolConfiguration().getNapThreshold());
            Assert.assertEquals(33, configuration.getWalApplyPoolConfiguration().getSleepThreshold());
            Assert.assertEquals(33033, configuration.getWalApplyPoolConfiguration().getYieldThreshold());
            Assert.assertFalse(configuration.getCairoConfiguration().isWalApplyParallelSqlEnabled());

            Assert.assertTrue(configuration.getMatViewRefreshPoolConfiguration().isEnabled());
            Assert.assertTrue(configuration.getMatViewRefreshPoolConfiguration().haltOnError());
            Assert.assertEquals("mat-view-refresh", configuration.getMatViewRefreshPoolConfiguration().getPoolName());
            Assert.assertEquals(3, configuration.getMatViewRefreshPoolConfiguration().getWorkerCount());
            Assert.assertArrayEquals(new int[]{1, 2, 3}, configuration.getMatViewRefreshPoolConfiguration().getWorkerAffinity());
            Assert.assertEquals(55, configuration.getMatViewRefreshPoolConfiguration().getSleepTimeout());
            Assert.assertEquals(23, configuration.getMatViewRefreshPoolConfiguration().getNapThreshold());
            Assert.assertEquals(33, configuration.getMatViewRefreshPoolConfiguration().getSleepThreshold());
            Assert.assertEquals(33033, configuration.getMatViewRefreshPoolConfiguration().getYieldThreshold());

            Assert.assertTrue(configuration.getExportPoolConfiguration().isEnabled());
            Assert.assertTrue(configuration.getExportPoolConfiguration().haltOnError());
            Assert.assertEquals("export", configuration.getExportPoolConfiguration().getPoolName());
            Assert.assertEquals(3, configuration.getExportPoolConfiguration().getWorkerCount());
            Assert.assertArrayEquals(new int[]{1, 2, 3}, configuration.getExportPoolConfiguration().getWorkerAffinity());
            Assert.assertEquals(55, configuration.getExportPoolConfiguration().getSleepTimeout());
            Assert.assertEquals(23, configuration.getExportPoolConfiguration().getNapThreshold());
            Assert.assertEquals(33, configuration.getExportPoolConfiguration().getSleepThreshold());
            Assert.assertEquals(33033, configuration.getExportPoolConfiguration().getYieldThreshold());

            Assert.assertEquals(32, configuration.getCairoConfiguration().getPreferencesStringPoolCapacity());
        }
    }

    @Test
    public void testSetAllInternalProperties() throws Exception {
        final BuildInformation buildInformation = new BuildInformationHolder("5.0.6", "0fff7d46fd13b4705770f1fb126dd9b889768643", "11.0.9.1", "QuestDB");
        final PropServerConfiguration configuration = newPropServerConfiguration(root, new Properties(), null, buildInformation);

        Assert.assertEquals("5.0.6", configuration.getCairoConfiguration().getBuildInformation().getSwVersion());
        Assert.assertEquals("11.0.9.1", configuration.getCairoConfiguration().getBuildInformation().getJdkVersion());
        Assert.assertEquals("0fff7d46fd13b4705770f1fb126dd9b889768643", configuration.getCairoConfiguration().getBuildInformation().getCommitHash());
    }

    @Test
    public void testSetAllNetFromFile() throws Exception {
        try (InputStream is = PropServerConfigurationTest.class.getResourceAsStream("/server-net.conf")) {
            Properties properties = new Properties();
            properties.load(is);

            PropServerConfiguration configuration = newPropServerConfiguration(properties);

            Assert.assertEquals(9020, configuration.getHttpServerConfiguration().getBindPort());
            Assert.assertEquals(63, configuration.getHttpServerConfiguration().getLimit());
            Assert.assertEquals(7000000, configuration.getHttpServerConfiguration().getTimeout());
            Assert.assertEquals(1001, configuration.getHttpServerConfiguration().getQueueTimeout());
            Assert.assertEquals(4096, configuration.getHttpServerConfiguration().getSendBufferSize());
            Assert.assertEquals(4194304, configuration.getHttpServerConfiguration().getNetSendBufferSize());
            Assert.assertEquals(8192, configuration.getHttpServerConfiguration().getRecvBufferSize());
            Assert.assertEquals(8388608, configuration.getHttpServerConfiguration().getNetRecvBufferSize());
            Assert.assertTrue(configuration.getHttpServerConfiguration().getHint());

            Assert.assertEquals(9120, configuration.getHttpMinServerConfiguration().getBindPort());
            Assert.assertEquals(8, configuration.getHttpMinServerConfiguration().getLimit());
            Assert.assertEquals(7000000, configuration.getHttpMinServerConfiguration().getTimeout());
            Assert.assertEquals(1001, configuration.getHttpMinServerConfiguration().getQueueTimeout());
            Assert.assertEquals(32768, configuration.getHttpMinServerConfiguration().getSendBufferSize());
            Assert.assertEquals(33554432, configuration.getHttpMinServerConfiguration().getNetSendBufferSize());
            Assert.assertEquals(16384, configuration.getHttpMinServerConfiguration().getRecvBufferSize());
            Assert.assertEquals(16777216, configuration.getHttpMinServerConfiguration().getNetRecvBufferSize());
            Assert.assertTrue(configuration.getHttpMinServerConfiguration().getHint());

            // ILP/TCP
            Assert.assertEquals(11, configuration.getLineTcpReceiverConfiguration().getLimit());
            Assert.assertEquals(400_000, configuration.getLineTcpReceiverConfiguration().getTimeout());
            Assert.assertEquals(1_002, configuration.getLineTcpReceiverConfiguration().getQueueTimeout());
            Assert.assertEquals(32768, configuration.getLineTcpReceiverConfiguration().getRecvBufferSize());
            Assert.assertEquals(32768, configuration.getLineTcpReceiverConfiguration().getNetRecvBufferSize());
            Assert.assertTrue(configuration.getLineTcpReceiverConfiguration().getHint());

            // PGWire
            Assert.assertEquals(11, configuration.getPGWireConfiguration().getLimit());
            Assert.assertEquals(400000, configuration.getPGWireConfiguration().getTimeout());
            Assert.assertEquals(1002, configuration.getPGWireConfiguration().getQueueTimeout());
            Assert.assertEquals(1048576, configuration.getPGWireConfiguration().getRecvBufferSize());
            Assert.assertEquals(32768, configuration.getPGWireConfiguration().getNetRecvBufferSize());
            Assert.assertEquals(1048576, configuration.getPGWireConfiguration().getSendBufferSize());
            Assert.assertEquals(32800, configuration.getPGWireConfiguration().getNetSendBufferSize());
            Assert.assertTrue(configuration.getPGWireConfiguration().getHint());
        }
    }

    @Test
    public void testSetZeroKeepAlive() throws Exception {
        try (InputStream is = PropServerConfigurationTest.class.getResourceAsStream("/server-keep-alive.conf")) {
            Properties properties = new Properties();
            properties.load(is);

            PropServerConfiguration configuration = newPropServerConfiguration(properties);
            Assert.assertNull(configuration.getHttpServerConfiguration().getStaticContentProcessorConfiguration().getKeepAliveHeader());
        }
    }

    @Test
    public void testSampleByFillSortStrategy() throws Exception {
        // Absent property falls back to the default (separate code path
        // from the empty-string fallback below).
        {
            PropServerConfiguration cfg = newPropServerConfiguration(new Properties());
            Assert.assertEquals(SampleBySortStrategy.LIGHT_ENCODED,
                    cfg.getCairoConfiguration().getSampleByFillSortStrategy());
        }

        Properties properties = new Properties();

        // Empty value falls back to the LIGHT_ENCODED default.
        properties.setProperty("cairo.sql.sampleby.fill.sort.strategy", "");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(SampleBySortStrategy.LIGHT_ENCODED, configuration.getCairoConfiguration().getSampleByFillSortStrategy());

        properties.setProperty("cairo.sql.sampleby.fill.sort.strategy", "light_encoded");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(SampleBySortStrategy.LIGHT_ENCODED, configuration.getCairoConfiguration().getSampleByFillSortStrategy());

        properties.setProperty("cairo.sql.sampleby.fill.sort.strategy", "full_encoded");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(SampleBySortStrategy.FULL_ENCODED, configuration.getCairoConfiguration().getSampleByFillSortStrategy());

        properties.setProperty("cairo.sql.sampleby.fill.sort.strategy", "light_recordchain");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(SampleBySortStrategy.LIGHT_RECORDCHAIN, configuration.getCairoConfiguration().getSampleByFillSortStrategy());

        properties.setProperty("cairo.sql.sampleby.fill.sort.strategy", "full_recordchain");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(SampleBySortStrategy.FULL_RECORDCHAIN, configuration.getCairoConfiguration().getSampleByFillSortStrategy());

        // Case-insensitivity: the parser lowercases both operands via
        // Chars.equalsLowerCaseAscii, so user-facing config files can use
        // mixed-case values.
        properties.setProperty("cairo.sql.sampleby.fill.sort.strategy", "FULL_ENCODED");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(SampleBySortStrategy.FULL_ENCODED, configuration.getCairoConfiguration().getSampleByFillSortStrategy());

        properties.setProperty("cairo.sql.sampleby.fill.sort.strategy", "Light_RecordChain");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(SampleBySortStrategy.LIGHT_RECORDCHAIN, configuration.getCairoConfiguration().getSampleByFillSortStrategy());

        // Strict validation: any unknown value fails fast.
        properties.setProperty("cairo.sql.sampleby.fill.sort.strategy", "bogus");
        try {
            newPropServerConfiguration(properties);
            Assert.fail("Expected ServerConfigurationException for invalid strategy");
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "cairo.sql.sampleby.fill.sort.strategy");
            TestUtils.assertContains(e.getMessage(), "bogus");
        }
    }

    @Test
    public void testSqlJitMode() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.jit.mode", "");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(SqlJitMode.JIT_MODE_ENABLED, configuration.getCairoConfiguration().getSqlJitMode());

        properties.setProperty("cairo.sql.jit.mode", "on");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(SqlJitMode.JIT_MODE_ENABLED, configuration.getCairoConfiguration().getSqlJitMode());

        properties.setProperty("cairo.sql.jit.mode", "scalar");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(SqlJitMode.JIT_MODE_FORCE_SCALAR, configuration.getCairoConfiguration().getSqlJitMode());

        properties.setProperty("cairo.sql.jit.mode", "off");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(SqlJitMode.JIT_MODE_DISABLED, configuration.getCairoConfiguration().getSqlJitMode());

        properties.setProperty("cairo.sql.jit.mode", "foobar");
        configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(SqlJitMode.JIT_MODE_ENABLED, configuration.getCairoConfiguration().getSqlJitMode());
    }

    @Test
    public void testSqlLatestByJitEnabled() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("cairo.sql.latest.by.jit.enabled", "false");
        Assert.assertFalse(newPropServerConfiguration(properties).getCairoConfiguration().isSqlLatestByJitEnabled());
        properties.setProperty("cairo.sql.latest.by.jit.enabled", "true");
        Assert.assertTrue(newPropServerConfiguration(properties).getCairoConfiguration().isSqlLatestByJitEnabled());
    }

    @Test
    public void testValidAllowedVolumePaths0() throws Exception {
        File volumeA = temp.newFolder("volumeA");
        File volumeB = temp.newFolder("volumeB");
        File volumeC = temp.newFolder("volumeC");
        try {
            String aliasA = "volumeA";
            String aliasB = "volumeB";
            String aliasC = "volumeC";
            String volumeAPath = volumeA.getAbsolutePath();
            String volumeBPath = volumeB.getAbsolutePath();
            String volumeCPath = volumeC.getAbsolutePath();
            Properties properties = new Properties();
            properties.setProperty(PropertyKey.CAIRO_VOLUMES.getPropertyPath(), "");
            Assert.assertNull(validate(properties));
            for (int i = 0; i < 20; i++) {
                sink.clear();
                loadVolumePath(aliasA, volumeAPath);
                sink.put(',');
                loadVolumePath(aliasB, volumeBPath);
                sink.put(',');
                loadVolumePath(aliasC, volumeCPath);
                properties.setProperty(PropertyKey.CAIRO_VOLUMES.getPropertyPath(), sink.toString());
                CairoConfiguration cairoConfig = newPropServerConfiguration(properties).getCairoConfiguration();

                Assert.assertNotNull(cairoConfig.getVolumeDefinitions().resolveAlias(aliasA));
                Assert.assertNotNull(cairoConfig.getVolumeDefinitions().resolveAlias(aliasB));
                Assert.assertNotNull(cairoConfig.getVolumeDefinitions().resolveAlias(aliasC));
                Assert.assertNull(cairoConfig.getVolumeDefinitions().resolveAlias("banana"));
            }
        } finally {
            Assert.assertTrue(volumeA.delete());
            Assert.assertTrue(volumeB.delete());
            Assert.assertTrue(volumeC.delete());
        }
    }

    @Test
    public void testValidAllowedVolumePaths1() throws Exception {
        String p = "   ";
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_VOLUMES.getPropertyPath(), p);
        CairoConfiguration cairoConfig = newPropServerConfiguration(properties).getCairoConfiguration();
        Assert.assertNull(cairoConfig.getVolumeDefinitions().resolveAlias("banana"));
    }

    @Test
    public void testValidConfiguration() {
        Properties properties = new Properties();
        properties.setProperty("http.net.connection.rcvbuf", "10000");
        PropServerConfiguration.ValidationResult result = validate(properties);
        Assert.assertNull(result);
    }

    @Test
    public void testValidationIsOffByDefault() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("this.will.not.throw", "Test");
        properties.setProperty("this.will.also.not", "throw");
        newPropServerConfiguration(properties);
    }

    @Test
    public void testViewCompileBusyRetryTimeoutAcceptsZeroAndLongMax() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_VIEW_COMPILE_BUSY_RETRY_TIMEOUT.getPropertyPath(), "0");
        Assert.assertEquals(0, newPropServerConfiguration(properties).getCairoConfiguration().getViewCompileBusyRetryTimeout());
        properties.setProperty(PropertyKey.CAIRO_VIEW_COMPILE_BUSY_RETRY_TIMEOUT.getPropertyPath(), "9_223_372_036_854_775_807");
        Assert.assertEquals(Long.MAX_VALUE, newPropServerConfiguration(properties).getCairoConfiguration().getViewCompileBusyRetryTimeout());
    }

    @Test
    public void testViewCompileBusyRetryTimeoutRejectsInvalidValues() throws Exception {
        final String key = PropertyKey.CAIRO_VIEW_COMPILE_BUSY_RETRY_TIMEOUT.getPropertyPath();
        final String[][] valuesAndErrors = {
                // a negative delay, in milliseconds or with a unit
                {"-1", key + " must not be negative"},
                {"-1s", key + " must not be negative"},
                // one past the largest value, and a value that does not parse
                {"9223372036854775808", "invalid configuration value [key=" + key + ", value=9223372036854775808]"},
                {"1.5s", "invalid configuration value [key=" + key + ", value=1.5s]"}
        };
        for (String[] valueAndError : valuesAndErrors) {
            final Properties properties = new Properties();
            properties.setProperty(key, valueAndError[0]);
            try {
                newPropServerConfiguration(properties);
                Assert.fail("expected ServerConfigurationException for " + valueAndError[0]);
            } catch (ServerConfigurationException e) {
                TestUtils.assertEquals(valueAndError[1], e.getMessage());
            }
        }
    }

    @Test
    public void testWebConsolePathChangeUpdatesDefaultDependencies() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("http.context.web.console", "/new-path");
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        Assert.assertEquals(
                "[/new-path/warnings]",
                configuration.getHttpServerConfiguration().getContextPathWarnings().toString()
        );
        Assert.assertEquals(
                "[/new-path/exec,/new-path/api/v1/sql/execute]",
                configuration.getHttpServerConfiguration().getContextPathExec().toString()
        );
        Assert.assertEquals(
                "[/new-path/exp]",
                configuration.getHttpServerConfiguration().getContextPathExport().toString()
        );
        Assert.assertEquals(
                "[/new-path/imp]",
                configuration.getHttpServerConfiguration().getContextPathImport().toString()
        );

        Assert.assertEquals(
                "[/new-path/chk]",
                configuration.getHttpServerConfiguration().getContextPathTableStatus().toString()
        );

        Assert.assertEquals(
                "[/new-path/settings]",
                configuration.getHttpServerConfiguration().getContextPathSettings().toString()
        );

        // check the ILP did not move

        Assert.assertEquals(
                "[/write,/api/v2/write]",
                configuration.getHttpServerConfiguration().getContextPathILP().toString()
        );

        Assert.assertEquals(
                "[/ping]",
                configuration.getHttpServerConfiguration().getContextPathILPPing().toString()
        );
    }

    @Test
    public void testWebConsolePathChangeUpdatesDefaultDependenciesFuzz() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);

        final ObjList<FuzzItem> pathsThatCanBePinned = getFuzzItemObjList();

        String webConsolePath = rnd.nextString(64);
        Properties properties = new Properties();
        properties.setProperty("http.context.web.console", webConsolePath);
        int pinCount = rnd.nextInt(pathsThatCanBePinned.size() - 1) + 1; // at least one
        IntHashSet pinnedIndexes = new IntHashSet();
        for (int i = 0; i < pinCount; i++) {
            int index = rnd.nextPositiveInt() % pathsThatCanBePinned.size();
            FuzzItem item = pathsThatCanBePinned.getQuick(index);
            properties.setProperty(item.key, item.value);
            pinnedIndexes.add(index);
        }

        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        var expected = new ObjHashSet<>();

        for (int i = 0; i < pathsThatCanBePinned.size(); i++) {
            expected.clear();
            FuzzItem item = pathsThatCanBePinned.getQuick(i);
            if (pinnedIndexes.contains(i)) {
                expected.add(item.value);
            }

            for (int j = 0; j < item.webConsoleExpectedValue.size(); j++) {
                expected.add(webConsolePath + item.webConsoleExpectedValue.get(j));
            }
            Assert.assertEquals(
                    expected.toString(),
                    item.getter.apply(configuration.getHttpServerConfiguration()).toString()
            );
        }

        // check the ILP did not move
        Assert.assertEquals(
                HttpFullFatServerConfiguration.CONTEXT_PATH_ILP.toString(),
                configuration.getHttpServerConfiguration().getContextPathILP().toString()
        );

        Assert.assertEquals(
                "[/ping]",
                configuration.getHttpServerConfiguration().getContextPathILPPing().toString()
        );

        Utf8SequenceObjHashMap<Utf8Sequence> redirectMap = configuration.getHttpServerConfiguration().getStaticContentProcessorConfiguration().getRedirectMap();
        Assert.assertEquals(2, redirectMap.size());
        Assert.assertEquals(webConsolePath + "/index.html", redirectMap.get(new Utf8String(webConsolePath)).toString());
        Assert.assertEquals(webConsolePath + "/index.html", redirectMap.get(new Utf8String(webConsolePath + "/")).toString());
    }

    @Test
    public void testLineTcpRequiresWorkersForSharedPools() throws Exception {
        final Properties networkProperties = new Properties();
        networkProperties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_COUNT.getPropertyPath(), "0");
        assertInvalidConfiguration(networkProperties, PropertyKey.SHARED_NETWORK_WORKER_COUNT);
        networkProperties.setProperty(PropertyKey.LINE_TCP_IO_WORKER_COUNT.getPropertyPath(), "1");
        Assert.assertEquals(
                1,
                newPropServerConfiguration(networkProperties)
                        .getLineTcpReceiverConfiguration()
                        .getNetworkWorkerPoolConfiguration()
                        .getWorkerCount()
        );

        final Properties writeProperties = new Properties();
        writeProperties.setProperty(PropertyKey.SHARED_WRITE_WORKER_COUNT.getPropertyPath(), "0");
        assertInvalidConfiguration(writeProperties, PropertyKey.SHARED_WRITE_WORKER_COUNT);
        writeProperties.setProperty(PropertyKey.LINE_TCP_WRITER_WORKER_COUNT.getPropertyPath(), "1");
        Assert.assertEquals(
                1,
                newPropServerConfiguration(writeProperties)
                        .getLineTcpReceiverConfiguration()
                        .getWriterWorkerPoolConfiguration()
                        .getWorkerCount()
        );
    }

    @Test
    public void testLineTcpRequiresWorkersForSharedPoolsWithDedicatedHttpAndPg() throws Exception {
        final Properties networkProperties = new Properties();
        networkProperties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_COUNT.getPropertyPath(), "0");
        networkProperties.setProperty(PropertyKey.HTTP_WORKER_COUNT.getPropertyPath(), "4");
        networkProperties.setProperty(PropertyKey.PG_WORKER_COUNT.getPropertyPath(), "4");
        assertInvalidConfiguration(networkProperties, PropertyKey.SHARED_NETWORK_WORKER_COUNT);
        networkProperties.setProperty(PropertyKey.LINE_TCP_IO_WORKER_COUNT.getPropertyPath(), "2");
        Assert.assertEquals(
                2,
                newPropServerConfiguration(networkProperties)
                        .getLineTcpReceiverConfiguration()
                        .getNetworkWorkerPoolConfiguration()
                        .getWorkerCount()
        );

        final Properties writeProperties = new Properties();
        writeProperties.setProperty(PropertyKey.SHARED_WRITE_WORKER_COUNT.getPropertyPath(), "0");
        writeProperties.setProperty(PropertyKey.HTTP_WORKER_COUNT.getPropertyPath(), "4");
        writeProperties.setProperty(PropertyKey.PG_WORKER_COUNT.getPropertyPath(), "4");
        assertInvalidConfiguration(writeProperties, PropertyKey.SHARED_WRITE_WORKER_COUNT);
        writeProperties.setProperty(PropertyKey.LINE_TCP_WRITER_WORKER_COUNT.getPropertyPath(), "2");
        Assert.assertEquals(
                2,
                newPropServerConfiguration(writeProperties)
                        .getLineTcpReceiverConfiguration()
                        .getWriterWorkerPoolConfiguration()
                        .getWorkerCount()
        );
    }

    @Test
    public void testLineTcpWorkerCheckSkippedWhenLineTcpCannotRun() throws Exception {
        final Properties disabled = new Properties();
        disabled.setProperty(PropertyKey.SHARED_NETWORK_WORKER_COUNT.getPropertyPath(), "0");
        disabled.setProperty(PropertyKey.SHARED_WRITE_WORKER_COUNT.getPropertyPath(), "0");
        disabled.setProperty(PropertyKey.LINE_TCP_ENABLED.getPropertyPath(), "false");
        Assert.assertFalse(newPropServerConfiguration(disabled).getLineTcpReceiverConfiguration().isEnabled());

        final Properties readOnly = new Properties();
        readOnly.setProperty(PropertyKey.SHARED_NETWORK_WORKER_COUNT.getPropertyPath(), "0");
        readOnly.setProperty(PropertyKey.SHARED_WRITE_WORKER_COUNT.getPropertyPath(), "0");
        readOnly.setProperty(PropertyKey.READ_ONLY_INSTANCE.getPropertyPath(), "true");
        Assert.assertTrue(newPropServerConfiguration(readOnly).getCairoConfiguration().isReadOnlyInstance());
    }

    @Test
    public void testMatViewRefreshWorkerCountZeroDisablesRefresh() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.MAT_VIEW_REFRESH_WORKER_COUNT.getPropertyPath(), "0");
        final PropServerConfiguration configuration = newPropServerConfiguration(properties);

        Assert.assertEquals(0, configuration.getMatViewRefreshPoolConfiguration().getWorkerCount());
        Assert.assertFalse(configuration.getMatViewRefreshPoolConfiguration().isEnabled());
    }

    @Test
    public void testWorkerPoolFiberCapacityDerivedDefaults() throws Exception {
        assertDerivedFiberDefaults(workerPoolConfiguration(1), 64, 16);
        assertDerivedFiberDefaults(workerPoolConfiguration(8), 64, 16);
        assertDerivedFiberDefaults(workerPoolConfiguration(9), 72, 18);
        assertDerivedFiberDefaults(workerPoolConfiguration(16), 128, 32);

        // Zero-valued properties must select the same derive branch through the prop configuration.
        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_LIVE.getPropertyPath(), "0");
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_RETAINED.getPropertyPath(), "0");
        properties.setProperty(PropertyKey.SHARED_QUERY_WORKER_FIBER_MAX_LIVE.getPropertyPath(), "0");
        properties.setProperty(PropertyKey.SHARED_QUERY_WORKER_FIBER_MAX_RETAINED.getPropertyPath(), "0");
        final PropServerConfiguration configuration = newPropServerConfiguration(properties);
        assertDerivedFiberDefaults(configuration.getSharedWorkerPoolNetworkConfiguration());
        assertDerivedFiberDefaults(configuration.getSharedWorkerPoolQueryConfiguration());
    }

    @Test
    public void testWorkerPoolFiberCapacityProperties() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_LIVE.getPropertyPath(), "37");
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_RETAINED.getPropertyPath(), "11");
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MOUNT_BUDGET.getPropertyPath(), "5");
        final PropServerConfiguration configuration = newPropServerConfiguration(properties);

        assertWorkerPoolFiberConfiguration(configuration.getSharedWorkerPoolNetworkConfiguration(), 37, 11, 5);
    }

    @Test
    public void testWorkerPoolFiberCapacityPropertiesAreIsolated() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty("http.worker.fiber.max.live", "101");
        properties.setProperty("http.worker.fiber.max.retained", "11");
        properties.setProperty("http.worker.fiber.mount.budget", "21");
        properties.setProperty("pg.worker.fiber.max.live", "102");
        properties.setProperty("pg.worker.fiber.max.retained", "12");
        properties.setProperty("pg.worker.fiber.mount.budget", "22");
        properties.setProperty("shared.network.worker.fiber.max.live", "103");
        properties.setProperty("shared.network.worker.fiber.max.retained", "13");
        properties.setProperty("shared.network.worker.fiber.mount.budget", "23");
        properties.setProperty("shared.query.worker.fiber.max.live", "104");
        properties.setProperty("shared.query.worker.fiber.max.retained", "14");
        properties.setProperty("shared.query.worker.fiber.mount.budget", "24");
        properties.setProperty("mat.view.refresh.worker.fiber.max.live", "106");
        properties.setProperty("mat.view.refresh.worker.fiber.max.retained", "16");
        properties.setProperty("mat.view.refresh.worker.fiber.mount.budget", "26");

        final PropServerConfiguration configuration = newPropServerConfiguration(properties);

        assertWorkerPoolFiberConfiguration(configuration.getHttpServerConfiguration(), 101, 11, 21);
        assertWorkerPoolFiberConfiguration(configuration.getPGWireConfiguration(), 102, 12, 22);
        assertWorkerPoolFiberConfiguration(configuration.getSharedWorkerPoolNetworkConfiguration(), 103, 13, 23);
        assertWorkerPoolFiberConfiguration(configuration.getSharedWorkerPoolQueryConfiguration(), 104, 14, 24);
        assertWorkerPoolFiberConfiguration(configuration.getMatViewRefreshPoolConfiguration(), 106, 16, 26);
    }

    @Test
    public void testWorkerPoolFiberGlobalPropertiesHaveNoFallback() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty("worker.fiber.max.live", "17");
        properties.setProperty("worker.fiber.max.retained", "7");
        properties.setProperty("worker.fiber.mount.budget", "3");

        Assert.assertTrue(PropertyKey.getByString("worker.fiber.max.live").isEmpty());
        Assert.assertTrue(PropertyKey.getByString("worker.fiber.max.retained").isEmpty());
        Assert.assertTrue(PropertyKey.getByString("worker.fiber.mount.budget").isEmpty());

        final PropServerConfiguration configuration = newPropServerConfiguration(properties);
        assertDerivedFiberDefaults(configuration.getHttpServerConfiguration());
        assertDerivedFiberDefaults(configuration.getPGWireConfiguration());
        assertDerivedFiberDefaults(configuration.getSharedWorkerPoolNetworkConfiguration());
        assertDerivedFiberDefaults(configuration.getSharedWorkerPoolQueryConfiguration());
        assertDerivedFiberDefaults(configuration.getSharedWorkerPoolWriteConfiguration());
        assertDerivedFiberDefaults(configuration.getMatViewRefreshPoolConfiguration());
    }

    @Test
    public void testWorkerPoolFiberHttpMinPropertyIsRemoved() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty("http.min.worker.fiber.enabled", "true");

        Assert.assertTrue(PropertyKey.getByString("http.min.worker.fiber.enabled").isEmpty());
        final WorkerPoolConfiguration configuration = newPropServerConfiguration(properties).getHttpMinServerConfiguration();
        Assert.assertEquals(
                WorkerPoolMode.LEGACY,
                configuration.getWorkerPoolMode()
        );
        try (WorkerPool workerPool = new WorkerPool(configuration)) {
            Assert.assertFalse(workerPool.isFiberHost());
            Assert.assertThrows(IllegalStateException.class, workerPool::getFiberRuntime);
        }
    }

    @Test
    public void testWorkerPoolFiberCapacityValidation() throws Exception {
        assertFiberPropertyRejected(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_LIVE, "-1");
        assertFiberPropertyRejected(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_LIVE, "1_073_741_825");
        assertFiberPropertyRejected(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_RETAINED, "-1");
        assertFiberPropertyRejected(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_RETAINED, "1_073_741_825");
        assertFiberPropertyRejected(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MOUNT_BUDGET, "0");
        assertFiberPropertyRejected(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MOUNT_BUDGET, "1_073_741_825");

        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_LIVE.getPropertyPath(), "4");
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_RETAINED.getPropertyPath(), "5");
        assertWorkerPoolFiberConfiguration(
                newPropServerConfiguration(properties).getSharedWorkerPoolNetworkConfiguration(),
                4,
                4,
                64
        );
    }

    @Test
    public void testWorkerPoolFiberModeDefaults() throws Exception {
        final PropServerConfiguration configuration = newPropServerConfiguration(new Properties());

        Assert.assertEquals(WorkerPoolMode.LEGACY, configuration.getExportPoolConfiguration().getWorkerPoolMode());
        Assert.assertEquals(WorkerPoolMode.LEGACY, configuration.getHttpMinServerConfiguration().getWorkerPoolMode());
        Assert.assertEquals(WorkerPoolMode.FIBER_HOST, configuration.getHttpServerConfiguration().getWorkerPoolMode());
        Assert.assertEquals(
                WorkerPoolMode.LEGACY,
                configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration().getWorkerPoolMode()
        );
        Assert.assertEquals(
                WorkerPoolMode.LEGACY,
                configuration.getLineTcpReceiverConfiguration().getWriterWorkerPoolConfiguration().getWorkerPoolMode()
        );
        Assert.assertEquals(WorkerPoolMode.FIBER_HOST, configuration.getMatViewRefreshPoolConfiguration().getWorkerPoolMode());
        Assert.assertEquals(WorkerPoolMode.FIBER_HOST, configuration.getPGWireConfiguration().getWorkerPoolMode());
        Assert.assertEquals(WorkerPoolMode.FIBER_HOST, configuration.getSharedWorkerPoolNetworkConfiguration().getWorkerPoolMode());
        Assert.assertEquals(WorkerPoolMode.FIBER_HOST, configuration.getSharedWorkerPoolQueryConfiguration().getWorkerPoolMode());
        Assert.assertEquals(WorkerPoolMode.LEGACY, configuration.getSharedWorkerPoolWriteConfiguration().getWorkerPoolMode());
        Assert.assertEquals(WorkerPoolMode.LEGACY, configuration.getViewCompilerPoolConfiguration().getWorkerPoolMode());
        Assert.assertEquals(WorkerPoolMode.LEGACY, configuration.getWalApplyPoolConfiguration().getWorkerPoolMode());
    }

    @Test
    public void testWorkerPoolFiberModeProperties() throws Exception {
        assertWorkerPoolModeProperty(
                PropertyKey.HTTP_WORKER_FIBER_ENABLED,
                PropServerConfiguration::getHttpServerConfiguration
        );
        assertWorkerPoolModeProperty(
                PropertyKey.SHARED_NETWORK_WORKER_FIBER_ENABLED,
                PropServerConfiguration::getSharedWorkerPoolNetworkConfiguration
        );
        assertWorkerPoolModeProperty(
                PropertyKey.SHARED_QUERY_WORKER_FIBER_ENABLED,
                PropServerConfiguration::getSharedWorkerPoolQueryConfiguration
        );
        assertWorkerPoolModeProperty(
                PropertyKey.MAT_VIEW_REFRESH_WORKER_FIBER_ENABLED,
                PropServerConfiguration::getMatViewRefreshPoolConfiguration
        );
        assertWorkerPoolModeProperty(
                PropertyKey.PG_WORKER_FIBER_ENABLED,
                PropServerConfiguration::getPGWireConfiguration
        );
    }

    @Test
    public void testWorkerPoolFiberDerivedLiveClampsExplicitRetained() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_RETAINED.getPropertyPath(), "1_000_000");
        final PropServerConfiguration configuration = newPropServerConfiguration(properties);

        assertFiberRetainedClampedToLive(configuration.getSharedWorkerPoolNetworkConfiguration());
    }

    @Test
    public void testWorkerPoolFiberNoArgConfigurationsUseDefaultMountBudget() throws Exception {
        final PropServerConfiguration configuration = newPropServerConfiguration(new Properties());

        Assert.assertEquals(
                64,
                configuration.new PropHttpMinServerConfiguration().getFiberMountBudget()
        );
        Assert.assertEquals(
                64,
                configuration.new PropHttpServerConfiguration().getFiberMountBudget()
        );
    }

    @Test
    public void testWorkerPoolFiberRetainedCountClampedToDerivedLiveCount() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.SHARED_WORKER_COUNT.getPropertyPath(), "32");
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_RETAINED.getPropertyPath(), "300");
        final PropServerConfiguration configuration = newPropServerConfiguration(properties);

        // derived live limit is max(64, 8 * 32) = 256, so the explicit 300 is clamped
        Assert.assertEquals(256, configuration.getSharedWorkerPoolNetworkConfiguration().getFiberRetainedCount());
    }

    @Test
    public void testWritePoolStaysLegacy() throws Exception {
        final Properties properties = new Properties();
        Assert.assertEquals(
                WorkerPoolMode.LEGACY,
                newPropServerConfiguration(properties).getSharedWorkerPoolWriteConfiguration().getWorkerPoolMode()
        );

        properties.setProperty("shared.write.worker.fiber.enabled", "true");
        Assert.assertTrue(PropertyKey.getByString("shared.write.worker.fiber.enabled").isEmpty());
        Assert.assertEquals(
                WorkerPoolMode.LEGACY,
                newPropServerConfiguration(properties).getSharedWorkerPoolWriteConfiguration().getWorkerPoolMode()
        );
    }

    private static void assertDerivedFiberDefaults(WorkerPoolConfiguration configuration) {
        final int workerCount = configuration.getWorkerCount();
        assertDerivedFiberDefaults(
                configuration,
                Math.max(64, 8 * workerCount),
                Math.max(16, 2 * workerCount)
        );
    }

    private static void assertDerivedFiberDefaults(
            WorkerPoolConfiguration configuration,
            int expectedMaxLiveCount,
            int expectedRetainedCount
    ) {
        Assert.assertEquals(configuration.getPoolName(), expectedMaxLiveCount, configuration.getFiberMaxLiveCount());
        Assert.assertEquals(configuration.getPoolName(), expectedRetainedCount, configuration.getFiberRetainedCount());
        Assert.assertEquals(configuration.getPoolName(), 64, configuration.getFiberMountBudget());
    }

    // 4 shared query workers and every parallel SQL kind off.
    private static Properties parallelSqlKindsOff() {
        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.SHARED_QUERY_WORKER_COUNT.getPropertyPath(), "4");
        for (PropertyKey kind : new PropertyKey[]{
                PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED,
                PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED,
                PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_ENABLED,
                PropertyKey.CAIRO_SQL_PARALLEL_HORIZON_JOIN_ENABLED,
                PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED,
                PropertyKey.CAIRO_SQL_PARALLEL_TOP_K_ENABLED,
                PropertyKey.CAIRO_SQL_PARALLEL_WINDOW_JOIN_ENABLED,
        }) {
            properties.setProperty(kind.getPropertyPath(), "false");
        }
        return properties;
    }

    private static WorkerPoolConfiguration workerPoolConfiguration(int workerCount) {
        return new WorkerPoolConfiguration() {
            @Override
            public String getPoolName() {
                return "testing";
            }

            @Override
            public int getWorkerCount() {
                return workerCount;
            }
        };
    }

    private static void assertWorkerPoolFiberConfiguration(
            WorkerPoolConfiguration configuration,
            int maxLiveCount,
            int retainedCount,
            int mountBudget
    ) {
        Assert.assertEquals(configuration.getPoolName(), maxLiveCount, configuration.getFiberMaxLiveCount());
        Assert.assertEquals(configuration.getPoolName(), retainedCount, configuration.getFiberRetainedCount());
        Assert.assertEquals(configuration.getPoolName(), mountBudget, configuration.getFiberMountBudget());
    }

    private static @NotNull ObjList<FuzzItem> getFuzzItemObjList() {
        final ObjList<FuzzItem> pathsThatCanBePinned = new ObjList<>();
        pathsThatCanBePinned.add(
                new FuzzItem(
                        "http.context.import",
                        "/imp_new",
                        HttpFullFatServerConfiguration.CONTEXT_PATH_IMPORT,
                        HttpFullFatServerConfiguration::getContextPathImport
                )
        );
        pathsThatCanBePinned.add(
                new FuzzItem(
                        "http.context.export",
                        "/exp_new",
                        HttpFullFatServerConfiguration.CONTEXT_PATH_EXPORT,
                        HttpFullFatServerConfiguration::getContextPathExport)
        );
        pathsThatCanBePinned.add(
                new FuzzItem(
                        "http.context.settings",
                        "/settings_new",
                        HttpFullFatServerConfiguration.CONTEXT_PATH_SETTINGS,
                        HttpFullFatServerConfiguration::getContextPathSettings
                )
        );
        pathsThatCanBePinned.add(
                new FuzzItem(
                        "http.context.table.status",
                        "/chk_new",
                        HttpFullFatServerConfiguration.CONTEXT_PATH_TABLE_STATUS,
                        HttpFullFatServerConfiguration::getContextPathTableStatus
                )
        );
        pathsThatCanBePinned.add(
                new FuzzItem(
                        "http.context.warnings",
                        "/warnings_new",
                        HttpFullFatServerConfiguration.CONTEXT_PATH_WARNINGS,
                        HttpFullFatServerConfiguration::getContextPathWarnings
                )
        );
        pathsThatCanBePinned.add(
                new FuzzItem(
                        "http.context.execute",
                        "/exec_new",
                        HttpFullFatServerConfiguration.CONTEXT_PATH_EXEC,
                        HttpFullFatServerConfiguration::getContextPathExec
                )
        );
        return pathsThatCanBePinned;
    }

    /**
     * Reports whether the template declares {@code key} as a key, commented out or not.
     * Matches the whole text left of the first {@code =} so that a prose line naming a key
     * in passing - "the same shape as cairo.live.view.enabled=false" - does not pass for a
     * declaration, and so that one key does not answer for another that ends with its name.
     */
    private static boolean isKeyDocumentedIn(ObjList<String> lines, String key) {
        for (int i = 0, n = lines.size(); i < n; i++) {
            String line = lines.getQuick(i).trim();
            while (line.startsWith("#")) {
                line = line.substring(1).trim();
            }
            final int equalsIndex = line.indexOf('=');
            if (equalsIndex > 0 && key.equals(line.substring(0, equalsIndex).trim())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Reads the server.conf template off the classpath - the same resource
     * {@code Bootstrap.extractConfDir()} copies into a fresh root directory, so the guard
     * reads what an operator actually receives rather than a source path.
     */
    private static ObjList<String> readShippedServerConfLines() throws IOException {
        final ObjList<String> lines = new ObjList<>();
        try (InputStream is = PropServerConfigurationTest.class.getResourceAsStream("/io/questdb/site/conf/server.conf")) {
            Assert.assertNotNull("conf/server.conf is not on the test classpath", is);
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    lines.add(line);
                }
            }
        }
        return lines;
    }

    private void assertBrowserTlsTerminationEnabled(boolean expected, Properties properties, Map<String, String> env) throws Exception {
        final PropServerConfiguration configuration = newPropServerConfiguration(root, properties, env, new BuildInformationHolder());
        Assert.assertEquals(expected, configuration.getHttpServerConfiguration().isBrowserTlsTerminationEnabled());
        Assert.assertEquals(expected, configuration.getHttpMinServerConfiguration().isBrowserTlsTerminationEnabled());
    }

    private void assertInputWorkRootCantBeSetTo(Properties properties, String value) throws Exception {
        try {
            properties.setProperty(PropertyKey.CAIRO_SQL_COPY_ROOT.getPropertyPath(), value);
            properties.setProperty(PropertyKey.CAIRO_SQL_COPY_WORK_ROOT.getPropertyPath(), value);
            newPropServerConfiguration(properties);
            Assert.fail("Should fail for " + value);
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "cairo.sql.copy.work.root can't point to root, data, conf or snapshot dirs");
        }
    }

    private void assertConfigurationError(Properties properties, String expectedMessage) throws Exception {
        try {
            newPropServerConfiguration(properties);
            Assert.fail("expected ServerConfigurationException");
        } catch (ServerConfigurationException e) {
            TestUtils.assertEquals(expectedMessage, e.getMessage());
        }
    }

    private void assertInvalidConfiguration(Properties properties, PropertyKey key) throws Exception {
        try {
            newPropServerConfiguration(properties);
            Assert.fail("expected ServerConfigurationException");
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), key.getPropertyPath());
        }
    }

    private void assertPageSizeRejected(String key, String value) throws Exception {
        Properties properties = new Properties();
        properties.setProperty(key, value);
        try {
            newPropServerConfiguration(properties);
            Assert.fail("expected ServerConfigurationException for " + key + '=' + value);
        } catch (ServerConfigurationException expected) {
            TestUtils.assertContains(expected.getMessage(), key);
        }
    }

    private void assertFiberPropertyRejected(PropertyKey key, String value) throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(key.getPropertyPath(), value);
        try {
            newPropServerConfiguration(properties);
            Assert.fail("expected ServerConfigurationException for " + key.getPropertyPath() + '=' + value);
        } catch (ServerConfigurationException expected) {
            TestUtils.assertContains(expected.getMessage(), key.getPropertyPath());
        }
    }

    private void assertFiberRetainedClampedToLive(WorkerPoolConfiguration configuration) {
        Assert.assertEquals(configuration.getFiberMaxLiveCount(), configuration.getFiberRetainedCount());
    }

    private void assertTimestampTimezone(
            String expected,
            String timezone,
            String locale,
            String format,
            String timestamp
    ) throws Exception {
        sink.clear();
        Properties properties = new Properties();
        properties.setProperty("log.timestamp.timezone", timezone);
        properties.setProperty("log.timestamp.locale", locale);
        properties.setProperty("log.timestamp.format", format);
        long epoch = MicrosFormatUtils.parseTimestamp(timestamp);
        PropServerConfiguration configuration = newPropServerConfiguration(properties);
        DateFormat timestampFormat = configuration.getCairoConfiguration().getLogTimestampFormat();
        DateLocale timestampLocale = configuration.getCairoConfiguration().getLogTimestampTimezoneLocale();
        TimeZoneRules timestampTimezoneRules = configuration.getCairoConfiguration().getLogTimestampTimezoneRules();
        String timestampTimezone = configuration.getCairoConfiguration().getLogTimestampTimezone();
        timestampFormat.format(epoch + timestampTimezoneRules.getOffset(epoch), timestampLocale, timestampTimezone, sink);
        TestUtils.assertEquals(expected, sink);
    }

    private void assertWorkerPoolModeProperty(
            PropertyKey propertyKey,
            Function<PropServerConfiguration, WorkerPoolConfiguration> configurationGetter
    ) throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(propertyKey.getPropertyPath(), "false");
        Assert.assertEquals(
                propertyKey.getPropertyPath(),
                WorkerPoolMode.LEGACY,
                configurationGetter.apply(newPropServerConfiguration(properties)).getWorkerPoolMode()
        );

        properties.setProperty(propertyKey.getPropertyPath(), "true");
        Assert.assertEquals(
                propertyKey.getPropertyPath(),
                WorkerPoolMode.FIBER_HOST,
                configurationGetter.apply(newPropServerConfiguration(properties)).getWorkerPoolMode()
        );
    }

    private String getRelativePath(String path) {
        return path + File.separator + ".." + File.separator + new File(path).getName();
    }

    private void loadVolumePath(String alias, String volumePath) {
        randWhiteSpace();
        sink.put(alias);
        randWhiteSpace();
        sink.put("->");
        randWhiteSpace();
        sink.put(volumePath);
        randWhiteSpace();
    }

    private void randWhiteSpace() {
        for (int i = 0, n = Math.abs(rnd.nextInt()) % 4; i < n; i++) {
            sink.put(' ');
        }
    }

    private void testSetAllFromFile(CairoConfiguration configuration) {
        final FilesFacade ff = configuration.getFilesFacade();

        Assert.assertFalse(configuration.getCircuitBreakerConfiguration().isEnabled());
        Assert.assertEquals(500, configuration.getCircuitBreakerConfiguration().getCircuitBreakerThrottle());

        Assert.assertEquals(32, configuration.getTextConfiguration().getDateAdapterPoolCapacity());
        Assert.assertEquals(65536, configuration.getTextConfiguration().getJsonCacheLimit());
        Assert.assertEquals(8388608, configuration.getTextConfiguration().getJsonCacheSize());
        Assert.assertEquals(0.3d, configuration.getTextConfiguration().getMaxRequiredDelimiterStdDev(), 0.000000001);
        Assert.assertEquals(0.9d, configuration.getTextConfiguration().getMaxRequiredLineLengthStdDev(), 0.000000001);
        Assert.assertEquals(512, configuration.getTextConfiguration().getMetadataStringPoolCapacity());
        Assert.assertEquals(6144, configuration.getTextConfiguration().getRollBufferLimit());
        Assert.assertEquals(3072, configuration.getTextConfiguration().getRollBufferSize());
        Assert.assertEquals(400, configuration.getTextConfiguration().getTextAnalysisMaxLines());
        Assert.assertEquals(128, configuration.getTextConfiguration().getTextLexerStringPoolCapacity());
        Assert.assertEquals(512, configuration.getTextConfiguration().getTimestampAdapterPoolCapacity());
        Assert.assertEquals(8192, configuration.getTextConfiguration().getUtf8SinkSize());
        Assert.assertEquals(4194304, configuration.getSqlCopyBufferSize());
        Assert.assertEquals(64, configuration.getCopyPoolCapacity());
        Assert.assertEquals("test-id-42", configuration.getSnapshotInstanceId());
        Assert.assertFalse(configuration.isCheckpointRecoveryEnabled());

        Assert.assertEquals(CommitMode.ASYNC, configuration.getCommitMode());
        Assert.assertFalse(configuration.isCommitModeAdaptiveDowngrade());
        // Adaptive settings, checked here so the CairoConfigurationWrapper arm proves the wrapper delegates
        // them: every one of these is a default method on CairoConfiguration, so a missed delegation compiles.
        Assert.assertEquals(12345, configuration.getAdaptiveEpochIntervalMs());
        Assert.assertEquals(123456, configuration.getAdaptiveEpochMaxRows());
        Assert.assertEquals(7777, configuration.getAdaptiveCommitGroupWindowUs());
        Assert.assertFalse(configuration.isAdaptiveEpochFlushOnClose());
        Assert.assertFalse(configuration.isAdaptiveEpochColumnSyncBatched());
        Assert.assertEquals(12, configuration.getCreateAsSelectRetryCount());
        Assert.assertEquals(16, configuration.getViewLexerPoolCapacity());
        // 2s
        Assert.assertEquals(2_000, configuration.getViewCompileBusyRetryTimeout());
        Assert.assertFalse(configuration.isMatViewEnabled());
        Assert.assertTrue(configuration.getDefaultSymbolCacheFlag());
        Assert.assertEquals(512, configuration.getDefaultSymbolCapacity());
        Assert.assertEquals(10, configuration.getFileOperationRetryCount());
        Assert.assertEquals(20_000, configuration.getIdleCheckInterval());
        Assert.assertEquals(42, configuration.getInactiveReaderMaxOpenPartitions());
        Assert.assertEquals(600_000, configuration.getInactiveReaderTTL());
        Assert.assertEquals(67_108_864, configuration.getSymbolCacheMaxSize());
        Assert.assertEquals(400_000, configuration.getInactiveWriterTTL());
        Assert.assertEquals(1024, configuration.getIndexValueBlockSize());
        Assert.assertEquals(23, configuration.getMaxSwapFileCount());
        Assert.assertEquals(509, configuration.getMkDirMode());
        Assert.assertEquals(509, configuration.getDetachedMkDirMode());
        Assert.assertEquals(1000000, configuration.getParallelIndexThreshold());
        Assert.assertEquals(42, configuration.getReaderPoolMaxSegments());
        Assert.assertEquals(5_000_000, configuration.getSpinLockTimeout());
        Assert.assertEquals(2048, configuration.getSqlCharacterStoreCapacity());
        Assert.assertEquals(128, configuration.getSqlCharacterStoreSequencePoolCapacity());
        Assert.assertEquals(2048, configuration.getSqlColumnPoolCapacity());
        Assert.assertEquals(1024, configuration.getSqlExpressionPoolCapacity());
        Assert.assertEquals(0.3, configuration.getSqlFastMapLoadFactor(), 0.0000001);
        Assert.assertEquals(32, configuration.getSqlJoinContextPoolCapacity());
        Assert.assertEquals(1024, configuration.getSqlLexerPoolCapacity());
        Assert.assertEquals(16, configuration.getSqlSmallMapKeyCapacity());
        Assert.assertEquals(42 * 1024, configuration.getSqlSmallMapPageSize());
        Assert.assertEquals(1026, configuration.getSqlMapMaxPages());
        Assert.assertEquals(128, configuration.getSqlMapMaxResizes());
        Assert.assertEquals(8, configuration.getSqlUnorderedMapMaxEntrySize());
        Assert.assertEquals(256, configuration.getSqlModelPoolCapacity());
        Assert.assertEquals(42, configuration.getSqlMaxNegativeLimit());
        Assert.assertEquals(10 * 1024 * 1024, configuration.getSqlSortKeyPageSize());
        // New max.bytes key wins over the deprecated max.pages alias.
        Assert.assertEquals(123L * 1024 * 1024, configuration.getSqlSortKeyMaxBytes());
        Assert.assertEquals(3 * 1024 * 1024, configuration.getSqlSortLightValuePageSize());
        Assert.assertEquals(321L * 1024 * 1024, configuration.getSqlSortLightValueMaxBytes());
        Assert.assertEquals(8 * 1024 * 1024, configuration.getSqlHashJoinValuePageSize());
        Assert.assertEquals(1024, configuration.getSqlHashJoinValueMaxPages());
        Assert.assertEquals(65_536, configuration.getSqlHorizonJoinBwdScanAbsoluteThreshold());
        Assert.assertEquals(512, configuration.getSqlHorizonJoinBwdScanMinGap());
        Assert.assertEquals(4, configuration.getSqlHorizonJoinBwdScanSwitchFactor());
        Assert.assertEquals(5000, configuration.getSqlHorizonJoinMaxOffsets());
        Assert.assertEquals(10000, configuration.getSqlLatestByRowCount());
        Assert.assertEquals(2 * 1024 * 1024, configuration.getSqlHashJoinLightValuePageSize());
        Assert.assertEquals(1025, configuration.getSqlHashJoinLightValueMaxPages());
        Assert.assertEquals(42, configuration.getSqlAsOfJoinLookAhead());
        Assert.assertEquals(1000, configuration.getSqlAsOfJoinShortCircuitCacheCapacity());
        Assert.assertEquals(1000, configuration.getSqlAsOfJoinMapEvacuationThreshold());
        Assert.assertEquals(2000, configuration.getSqlJoinSymbolTranslationCacheCapacity());
        Assert.assertEquals(4 * 1024 * 1024, configuration.getSqlSortValuePageSize());
        Assert.assertEquals(678L * 1024 * 1024, configuration.getSqlSortValueMaxBytes());
        Assert.assertEquals(1000000, configuration.getWorkStealTimeoutNanos());
        Assert.assertFalse(configuration.isParallelIndexingEnabled());
        Assert.assertEquals(8 * 1024, configuration.getSqlJoinMetadataPageSize());
        Assert.assertEquals(10_000, configuration.getSqlJoinMetadataMaxResizes());
        Assert.assertEquals(16, configuration.getBindVariablePoolSize());
        Assert.assertEquals(128, configuration.getQueryRegistryPoolSize());
        Assert.assertEquals(128, configuration.getCountDistinctCapacity());
        Assert.assertEquals(0.3, configuration.getCountDistinctLoadFactor(), 0.000001);

        Assert.assertEquals(256, configuration.getWindowColumnPoolCapacity());
        Assert.assertEquals(256, configuration.getSqlWindowMaxRecursion());
        Assert.assertEquals(512 * 1024, configuration.getSqlWindowTreeKeyPageSize());
        Assert.assertEquals(456L * 1024 * 1024, configuration.getSqlWindowTreeKeyMaxBytes());
        Assert.assertEquals(1024 * 1024, configuration.getSqlWindowStorePageSize());
        Assert.assertEquals(1029, configuration.getSqlWindowStoreMaxPages());
        Assert.assertEquals(234L * 1024 * 1024, configuration.getSqlWindowCacheMaxBytes());
        Assert.assertEquals(524288, configuration.getSqlWindowRowIdPageSize());
        Assert.assertEquals(345L * 1024 * 1024, configuration.getSqlWindowRowIdMaxBytes());
        Assert.assertEquals(1024, configuration.getWithClauseModelPoolCapacity());
        Assert.assertEquals(512, configuration.getRenameTableModelPoolCapacity());
        Assert.assertEquals(128, configuration.getInsertModelPoolCapacity());
        Assert.assertEquals(32, configuration.getCompileViewModelPoolCapacity());
        Assert.assertEquals(256, configuration.getCreateTableColumnModelPoolCapacity());
        Assert.assertEquals(2001, configuration.getSampleByIndexSearchPageSize());
        Assert.assertFalse(configuration.getSampleByDefaultAlignmentCalendar());
        Assert.assertEquals(16, configuration.getWriterCommandQueueCapacity());
        Assert.assertEquals(4096, configuration.getWriterCommandQueueSlotSize());
        Assert.assertEquals(333000, configuration.getWriterAsyncCommandBusyWaitTimeout());
        Assert.assertEquals(7770001, configuration.getWriterAsyncCommandMaxTimeout());
        Assert.assertEquals(15, configuration.getWriterTickRowsCountMod());
        Assert.assertEquals(ff.allowMixedIO(root), configuration.isWriterMixedIOEnabled());
        Assert.assertEquals(CairoConfiguration.O_DIRECT | CairoConfiguration.O_SYNC, configuration.getWriterFileOpenOpts());
        Assert.assertFalse(configuration.isIOURingEnabled());

        Assert.assertEquals(100_000, configuration.getMaxUncommittedRows());
        Assert.assertEquals(42_000_000, configuration.getO3MinLag());
        Assert.assertEquals(420_000_000, configuration.getO3MaxLag());
        Assert.assertEquals(262144, configuration.getO3ColumnMemorySize());
        Assert.assertEquals(65536, configuration.getSystemO3ColumnMemorySize());

        Assert.assertEquals(256, configuration.getSqlDistinctTimestampKeyCapacity());
        Assert.assertEquals(0.4, configuration.getSqlDistinctTimestampLoadFactor(), 0.001);

        Assert.assertFalse(configuration.isSqlParallelFilterEnabled());
        Assert.assertEquals(0.1, configuration.getSqlParallelFilterPreTouchThreshold(), 0.000001);
        Assert.assertEquals(100, configuration.getSqlParallelFilterDispatchLimit());
        Assert.assertFalse(configuration.isSqlParallelTopKEnabled());
        Assert.assertFalse(configuration.isSqlParallelWindowJoinEnabled());
        Assert.assertFalse(configuration.isSqlParallelGroupByEnabled());
        Assert.assertFalse(configuration.isSqlParallelHashJoinEnabled());
        Assert.assertEquals(5_000, configuration.getSqlParallelHashJoinTaskOutputMaxRows());
        Assert.assertEquals(64 * Numbers.SIZE_1MB, configuration.getSqlParallelHashJoinTupleRingMaxSize());
        Assert.assertFalse(configuration.isSqlParallelReadParquetEnabled());
        Assert.assertEquals(128L * Numbers.SIZE_1MB, configuration.getSqlParquetCacheMemorySize());
        Assert.assertFalse(configuration.isSqlOrderBySortEnabled());
        Assert.assertEquals(32, configuration.getSqlParallelWorkStealingThreshold());
        Assert.assertEquals(100_000, configuration.getSqlParallelWorkStealingSpinTimeout());
        Assert.assertEquals(1000, configuration.getSqlPageFrameMaxRows());
        Assert.assertEquals(100, configuration.getSqlPageFrameMinRows());
        Assert.assertEquals(10, configuration.getSqlPageFrameRampStartRows());
        Assert.assertEquals(128, configuration.getPageFrameReduceShardCount());
        Assert.assertEquals(1024, configuration.getPageFrameReduceQueueCapacity());
        Assert.assertEquals(2048, configuration.getUnorderedPageFrameReduceQueueCapacity());
        Assert.assertEquals(4096, configuration.getVectorAggregateQueueCapacity());
        Assert.assertEquals(8, configuration.getPageFrameReduceRowIdListCapacity());
        Assert.assertEquals(4, configuration.getPageFrameReduceColumnListCapacity());
        Assert.assertEquals(512, configuration.getGroupByBatchSize());
        Assert.assertEquals(2048, configuration.getGroupByMergeShardQueueCapacity());
        Assert.assertEquals(100, configuration.getGroupByShardingThreshold());
        Assert.assertEquals(1000, configuration.getGroupByParallelTopKThreshold());
        Assert.assertEquals(8, configuration.getGroupByTopKQueueCapacity());
        Assert.assertFalse(configuration.isGroupByPresizeEnabled());
        Assert.assertEquals(100_000, configuration.getGroupByPresizeMaxCapacity());
        Assert.assertEquals(1024, configuration.getGroupByPresizeMaxHeapSize());
        Assert.assertEquals(4096, configuration.getGroupByAllocatorDefaultChunkSize());

        Assert.assertEquals(SqlJitMode.JIT_MODE_FORCE_SCALAR, configuration.getSqlJitMode());
        Assert.assertEquals(2048, configuration.getSqlJitIRMemoryPageSize());
        Assert.assertEquals(2, configuration.getSqlJitIRMemoryMaxPages());
        Assert.assertEquals(1024, configuration.getSqlJitBindVarsMemoryPageSize());
        Assert.assertEquals(1, configuration.getSqlJitBindVarsMemoryMaxPages());
        Assert.assertTrue(configuration.isSqlJitDebugEnabled());

        Assert.assertEquals(16384, configuration.getRndFunctionMemoryPageSize());
        Assert.assertEquals(32, configuration.getRndFunctionMemoryMaxPages());

        Assert.assertEquals(16, configuration.getPartitionPurgeListCapacity());

        Assert.assertTrue(configuration.getTelemetryConfiguration().getEnabled());
        Assert.assertEquals(512, configuration.getTelemetryConfiguration().getQueueCapacity());
        Assert.assertEquals(1000, configuration.getTelemetryConfiguration().getDbSizeEstimateTimeout());

        Assert.assertEquals(1048576, configuration.getDataAppendPageSize());
        Assert.assertEquals(131072, configuration.getSystemDataAppendPageSize());
        Assert.assertEquals(Files.PAGE_SIZE, configuration.getDataIndexKeyAppendPageSize());
        Assert.assertEquals(262144, configuration.getDataIndexValueAppendPageSize());
        Assert.assertEquals(131072, configuration.getMiscAppendPageSize());
        Assert.assertEquals(65536, configuration.getSymbolTableMinAllocationPageSize());

        Assert.assertEquals(512, configuration.getColumnPurgeQueueCapacity());
        Assert.assertEquals(5.0, configuration.getColumnPurgeRetryDelayMultiplier(), 0.00001);
        Assert.assertEquals(30000000, configuration.getColumnPurgeRetryDelayLimit());
        Assert.assertEquals(30000, configuration.getColumnPurgeRetryDelay());

        Assert.assertEquals(255, configuration.getMaxFileNameLength());
        Assert.assertEquals(".detached", configuration.getAttachPartitionSuffix());
        Assert.assertTrue(configuration.attachPartitionCopy());

        Assert.assertEquals(333, configuration.getWalPurgeInterval());
        Assert.assertEquals(13, configuration.getWalRecreateDistressedSequencerAttempts());
        Assert.assertEquals(333303, configuration.getInactiveWalWriterTTL());
        Assert.assertEquals(3330, configuration.getInactiveViewWalWriterTTL());
        Assert.assertEquals(128, configuration.getWalTxnNotificationQueueCapacity());
        Assert.assertTrue(configuration.isWalSupported());
        Assert.assertTrue(configuration.getWalEnabledDefault());
        Assert.assertFalse(configuration.isWalApplyEnabled());
        Assert.assertEquals(23, configuration.getWalApplyLookAheadTransactionCount());
        Assert.assertEquals(33, configuration.getWalApplyBlockMemoryPercent());
        Assert.assertEquals(2 * Numbers.SIZE_1GB, configuration.getWalApplyBlockSize());
        Assert.assertEquals(5_000_000, configuration.getWalApplyBlockMaxRows());
        Assert.assertFalse(configuration.isTableTypeConversionEnabled());
        Assert.assertEquals(Files.POSIX_MADV_RANDOM, configuration.getWalWriterMadviseMode());
        Assert.assertEquals(100, configuration.getWalWriterPoolMaxSegments());
        Assert.assertEquals(50, configuration.getViewWalWriterPoolMaxSegments());
        Assert.assertEquals(120, configuration.getO3LagCalculationWindowsSize());
        Assert.assertEquals(100, configuration.getWalSegmentRolloverRowCount());
        Assert.assertEquals(42.2d, configuration.getWalLagRowsMultiplier(), 0.00001);
        Assert.assertEquals(4242, configuration.getWalMaxLagTxnCount());
        Assert.assertEquals(262144, configuration.getWalDataAppendPageSize());
        Assert.assertEquals(524288, configuration.getSystemWalDataAppendPageSize());
        Assert.assertEquals(65536, configuration.getSymbolTableMinAllocationPageSize());

        Assert.assertEquals(1, configuration.getO3LastPartitionMaxSplits());
        final long TB = (long) Numbers.SIZE_1MB * Numbers.SIZE_1MB;
        Assert.assertEquals(TB, configuration.getPartitionO3SplitMinSize());

        Assert.assertEquals(10 * Numbers.SIZE_1MB, configuration.getWalMaxLagSize());
        Assert.assertEquals(50, configuration.getWalMaxSegmentFileDescriptorsCache());
    }

    @Test
    public void testSubsampleMaxRowsDefaultAndOverride() throws Exception {
        Properties properties = new Properties();
        Assert.assertEquals(100_000_000L, newPropServerConfiguration(properties).getCairoConfiguration().getSubsampleMaxRows());

        properties.setProperty(PropertyKey.CAIRO_SQL_SUBSAMPLE_MAX_ROWS.getPropertyPath(), "42");
        Assert.assertEquals(42L, newPropServerConfiguration(properties).getCairoConfiguration().getSubsampleMaxRows());
    }

    @Test
    public void testSubsampleMaxRowsRejectsAboveIntMax() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_SQL_SUBSAMPLE_MAX_ROWS.getPropertyPath(), "2147483648");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "must be between 1 and");
        }
    }

    @Test
    public void testSubsampleMaxRowsRejectsNegative() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_SQL_SUBSAMPLE_MAX_ROWS.getPropertyPath(), "-1");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "must be between 1 and");
        }
    }

    @Test
    public void testSubsampleMaxRowsRejectsZero() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(PropertyKey.CAIRO_SQL_SUBSAMPLE_MAX_ROWS.getPropertyPath(), "0");
        try {
            newPropServerConfiguration(properties);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), "must be between 1 and");
        }
    }

    @Test
    public void testTelemetrySendEndpointDefaultsWrapperAndParsing() throws Exception {
        final Properties props = new Properties();
        final PropServerConfiguration releaseConfig = newPropServerConfiguration(
                root,
                props,
                null,
                new BuildInformationHolder("10.3.1", "abc", "25", "QuestDB")
        );
        final TelemetryConfiguration releaseTelemetry = releaseConfig.getCairoConfiguration().getTelemetryConfiguration();
        Assert.assertEquals(TelemetryEndpoint.parse(TelemetryConfiguration.DEFAULT_SEND_ENDPOINT), releaseTelemetry.getSendEndpoint());

        // Wrap a stub with distinct non-default values so deleting any TelemetryConfigurationWrapper
        // forwarding override falls back to TelemetryConfiguration's interface default and fails.
        final TelemetryEndpoint customEndpoint = TelemetryEndpoint.parse("https://custom.example.com:8443/custom");
        final TelemetryConfiguration customStub = new TelemetryConfiguration() {
            @Override
            public long getDbSizeEstimateTimeout() {
                return 1_111L;
            }

            @Override
            public boolean getDisableCompletely() {
                return true;
            }

            @Override
            public boolean getEnabled() {
                return false;
            }

            @Override
            public int getQueueCapacity() {
                return 222;
            }

            @Override
            public int getSendConnectTimeoutMillis() {
                return 1_234;
            }

            @Override
            public long getSendConsoleWindowMicros() {
                return 2_345L;
            }

            @Override
            public TelemetryEndpoint getSendEndpoint() {
                return customEndpoint;
            }

            @Override
            public long getSendFirstDelayMaxMicros() {
                return 3_456L;
            }

            @Override
            public long getSendFirstDelayMinMicros() {
                return 4_567L;
            }

            @Override
            public long getSendHeartbeatIntervalMicros() {
                return 5_678L;
            }

            @Override
            public long getSendInitialBackoffMicros() {
                return 6_789L;
            }

            @Override
            public long getSendIntervalJitterMicros() {
                return 7_890L;
            }

            @Override
            public long getSendIntervalMicros() {
                return 8_901L;
            }

            @Override
            public long getSendMaxBackoffMicros() {
                return 9_012L;
            }

            @Override
            public int getSendMaxRequestBodyBytes() {
                return 10_123;
            }

            @Override
            public int getSendMaxResponseBodyBytes() {
                return 11_234;
            }

            @Override
            public long getSendQueryTimeoutMillis() {
                return 12_345L;
            }

            @Override
            public int getSendRequestTimeoutMillis() {
                return 13_456;
            }

            @Override
            public int getSendStopCheckIntervalMillis() {
                return 14_567;
            }

            @Override
            public int getSendTlsTimeoutMillis() {
                return 15_678;
            }

            @Override
            public long getThrottleIntervalMicros() {
                return 16_789L;
            }

            @Override
            public int getTtlWeeks() {
                return 17;
            }

            @Override
            public boolean hideTables() {
                return true;
            }
        };
        final TelemetryConfigurationWrapper wrapper = new TelemetryConfigurationWrapper(customStub);
        Assert.assertNotEquals(releaseTelemetry.getSendEndpoint(), wrapper.getSendEndpoint());
        Assert.assertEquals(customEndpoint, wrapper.getSendEndpoint());
        Assert.assertNotEquals(releaseTelemetry.getSendConnectTimeoutMillis(), wrapper.getSendConnectTimeoutMillis());
        Assert.assertEquals(1_234, wrapper.getSendConnectTimeoutMillis());
        Assert.assertNotEquals(releaseTelemetry.getSendConsoleWindowMicros(), wrapper.getSendConsoleWindowMicros());
        Assert.assertEquals(2_345L, wrapper.getSendConsoleWindowMicros());
        Assert.assertNotEquals(releaseTelemetry.getSendFirstDelayMaxMicros(), wrapper.getSendFirstDelayMaxMicros());
        Assert.assertEquals(3_456L, wrapper.getSendFirstDelayMaxMicros());
        Assert.assertNotEquals(releaseTelemetry.getSendFirstDelayMinMicros(), wrapper.getSendFirstDelayMinMicros());
        Assert.assertEquals(4_567L, wrapper.getSendFirstDelayMinMicros());
        Assert.assertNotEquals(releaseTelemetry.getSendHeartbeatIntervalMicros(), wrapper.getSendHeartbeatIntervalMicros());
        Assert.assertEquals(5_678L, wrapper.getSendHeartbeatIntervalMicros());
        Assert.assertNotEquals(releaseTelemetry.getSendInitialBackoffMicros(), wrapper.getSendInitialBackoffMicros());
        Assert.assertEquals(6_789L, wrapper.getSendInitialBackoffMicros());
        Assert.assertNotEquals(releaseTelemetry.getSendIntervalJitterMicros(), wrapper.getSendIntervalJitterMicros());
        Assert.assertEquals(7_890L, wrapper.getSendIntervalJitterMicros());
        Assert.assertNotEquals(releaseTelemetry.getSendIntervalMicros(), wrapper.getSendIntervalMicros());
        Assert.assertEquals(8_901L, wrapper.getSendIntervalMicros());
        Assert.assertNotEquals(releaseTelemetry.getSendMaxBackoffMicros(), wrapper.getSendMaxBackoffMicros());
        Assert.assertEquals(9_012L, wrapper.getSendMaxBackoffMicros());
        Assert.assertNotEquals(releaseTelemetry.getSendMaxRequestBodyBytes(), wrapper.getSendMaxRequestBodyBytes());
        Assert.assertEquals(10_123, wrapper.getSendMaxRequestBodyBytes());
        Assert.assertNotEquals(releaseTelemetry.getSendMaxResponseBodyBytes(), wrapper.getSendMaxResponseBodyBytes());
        Assert.assertEquals(11_234, wrapper.getSendMaxResponseBodyBytes());
        Assert.assertNotEquals(releaseTelemetry.getSendQueryTimeoutMillis(), wrapper.getSendQueryTimeoutMillis());
        Assert.assertEquals(12_345L, wrapper.getSendQueryTimeoutMillis());
        Assert.assertNotEquals(releaseTelemetry.getSendRequestTimeoutMillis(), wrapper.getSendRequestTimeoutMillis());
        Assert.assertEquals(13_456, wrapper.getSendRequestTimeoutMillis());
        Assert.assertNotEquals(releaseTelemetry.getSendStopCheckIntervalMillis(), wrapper.getSendStopCheckIntervalMillis());
        Assert.assertEquals(14_567, wrapper.getSendStopCheckIntervalMillis());
        Assert.assertNotEquals(releaseTelemetry.getSendTlsTimeoutMillis(), wrapper.getSendTlsTimeoutMillis());
        Assert.assertEquals(15_678, wrapper.getSendTlsTimeoutMillis());
        Assert.assertEquals(releaseTelemetry.getSendEndpoint(), new TelemetryConfigurationWrapper(releaseTelemetry).getSendEndpoint());

        final Properties emptyOverride = new Properties();
        emptyOverride.setProperty(PropertyKey.TELEMETRY_SEND_ENDPOINT.getPropertyPath(), "");
        final PropServerConfiguration disabledByEmpty = newPropServerConfiguration(
                root,
                emptyOverride,
                null,
                new BuildInformationHolder("10.3.1", "abc", "25", "QuestDB")
        );
        Assert.assertNull(disabledByEmpty.getCairoConfiguration().getTelemetryConfiguration().getSendEndpoint());

        for (String version : new String[]{null, "", "   ", "[DEVELOPMENT]", "unknown", "10.3.1-SNAPSHOT"}) {
            final PropServerConfiguration devConfig = newPropServerConfiguration(
                    root,
                    props,
                    null,
                    new BuildInformationHolder(version, "abc", "25", "QuestDB")
            );
            Assert.assertNull(devConfig.getCairoConfiguration().getTelemetryConfiguration().getSendEndpoint());
        }

        final TelemetryEndpoint https = TelemetryEndpoint.parse("HTTPS://Fara.QuestDB.io/v1/telemetry///");
        Assert.assertTrue(https.isHttps());
        Assert.assertEquals("fara.questdb.io", https.getHost());
        Assert.assertEquals(443, https.getPort());
        Assert.assertEquals("/v1/telemetry", https.getBasePath());
        Assert.assertEquals("https://fara.questdb.io:443/v1/telemetry", https.toString());
        Assert.assertEquals(https, TelemetryEndpoint.parse("https://fara.questdb.io:443/v1/telemetry"));
        Assert.assertEquals(https.hashCode(), TelemetryEndpoint.parse("https://fara.questdb.io:443/v1/telemetry").hashCode());

        final TelemetryEndpoint http = TelemetryEndpoint.parse("http://127.0.0.1:8080/");
        Assert.assertFalse(http.isHttps());
        Assert.assertEquals("127.0.0.1", http.getHost());
        Assert.assertEquals(8080, http.getPort());
        Assert.assertEquals("", http.getBasePath());
        Assert.assertNotEquals(https, http);
        Assert.assertNotEquals(https, "not-an-endpoint");

        final String[][] invalid = {
                {"", "empty URL"},
                {"http://bad host", "printable ASCII"},
                {"http://bad\u0080host", "printable ASCII"},
                {"http://host?a=1", "query, fragment and backslash"},
                {"http://host#frag", "query, fragment and backslash"},
                {"http://host\\path", "query, fragment and backslash"},
                {"ftp://host", "unsupported or missing scheme"},
                {"http://", "missing host"},
                {"http://user@host", "userinfo is not supported"},
                {"http://[::1]:80", "IPv6 addresses are not supported"},
                {"http://:80", "missing host"},
                {"http://" + "a".repeat(256), "host is too long"},
                {"http://host:", "empty port"},
                {"http://host:0", "invalid port"},
                {"http://host:080", "invalid port"},
                {"http://host:abc", "invalid port"},
                {"http://host:65536", "port out of range"},
                {"http://.host", "invalid host"},
                {"http://host.", "invalid host"},
                {"http://-host", "invalid host"},
                {"http://host-", "invalid host"},
                {"http://a..b", "invalid host"},
                {"http://___", "invalid host"},
                {"http://bad!host", "invalid host"},
                {"http://host/a//b", "empty path segment"}
        };
        for (String[] c : invalid) {
            try {
                TelemetryEndpoint.parse(c[0]);
                Assert.fail("expected ServerConfigurationException for: " + c[0]);
            } catch (ServerConfigurationException expected) {
                TestUtils.assertContains(expected.getMessage(), c[1]);
            }
        }
    }

    private PropServerConfiguration.ValidationResult validate(Properties properties) {
        return new PropServerConfiguration.PropertyValidator().validate(properties);
    }

    private void validateConfigKeys(java.io.BufferedReader reader, String source, Properties properties, PropServerConfiguration.PropertyValidator validator) throws Exception {
        String line;
        while ((line = reader.readLine()) != null) {
            line = line.trim();
            if (line.startsWith("#") && line.contains("=") && !line.startsWith("##")) {
                String uncommented = line.substring(1).trim();
                int equalsIndex = uncommented.indexOf('=');
                if (equalsIndex > 0) {
                    String key = uncommented.substring(0, equalsIndex).trim();
                    String value = uncommented.substring(equalsIndex + 1).trim();
                    if (!key.contains(".") || key.startsWith("http.redirect") || key.contains(" ")
                            || key.startsWith("replication") || key.startsWith("acl") || key.contains("tls")
                            || key.startsWith("cold.storage") || key.startsWith("native.")
                            || key.startsWith("backup.") || key.startsWith("checkpoint.history.")
                            || key.startsWith("storage.policy.")) { // Enterprise confs
                        continue;
                    }
                    properties.clear();
                    properties.setProperty(key, value);
                    PropServerConfiguration.ValidationResult result = validator.validate(properties);
                    if (result != null && result.isError()) {
                        Assert.fail(String.format("Invalid commented key '%s' found in %s: %s", key, source, result.message()));
                    }
                }
            }
        }
    }

    @NotNull
    protected PropServerConfiguration newPropServerConfiguration(
            String root,
            Properties properties,
            Map<String, String> env,
            BuildInformation buildInformation
    ) throws Exception {
        return new PropServerConfiguration(root, properties, env, PropServerConfigurationTest.LOG, buildInformation);
    }

    protected PropServerConfiguration newPropServerConfiguration(Properties properties) throws Exception {
        return new PropServerConfiguration(root, properties, null, PropServerConfigurationTest.LOG, new BuildInformationHolder());
    }

    private record FuzzItem(
            String key,
            String value,
            ObjHashSet<String> webConsoleExpectedValue,
            Function<HttpFullFatServerConfiguration, ObjHashSet<String>> getter
    ) {
    }
}

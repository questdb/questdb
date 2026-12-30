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

import io.questdb.FactoryProvider;
import io.questdb.MessageBus;
import io.questdb.ParanoiaState;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.MetadataCacheWriter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.O3PartitionPurgeJob;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.ViewWalWriter;
import io.questdb.cairo.wal.WalLocker;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.codegen.SqlCodeGenerator;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlParser;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.catalogue.DumpThreadStacksFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.SharedRandom;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.SCSequence;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IOURingFacade;
import io.questdb.std.IOURingFacadeImpl;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.RostiAllocFacade;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.datetime.nanotime.NanosecondClockImpl;
import io.questdb.std.str.AbstractCharSequence;
import io.questdb.std.str.MutableUtf16Sink;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cairo.CairoTestConfiguration;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.cairo.TestExecutionMode;
import io.questdb.test.cairo.TestSqlExecutionContext;
import io.questdb.test.griffin.engine.join.AsOfJoinTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.tools.CompositePartitionRandomiser;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.rules.TestWatcher;
import org.junit.rules.Timeout;
import org.junit.runner.Description;

import java.io.File;
import java.util.concurrent.TimeUnit;

@SuppressWarnings("ClassEscapesDefinedScope")
public abstract class AbstractCairoTest extends AbstractTest {

    public static final int DEFAULT_SPIN_LOCK_TIMEOUT = 5000;
    protected static final Log LOG = LogFactory.getLog(AbstractCairoTest.class);
    protected static final String TIMESTAMP_NS_TYPE_NAME = "TIMESTAMP_NS";
    protected static final PlanSink planSink = new TextPlanSink();
    protected static final StringSink sink = new StringSink();
    private static final long[] SNAPSHOT = new long[MemoryTag.SIZE];
    public static String exportRoot = null;
    public static StaticOverrides staticOverrides = new StaticOverrides();
    protected static BindVariableService bindVariableService;
    protected static NetworkSqlExecutionCircuitBreaker circuitBreaker;
    protected static SqlExecutionCircuitBreakerConfiguration circuitBreakerConfiguration;
    protected static CairoConfiguration configuration;
    protected static TestCairoConfigurationFactory configurationFactory;
    protected static long currentMicros = -1;
    protected static final MicrosecondClock defaultMicrosecondClock = () -> currentMicros != -1 ? currentMicros : MicrosecondClockImpl.INSTANCE.getTicks();
    protected static MicrosecondClock testMicrosClock = defaultMicrosecondClock;
    protected static final NanosecondClock defaultNanosecondClock = () -> currentMicros != -1 ? currentMicros * 1000L : NanosecondClockImpl.INSTANCE.getTicks();
    protected static NanosecondClock testNanoClock = defaultNanosecondClock;
    protected static CairoEngine engine;
    protected static TestCairoEngineFactory engineFactory;
    protected static FactoryProvider factoryProvider;
    protected static FilesFacade ff;
    protected static String inputRoot = null;
    protected static String inputWorkRoot = null;
    protected static IOURingFacade ioURingFacade = IOURingFacadeImpl.INSTANCE;
    protected static boolean isCompositePartitionRandomisationEnabled;
    protected static MessageBus messageBus;
    protected static QuestDBTestNode node1;
    protected static ObjList<QuestDBTestNode> nodes = new ObjList<>();
    protected static SecurityContext securityContext;
    protected static long spinLockTimeout = DEFAULT_SPIN_LOCK_TIMEOUT;
    protected static SqlExecutionContext sqlExecutionContext;
    static boolean[] FACTORY_TAGS = new boolean[MemoryTag.SIZE];
    private static int classJitMode;
    private static long fdReuseCount;
    private static long memoryUsage = -1;
    private static long mmapReuseCount;
    private SuspensionScope.Mode previousSuspensionMode;
    @Rule
    public final TestWatcher flushLogsOnFailure = new TestWatcher() {
        @Override
        protected void failed(Throwable e, Description description) {
            LogFactory.getInstance().flushJobs();
        }
    };
    @Rule
    public Timeout timeout = Timeout.builder()
            .withTimeout(20 * 60 * 1000, TimeUnit.MILLISECONDS)
            .withLookingForStuckThread(true)
            .build();

    public static void assertReader(String expected, CharSequence tableName) {
        try (TableReader reader = engine.getReader(engine.verifyTableName(tableName))) {
            TestUtils.assertReader(expected, reader, sink);
        }
    }

    public static void assertVariableColumns(RecordCursorFactory factory, SqlExecutionContext executionContext) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(executionContext)) {
            RecordMetadata metadata = factory.getMetadata();
            final int columnCount = metadata.getColumnCount();
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                for (int i = 0; i < columnCount; i++) {
                    switch (ColumnType.tagOf(metadata.getColumnType(i))) {
                        case ColumnType.STRING: {
                            CharSequence a = record.getStrA(i);
                            CharSequence b = record.getStrB(i);
                            if (a == null) {
                                Assert.assertNull(b);
                                Assert.assertEquals(TableUtils.NULL_LEN, record.getStrLen(i));
                            } else {
                                if (a instanceof AbstractCharSequence) {
                                    // AbstractCharSequence are usually mutable. We cannot have a same mutable instance for A and B
                                    Assert.assertNotSame(a, b);
                                }
                                TestUtils.assertEquals(a, b);
                                Assert.assertEquals(a.length(), record.getStrLen(i));
                            }
                            break;
                        }
                        case ColumnType.VARCHAR: {
                            Utf8Sequence a = record.getVarcharA(i);
                            Utf8Sequence b = record.getVarcharB(i);
                            if (a == null) {
                                Assert.assertNull(b);
                                Assert.assertEquals(TableUtils.NULL_LEN, record.getVarcharSize(i));
                            } else {
                                TestUtils.assertEquals(a, b);
                                Assert.assertEquals(a.size(), record.getVarcharSize(i));
                            }
                            break;
                        }
                        case ColumnType.BINARY: {
                            BinarySequence s = record.getBin(i);
                            if (s == null) {
                                Assert.assertEquals(TableUtils.NULL_LEN, record.getBinLen(i));
                            } else {
                                Assert.assertEquals(s.length(), record.getBinLen(i));
                            }
                            break;
                        }
                        default:
                            break;
                    }
                }
            }
        }
        assertFactoryMemoryUsage();
    }

    public static void configOverrideMangleTableDirNames(boolean mangle) {
        node1.getConfigurationOverrides().setMangleTableDirNames(mangle);
    }

    public static TableToken create(TableModel model) {
        return TestUtils.createTable(engine, model);
    }

    public static void executeWithRewriteTimestamp(CharSequence sqlText, String timestampType) throws SqlException {
        sqlText = sqlText.toString().replaceAll("#TIMESTAMP", timestampType);
        execute(sqlText, sqlExecutionContext);
    }

    //ignores:
    // o3, mmap - because they're usually linked with table readers that are kept in pool
    // join map memory - because it's usually a small and can't really be released until the factory is closed
    // native sample by long list - because it doesn't seem to grow beyond initial size (10kb)
    public static long getMemUsedByFactories() {
        long memUsed = 0;
        for (int i = 0; i < MemoryTag.SIZE; i++) {
            if (FACTORY_TAGS[i]) {
                memUsed += Unsafe.getMemUsedByTag(i);
            }
        }
        return memUsed;
    }

    public static String getTimestampSuffix(String timestampType) {
        return AsOfJoinTest.TIMESTAMP_NS_TYPE_NAME.equals(timestampType) ? "000Z" : "Z";
    }

    public static long parseFloorPartialTimestamp(String toTs) {
        try {
            return MicrosTimestampDriver.floor(toTs);
        } catch (NumericException e) {
            throw new RuntimeException(e);
        }
    }

    public static void printFactoryMemoryUsageDiff() {
        for (int i = 0; i < MemoryTag.SIZE; i++) {
            if (!FACTORY_TAGS[i]) {
                continue;
            }

            long value = Unsafe.getMemUsedByTag(i) - SNAPSHOT[i];

            if (value != 0L) {
                System.out.println(MemoryTag.nameOf(i) + ":" + value);
            }
        }
    }

    @SuppressWarnings("unused")
    public static void printMemoryUsage() {
        for (int i = 0; i < MemoryTag.SIZE; i++) {
            System.err.print(MemoryTag.nameOf(i));
            System.err.print(":");
            System.err.println(Unsafe.getMemUsedByTag(i));
        }
    }

    @SuppressWarnings("unused")
    public static void printMemoryUsageDiff() {
        for (int i = 0; i < MemoryTag.SIZE; i++) {
            long value = Unsafe.getMemUsedByTag(i) - SNAPSHOT[i];

            if (value != 0L) {
                System.err.print(MemoryTag.nameOf(i));
                System.err.print(":");
                System.err.println(value);
            }
        }
    }

    public static CairoEngine newEngine(CairoConfiguration configuration) {
        return new CairoEngine(configuration);
    }

    public static void println(RecordCursorFactory factory, RecordCursor cursor) {
        println(factory.getMetadata(), cursor);
    }

    public static void println(RecordMetadata metadata, RecordCursor cursor) {
        println(metadata, cursor, sink);
    }

    public static void println(RecordMetadata metadata, RecordCursor cursor, StringSink sink) {
        sink.clear();
        CursorPrinter.println(metadata, sink);

        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            TestUtils.println(record, metadata, sink);
        }
    }

    public static String readTxnToString(TableToken tt, boolean compareTxns, boolean compareTruncateVersion) {
        try (TxReader rdr = new TxReader(engine.getConfiguration().getFilesFacade())) {
            Path tempPath = Path.getThreadLocal(root);
            rdr.ofRO(tempPath.concat(tt).concat(TableUtils.TXN_FILE_NAME).$(), rdr.getTimestampType(), PartitionBy.DAY);
            rdr.unsafeLoadAll();

            return txnToString(rdr, compareTxns, compareTruncateVersion, false, true);
        }
    }

    public static String readTxnToString(
            TableToken tt,
            boolean compareTxns,
            boolean compareTruncateVersion,
            boolean comparePartitionTxns,
            boolean compareColumnVersions
    ) {
        try (TxReader rdr = new TxReader(engine.getConfiguration().getFilesFacade())) {
            Path tempPath = Path.getThreadLocal(root);
            rdr.ofRO(tempPath.concat(tt).concat(TableUtils.TXN_FILE_NAME).$(), rdr.getTimestampType(), PartitionBy.DAY);
            rdr.unsafeLoadAll();

            return txnToString(rdr, compareTxns, compareTruncateVersion, comparePartitionTxns, compareColumnVersions);
        }
    }

    public static void refreshTablesInBaseEngine() {
        engine.reloadTableNames();
    }

    public static String replaceTimestampSuffix(String expected, String timestampType) {
        return TIMESTAMP_NS_TYPE_NAME.equals(timestampType) ? expected.replace(".00", ".00000") : expected;
    }

    public static String replaceTimestampSuffix1(String expected, String timestampType) {
        return TIMESTAMP_NS_TYPE_NAME.equals(timestampType) ? expected.replace("00Z", "00000Z").replace("-00000", "-00000000") : expected;
    }

    @BeforeClass
    public static void setUpStatic() throws Exception {
        fdReuseCount = Files.getFdReuseCount();
        mmapReuseCount = Files.getMmapReuseCount();

        // it is necessary to initialise logger before tests start
        // logger doesn't relinquish memory until JVM stops,
        // which causes memory leak detector to fail should logger be
        // created mid-test
        AbstractTest.setUpStatic();
        nodes.clear();
        node1 = newNode(Chars.toString(root), false, 1, staticOverrides, getEngineFactory(), getConfigurationFactory());
        configuration = node1.getConfiguration();
        securityContext = configuration.getFactoryProvider().getSecurityContextFactory().getRootContext();
        engine = node1.getEngine();
        engine.load();
        try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
            metadataRW.clearCache();
        }
        messageBus = node1.getMessageBus();

        node1.initGriffin(circuitBreaker);
        bindVariableService = node1.getBindVariableService();
        sqlExecutionContext = node1.getSqlExecutionContext();
        // The context constructor reads the JIT mode off the configuration, and this is the only
        // moment it reads the mode a @BeforeClass set: Cairo#tearDown() clears the overrides after
        // every test method, and CairoTestConfiguration resolves them live, so from the second
        // method onward the configuration reports the built-in default instead. setUp() hands the
        // context back this value rather than re-reading the configuration.
        classJitMode = sqlExecutionContext.getJitMode();
        ((MicrosTimestampDriver) MicrosTimestampDriver.INSTANCE).setTicker(testMicrosClock);
        ((NanosTimestampDriver) NanosTimestampDriver.INSTANCE).setTicker(testNanoClock);
        ColumnType.makeUtf8DefaultString();
    }

    public static void snapshotMemoryUsage() {
        memoryUsage = getMemUsedByFactories();
        for (int i = 0; i < MemoryTag.SIZE; i++) {
            SNAPSHOT[i] = Unsafe.getMemUsedByTag(i);
        }
    }

    @AfterClass
    public static void tearDownStatic() {
        staticOverrides.reset();
        inputRoot = null;
        inputWorkRoot = null;
        forEachNode(QuestDBTestNode::closeCairo);
        circuitBreaker = Misc.free(circuitBreaker);
        nodes.clear();
        factoryProvider = null;
        engineFactory = null;
        configurationFactory = null;
        try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
            metadataRW.clearCache();
        }
        AbstractTest.tearDownStatic();
        DumpThreadStacksFunctionFactory.dumpThreadStacks();
        LOG.info().$("fd reuse count=").$(Files.getFdReuseCount() - fdReuseCount)
                .$(", mmap resuse count=").$(Files.getMmapReuseCount() - mmapReuseCount).$();
    }

    public static Utf8String utf8(CharSequence value) {
        return value != null ? new Utf8String(value) : null;
    }

    @Before
    public void setUp() {
        super.setUp();
        // A fuzz test class runs under its own commit mode - see AbstractTest.fuzzCommitModeRule. Set for every
        // test, since tearDown clears the overrides, and ahead of the test so a mode the test pins still wins.
        final String fuzzCommitMode = Overrides.getFuzzCommitMode();
        if (fuzzCommitMode != null) {
            forEachNode(node -> {
                if (!node.getConfigurationOverrides().isPropertySet(PropertyKey.CAIRO_COMMIT_MODE)) {
                    node.getConfigurationOverrides().setProperty(PropertyKey.CAIRO_COMMIT_MODE, fuzzCommitMode);
                }
            });
        }
        previousSuspensionMode = SuspensionScope.enter(SuspensionScope.Mode.BLOCKING);
        SharedRandom.RANDOM.set(new Rnd());
        isCompositePartitionRandomisationEnabled = false;
        CompositePartitionRandomiser.clear();
        engine.getViewStateStore().clear();
        forEachNode(QuestDBTestNode::setUpCairo);
        engine.resetNameRegistryMemory();
        try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
            metadataRW.clearCache();
        }
        refreshTablesInBaseEngine();
        SharedRandom.RANDOM.set(new Rnd());
        TestFilesFacadeImpl.resetTracking();
        memoryUsage = -1;
        forEachNode(QuestDBTestNode::setUpGriffin);
        sqlExecutionContext.reset();
        // a seeded long_sequence() hands the context its generator, which would otherwise outlive the test
        sqlExecutionContext.setRandom(null);
        // The execution context outlives a test method, and setJitMode() is not part of
        // reset(). A test that switches the mode and then fails leaves it switched for every
        // test that runs after it, which surfaces as "JIT was not enabled" on an unrelated
        // test and hides the failure that actually caused it. Restore the mode captured in
        // setUpStatic(), not configuration.getSqlJitMode() - see the note there.
        sqlExecutionContext.setJitMode(classJitMode);
        // SqlExecutionContextImpl.reset() does not reset queryEngine; restore the configured engine so a test
        // that switches engines and fails cannot leak its engine into subsequent tests in the same class.
        setQueryEngineUnpinned(sqlExecutionContext, configuration.getSqlQueryEngine());
        sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
        sqlExecutionContext.setParallelGroupByEnabled(configuration.isSqlParallelGroupByEnabled());
        sqlExecutionContext.setParallelHashJoinGroupByEnabled(configuration.isSqlParallelHashJoinGroupByEnabled());
        sqlExecutionContext.setStreamGroupByEnabled(configuration.isSqlStreamGroupByEnabled());
        sqlExecutionContext.setParallelTopKEnabled(configuration.isSqlParallelTopKEnabled());
        sqlExecutionContext.setParallelWindowJoinEnabled(configuration.isSqlParallelWindowJoinEnabled());
        sqlExecutionContext.setParallelHorizonJoinEnabled(configuration.isSqlParallelHorizonJoinEnabled());
        sqlExecutionContext.setParallelReadParquetEnabled(configuration.isSqlParallelReadParquetEnabled());
        sqlExecutionContext.setParquetRowGroupPruningEnabled(configuration.isSqlParquetRowGroupPruningEnabled());
        // 30% chance to enable paranoia checking FD mode
        ParanoiaState.FD_PARANOIA_MODE = new Rnd(System.nanoTime(), System.currentTimeMillis()).nextInt(100) > 70;
        engine.getMetrics().clear();
        engine.getMatViewStateStore().clear();
        engine.getLiveViewStateStore().clear();
    }

    public void tearDown(boolean removeDir) {
        LOG.info().$("Tearing down test ").$safe(getClass().getSimpleName()).$('#').$safe(testName.getMethodName()).$();
        forEachNode(node -> node.tearDownCairo(removeDir));
        ioURingFacade = IOURingFacadeImpl.INSTANCE;
        try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
            metadataRW.clearCache();
        }
        sink.clear();
        memoryUsage = -1;
        if (inputWorkRoot != null) {
            try (Path path = new Path().of(inputWorkRoot)) {
                if (Files.exists(path.$())) {
                    Files.rmdir(path, true);
                }
            }
        }
    }

    @After
    public void tearDown() throws Exception {
        // a test that failed half-way must not leave the next test's CREATE MATERIALIZED VIEW without the rules
        SqlParser.setMatViewExplicitNamesCheckSkipped(false);
        try {
            tearDown(true);
            super.tearDown();
            spinLockTimeout = DEFAULT_SPIN_LOCK_TIMEOUT;
        } finally {
            SuspensionScope.restore(previousSuspensionMode);
            previousSuspensionMode = null;
        }
    }

    private static TestCairoConfigurationFactory getConfigurationFactory() {
        return configurationFactory != null ? configurationFactory : CairoTestConfiguration::new;
    }

    private static TestCairoEngineFactory getEngineFactory() {
        return engineFactory != null ? engineFactory : AbstractCairoTest::newEngine;
    }

    // the modification time of a file created now
    private static long stampFileTime(FilesFacade ff, Path path) {
        Assert.assertTrue(ff.touch(path.$()));
        final long time = ff.getLastModified(path.$());
        Assert.assertTrue(ff.removeQuiet(path.$()));
        return time;
    }

    private static String txnToString(
            TxReader txReader,
            boolean compareTxns,
            boolean compareTruncateVersion,
            boolean comparePartitionTxns,
            boolean compareColumnVersions
    ) {
        // Used for debugging, don't use Misc.getThreadLocalSink() to not mess with other debugging values
        StringSink sink = Misc.getThreadLocalSink();
        sink.put("{");
        if (compareTxns) {
            sink.put("txn: ").put(txReader.getTxn());
        }
        sink.put(", attachedPartitions: [");
        for (int i = 0; i < txReader.getPartitionCount(); i++) {
            long timestamp = txReader.getPartitionTimestampByIndex(i);
            long rowCount = txReader.getPartitionRowCountByTimestamp(timestamp);

            if (i - 1 == txReader.getPartitionCount()) {
                rowCount = txReader.getTransientRowCount();
            }

            if (i > 0) {
                sink.put(",");
            }
            sink.put("\n{ts: '");
            MicrosFormatUtils.appendDateTime(sink, timestamp);
            sink.put("', rowCount: ").put(rowCount);
            // Do not print name txn, it can be different in expected and actual table
            if (comparePartitionTxns) {
                sink.put(", txn: ").put(txReader.getPartitionNameTxn(i));
            }

            if (txReader.isPartitionParquet(i)) {
                sink.put(", parquetSize: ").put(txReader.getPartitionParquetFileSize(i));
            }
            if (txReader.isPartitionReadOnly(i)) {
                sink.put(", readOnly=true");
            }
            sink.put("}");
        }
        sink.put("\n], transientRowCount: ").put(txReader.getTransientRowCount());
        sink.put(", fixedRowCount: ").put(txReader.getFixedRowCount());
        sink.put(", minTimestamp: '");
        MicrosFormatUtils.appendDateTime(sink, txReader.getMinTimestamp());
        sink.put("', maxTimestamp: '");
        MicrosFormatUtils.appendDateTime(sink, txReader.getMaxTimestamp());
        if (compareTruncateVersion) {
            sink.put("', dataVersion: ").put(txReader.getDataVersion());
        }
        sink.put(", structureVersion: ").put(txReader.getColumnStructureVersion());
        if (compareColumnVersions) {
            sink.put(", columnVersion: ").put(txReader.getColumnVersion());
        }
        if (compareTruncateVersion) {
            sink.put(", truncateVersion: ").put(txReader.getTruncateVersion());
        }

        if (compareTxns) {
            sink.put(", seqTxn: ").put(txReader.getSeqTxn());
        }
        sink.put(", symbolColumnCount: ").put(txReader.getSymbolColumnCount());
        sink.put(", lagRowCount: ").put(txReader.getLagRowCount());
        sink.put(", lagMinTimestamp: '");
        MicrosFormatUtils.appendDateTime(sink, txReader.getLagMinTimestamp());
        sink.put("', lagMaxTimestamp: '");
        MicrosFormatUtils.appendDateTime(sink, txReader.getLagMaxTimestamp());
        sink.put("', lagTxnCount: ").put(txReader.getLagRowCount());
        sink.put(", lagOrdered: ").put(txReader.isLagOrdered());
        sink.put("}");
        return sink.toString();
    }

    protected static void addColumn(TableWriterAPI writer, String columnName, int columnType) {
        AlterOperationBuilder addColumnBuilder = new AlterOperationBuilder().ofAddColumn(0, writer.getTableToken(), 0);
        addColumnBuilder.ofAddColumn(columnName, 1, columnType, 0, false, IndexType.NONE, 0);
        AlterOperation addColumnOp = addColumnBuilder.build();
        addColumnOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
        writer.apply(addColumnOp, true);
    }

    /**
     * Asserts that the memory limit of a query guards {@code sql} on the batch engine, which has none of the settings that
     * bound single structures of legacy: under {@code limitBytes} the query fails with the error of the limit and lets go
     * of its memory tracker, and without a limit the same factory returns the same rows before and after.
     */
    protected static void assertBatchMemoryLimit(CharSequence sql, long limitBytes) throws Exception {
        assertBatchMemoryLimit(engine, sqlExecutionContext, sql, limitBytes);
    }

    /**
     * As {@link #assertBatchMemoryLimit(CharSequence, long)}, on an engine of the test's configuration.
     */
    protected static void assertBatchMemoryLimit(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            CharSequence sql,
            long limitBytes
    ) throws Exception {
        final boolean hasPreviousLimit = staticOverrides.isPropertySet(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES);
        final long previousLimit = configuration.getQueryMemoryLimitBytes();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        TestExecutionMode.enterPinnedEngineScope();
        setQueryEngineUnpinned(sqlExecutionContext, QueryEngine.BATCH);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        try (RecordCursorFactory factory = engine.select(sql, sqlExecutionContext)) {
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                CursorPrinter.println(cursor, factory.getMetadata(), expected);
            }
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
            final CairoException e = Assert.assertThrows(CairoException.class, () -> {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                }
            });
            Assert.assertTrue(e.isOutOfMemory());
            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded [workload=QUERY");
            TestUtils.assertContains(e.getFlyweightMessage(), "limit=" + limitBytes + ",");
            Assert.assertNull(sqlExecutionContext.getMemoryTracker());
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            actual.clear();
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                CursorPrinter.println(cursor, factory.getMetadata(), actual);
            }
            TestUtils.assertEquals(expected, actual);
        } finally {
            if (hasPreviousLimit) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, previousLimit);
            } else {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, (String) null);
            }
            setQueryEngineUnpinned(sqlExecutionContext, previousEngine);
            TestExecutionMode.exitPinnedEngineScope();
        }
    }

    /**
     * Asserts a join by time that legacy refuses and the batch engine runs, as it sorts a side whose time order nothing
     * proves: in legacy mode, {@code sql} fails at {@code position} with {@code message}; in batch mode, {@code sql}
     * returns the rows of {@code reference}, the same join over a side in time order.
     */
    protected void assertBatchSortsJoinSide(
            CharSequence sql,
            int position,
            CharSequence message,
            CharSequence reference
    ) throws Exception {
        if (!isBatchEngine()) {
            assertQuery(sql).noLeakCheck().fails(position, message);
            return;
        }
        final StringSink expected = new StringSink();
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try {
            printSql(reference, expected);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
        Assert.assertTrue("the reference must return rows: " + reference, Chars.indexOf(expected, '\n') < expected.length() - 1);
        assertQuery(sql)
                .noLeakCheck()
                .withOrderQuery(reference)
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns(expected);
    }

    protected static void assertException(CharSequence sql, int errorPos, CharSequence contains) throws Exception {
        assertMemoryLeak(() -> assertExceptionNoLeakCheck(sql, errorPos, contains, false));
    }

    protected static void assertException(CharSequence sql, int errorPos, CharSequence contains, SqlExecutionContext sqlExecutionContext) throws Exception {
        assertMemoryLeak(() -> assertExceptionNoLeakCheck(sql, errorPos, contains, sqlExecutionContext));
    }

    protected static void assertExceptionNoLeakCheck(CharSequence sql) throws Exception {
        TestUtils.assertException(engine, sqlExecutionContext, false, sql, sink);
    }

    protected static void assertExceptionNoLeakCheck(CharSequence sql, SqlExecutionContext executionContext) throws Exception {
        assertExceptionNoLeakCheck(sql, executionContext, false);
    }

    protected static void assertExceptionNoLeakCheck(CharSequence sql, int errorPos, CharSequence contains, SqlExecutionContext sqlExecutionContext) throws Exception {
        Assert.assertNotNull(contains);
        Assert.assertFalse(contains.isEmpty());
        try {
            assertExceptionNoLeakCheck(sql, sqlExecutionContext);
        } catch (Throwable e) {
            if (e instanceof FlyweightMessageContainer) {
                TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), contains);
                if (errorPos > -1) {
                    Assert.assertEquals(errorPos, ((FlyweightMessageContainer) e).getPosition());
                }
            } else {
                throw e;
            }
        }
    }

    protected static void assertExceptionNoLeakCheck(CharSequence sql, SqlExecutionContext executionContext, boolean fullFatJoins) throws Exception {
        TestUtils.assertException(engine, executionContext, fullFatJoins, sql, sink);
    }

    protected static void assertExceptionNoLeakCheck(CharSequence sql, int errorPos, CharSequence contains, boolean fullFatJoins) throws Exception {
        assertExceptionNoLeakCheck(sql, errorPos, contains, fullFatJoins, sqlExecutionContext);
    }

    protected static void assertExceptionNoLeakCheck(CharSequence sql, int errorPos, CharSequence contains, boolean fullFatJoins, SqlExecutionContext sqlExecutionContext) throws Exception {
        Assert.assertNotNull(contains);
        try {
            assertExceptionNoLeakCheck(sql, sqlExecutionContext, fullFatJoins);
        } catch (Throwable e) {
            if (e instanceof FlyweightMessageContainer) {
                if (contains.isEmpty()) {
                    Assert.fail("position: " + ((FlyweightMessageContainer) e).getPosition() + ", message: " + e.getMessage());
                }
                TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), contains);
                if (errorPos > -1) {
                    Assert.assertEquals(errorPos, ((FlyweightMessageContainer) e).getPosition());
                }
            } else {
                throw e;
            }
        }
    }

    protected static void assertExceptionNoLeakCheck(CharSequence sql, int errorPos, CharSequence contains) throws Exception {
        assertExceptionNoLeakCheck(sql, errorPos, contains, false);
    }

    protected static void assertExceptionNoLeakCheck(CharSequence sql, int errorPos) throws Exception {
        assertExceptionNoLeakCheck(sql, errorPos, "inconvertible types: TIMESTAMP -> INT", false);
    }

    /**
     * Begin an assertion against a pre-built, caller-owned {@link RecordCursorFactory} instead of a SQL
     * string. The builder will NOT compile SQL, run DDL, free the factory, leak-check, or touch the shared
     * memory-snapshot accounting, and it asserts each cursor through caller-local scratch buffers, so it is
     * safe to call concurrently from multiple worker threads. Pass the per-thread context through
     * {@link QueryAssertion#withContext(SqlExecutionContext)} before the terminal. Supports
     * {@link QueryAssertion#withBaseFactoryClass}, {@link QueryAssertion#columnType},
     * {@link QueryAssertion#timestamp}, {@link QueryAssertion#noRandomAccess},
     * {@link QueryAssertion#expectSize()} and {@link QueryAssertion#sizeMayVary}; the
     * {@link QueryAssertion#returns(CharSequence)} terminal asserts the output.
     */
    protected QueryAssertion assertFactory(RecordCursorFactory factory) {
        return new QueryAssertion(engine, factory);
    }

    protected static void assertFactoryMemoryUsage() {
        if (memoryUsage > -1) {
            long memAfterCursorClose = getMemUsedByFactories();
            long limit = memoryUsage + 64 * 1024;
            if (memAfterCursorClose > limit) {
                dumpMemoryUsage();
                printFactoryMemoryUsageDiff();
                Assert.fail("cursor is allowed to keep up to 64 KiB of RSS after close. This cursor kept " + (memAfterCursorClose - memoryUsage) / 1024 + " KiB.");
            }
        }
    }

    protected static void assertMemoryLeak(TestUtils.LeakProneCode code) throws Exception {
        engine.clear();
        assertMemoryLeak(AbstractCairoTest.ff, code);
    }

    protected static void assertMemoryLeak(long limitMiB, TestUtils.LeakProneCode code) throws Exception {
        engine.clear();
        long lim = Unsafe.getRssMemUsed() + limitMiB * 1024 * 1024;
        Unsafe.setRssMemLimit(lim);
        try {
            assertMemoryLeak(AbstractCairoTest.ff, code);
        } finally {
            Unsafe.setRssMemLimit(0);
        }
    }

    protected static void assertMemoryLeak(@Nullable FilesFacade ff, TestUtils.LeakProneCode code) throws Exception {
        final FilesFacade ff2 = ff;
        final FilesFacade ffBefore = AbstractCairoTest.ff;
        // The engine's pooled frame columns capture the FilesFacade they were built with and outlive the test, so a
        // facade installed here must get a pool of its own, or a column built under an earlier test's facade flushes
        // through that one: a crash model then never sees the flush and rolls the file back. The same the other way
        // round once the facade is taken away, so no later test writes through this one.
        final boolean swapsFilesFacade = ff2 != ffBefore;
        TestUtils.assertMemoryLeak(() -> {
            AbstractCairoTest.ff = ff2;
            if (swapsFilesFacade) {
                forEachNode(node -> node.getEngine().resetFrameFactory());
            }
            Throwable th1 = null;
            try {
                try {
                    code.run();
                } catch (Throwable th) {
                    th1 = th;
                    LOG.error().$("Exception in test: ").$(th).$();
                    throw th;
                }

                forEachNode(node -> releaseInactive(node.getEngine()));
            } finally {
                try {
                    CLOSEABLE.forEach(Misc::free);
                    // Catch held (unreleased) readers/writers at the SOURCE test. The clear()
                    // below "goodbye"s a leaked tenant but RETAINS it for reuse, so without this
                    // check a leak silently pollutes later tests -- surfacing far away as a stale
                    // schema/version mismatch or a hang. Capture before clear() resets the counts;
                    // the "table is left behind" log lines name the offending table.
                    final StringSink leakSink = new StringSink();
                    forEachNode(node -> {
                        final int busyReaders = node.getEngine().getBusyReaderCount();
                        final int busyWriters = node.getEngine().getBusyWriterCount();
                        if (busyReaders != 0 || busyWriters != 0) {
                            leakSink.put("[busyReaders=").put(busyReaders).put(", busyWriters=").put(busyWriters).put("] ");
                        }
                    });
                    forEachNode(node -> node.getEngine().clear());
                    AbstractCairoTest.ff = ffBefore;
                    if (swapsFilesFacade) {
                        forEachNode(node -> node.getEngine().resetFrameFactory());
                    }
                    if (!leakSink.isEmpty()) {
                        final AssertionError leakErr = new AssertionError(
                                "test leaked unreleased resources " + leakSink
                                        + "(see 'table is left behind' log lines for table names)");
                        if (th1 == null) {
                            th1 = leakErr;
                        } else {
                            th1.addSuppressed(leakErr);
                        }
                    }
                } catch (Throwable th) {
                    LOG.error().$("Exception in assertMemoryLeak finally ").$(th).$();
                    if (th1 == null) {
                        th1 = th;
                    }
                }
            }

            if (th1 != null) {
                throw new RuntimeException(th1);
            }
        });
    }

    protected static void assertSqlCursors(CharSequence expectedSql, CharSequence actualSql) throws SqlException {
        try (SqlCompiler sqlCompiler = engine.getSqlCompiler()) {
            TestUtils.assertSqlCursors(
                    sqlCompiler,
                    sqlExecutionContext,
                    expectedSql,
                    actualSql,
                    LOG
            );
        }
    }

    // Asserts that the parse budget refuses the statement at the position.
    protected static void assertTooComplexToParse(CharSequence sql, int position, String spentPart, long max) throws Exception {
        try {
            assertExceptionNoLeakCheck(sql);
        } catch (SqlException e) {
            Assert.assertEquals(position, e.getPosition());
            assertTooComplexToParseMessage(e.getFlyweightMessage(), spentPart, max);
        }
    }

    // The error reports how much of the spent part the parse had taken, a count that moves with any
    // change to how the parser allocates, so the assertion pins the spent part and its maximum,
    // which follows from the length of the text, but not the count.
    protected static void assertTooComplexToParseMessage(CharSequence message, String spentPart, long max) {
        TestUtils.assertContains(message, "statement is too complex to parse [" + spentPart + '=');
        TestUtils.assertContains(message, ", max=" + max + ']');
    }

    /**
     * Waits until a file written now gets a later modification time than every file written before the call. File
     * times move in ticks of the kernel clock, 4 ms on many Linux kernels, so two writes a moment apart can get the
     * same time. A test that moves the clock past a wait that the code under test measures against file times calls
     * this as well: the real time that the move stands for would have moved the file times on.
     */
    protected static void awaitFileTimeTick() {
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        try (Path path = new Path()) {
            path.of(temp.getRoot().getAbsolutePath()).concat("file-time-probe").$();
            final long start = stampFileTime(ff, path);
            // a files facade that reports no times gives the code under test none to compare
            while (start > 0 && stampFileTime(ff, path) <= start) {
                Os.sleep(1);
            }
        }
    }

    protected static void configOverrideRostiAllocFacade(RostiAllocFacade rostiAllocFacade) {
        node1.getConfigurationOverrides().setRostiAllocFacade(rostiAllocFacade);
    }

    protected static void configOverrideUseWithinLatestByOptimisation() {
        Overrides overrides = node1.getConfigurationOverrides();
        overrides.setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, true);
    }

    protected static void configOverrideWalMaxLagTxnCount() {
        Overrides overrides = node1.getConfigurationOverrides();
        overrides.setProperty(PropertyKey.CAIRO_WAL_MAX_LAG_TXN_COUNT, 1);
    }

    protected static boolean containsSymbolNullValue(CharSequence tableName, CharSequence columnName) {
        try (TableReader reader = getReader(tableName)) {
            return reader.getSymbolMapReader(reader.getMetadata().getColumnIndex(columnName)).containsNullValue();
        }
    }

    protected static MatViewRefreshJob createMatViewRefreshJob() {
        return createMatViewRefreshJob(engine);
    }

    protected static TableToken createTable(TableModel model) {
        return TestUtils.createTable(engine, model);
    }

    protected static ApplyWal2TableJob createWalApplyJob(QuestDBTestNode node) {
        return createWalApplyJob(node.getEngine());
    }

    protected static ApplyWal2TableJob createWalApplyJob() {
        return createWalApplyJob(engine);
    }

    protected static void drainPurgeJob() {
        TestUtils.drainPurgeJob(engine);
    }

    protected static void drainViewQueue() {
        drainViewQueue(engine);
    }

    protected static void drainWalAndMatViewQueues() {
        drainWalAndMatViewQueues(engine);
    }

    protected static void drainWalAndViewQueues() {
        drainWalAndViewQueues(engine);
    }

    protected static void drainWalQueue(QuestDBTestNode node) {
        drainWalQueue(node.getEngine());
    }

    protected static void drainWalQueue(ApplyWal2TableJob walApplyJob) {
        drainWalQueue(walApplyJob, engine);
    }

    protected static void drainWalQueue() {
        drainWalQueue(engine);
    }

    protected static void dumpMemoryUsage() {
        for (int i = MemoryTag.MMAP_DEFAULT; i < MemoryTag.SIZE; i++) {
            LOG.info().$(MemoryTag.nameOf(i)).$(": ").$(Unsafe.getMemUsedByTag(i)).$();
        }
    }

    /**
     * Opts this test out of composite partition randomisation, for a test whose assertions the
     * round-trip cannot be made compatible with - one that renames, drops or swaps the table it
     * asserts on, say, where the transaction the round-trip commits cannot be subtracted back out
     * by a single per-table offset. Call it from the test body.
     */
    protected static void disableCompositePartitionRandomisation() {
        isCompositePartitionRandomisationEnabled = false;
        // Put WAL back the way the test-harness default has it. The sweep is what drains the WAL
        // queue, so leaving WAL tables on with the sweep off would hand the test tables whose rows
        // are still sitting in the WAL.
        setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, "false");
    }

    /**
     * Gives every WAL table this test creates a genuine composite partition, with no change
     * to the table's logical content - see {@link CompositePartitionRandomiser}. Also turns
     * on the two settings the round-trip needs: WAL tables, because REPLACE RANGE only
     * exists on that path, and merge-append, because that is what leaves a cut range as
     * pieces rather than a whole-partition rewrite. Call it from {@code setUp()}, after
     * {@code super.setUp()}.
     */
    protected static void enableCompositePartitionRandomisation() {
        isCompositePartitionRandomisationEnabled = true;
        setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, "true");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
    }

    /**
     * Flips a 50% coin over {@link #enableCompositePartitionRandomisation()}.
     */
    protected static void enableCompositePartitionRandomisation(Rnd rnd) {
        if (rnd.nextBoolean()) {
            enableCompositePartitionRandomisation();
        }
    }

    /**
     * Encodes the first partition of the table into the Parquet file {@code fileName} in the db root, replacing a
     * file of that name. {@code read_parquet()} finds the file when the test sets {@code inputRoot} to {@code root}.
     */
    protected static void encodeTable(CharSequence tableName, CharSequence fileName) {
        try (
                Path path = new Path();
                PartitionDescriptor descriptor = new PartitionDescriptor();
                TableReader reader = engine.getReader(tableName)
        ) {
            path.of(root).concat(fileName);
            engine.getConfiguration().getFilesFacade().remove(path.$());
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encode(descriptor, path);
            Assert.assertTrue(Files.exists(path.$()));
        }
    }

    protected static void execute(CharSequence sqlText) throws SqlException {
        engine.execute(sqlText, sqlExecutionContext);
        randomiseCompositePartitions(sqlExecutionContext, sqlText);
    }

    protected static void execute(CharSequence sqlText, SqlExecutionContext sqlExecutionContext) throws SqlException {
        engine.execute(sqlText, sqlExecutionContext);
        randomiseCompositePartitions(sqlExecutionContext, sqlText);
    }

    protected static void execute(CharSequence sqlText, SqlExecutionContext sqlExecutionContext, @Nullable SCSequence eventSubSeq) throws SqlException {
        engine.execute(sqlText, sqlExecutionContext, eventSubSeq);
        randomiseCompositePartitions(sqlExecutionContext, sqlText);
    }

    protected static void execute(SqlCompiler compiler, CharSequence ddl) throws SqlException {
        execute(compiler, ddl, sqlExecutionContext);
    }

    protected static void execute(SqlCompiler compiler, CharSequence sqlText, SqlExecutionContext sqlExecutionContext) throws SqlException {
        CairoEngine.execute(compiler, sqlText, sqlExecutionContext, null);
        randomiseCompositePartitions(sqlExecutionContext, sqlText);
    }

    protected static void execute(CharSequence ddlSql, SqlExecutionContext sqlExecutionContext, boolean fullFatJoins) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(fullFatJoins);
            execute(compiler, ddlSql, sqlExecutionContext);
        }
    }

    /**
     * Runs a statement, typically CREATE MATERIALIZED VIEW, without the explicit column name rules that CREATE
     * MATERIALIZED VIEW applies, the way versions before the rules ran it: the view's SQL may rely on generated
     * column names and call zero-argument functions without parentheses.
     */
    protected static void executeWithoutExplicitNamesCheck(CharSequence sqlText) throws SqlException {
        SqlParser.setMatViewExplicitNamesCheckSkipped(true);
        try {
            execute(sqlText);
        } finally {
            SqlParser.setMatViewExplicitNamesCheckSkipped(false);
        }
    }

    /**
     * Runs {@code runnable} on its own ad-hoc {@link CairoEngine} bound to {@code pool}, same as a
     * plain {@link TestUtils#execute} call, except the shared engine's table-registry lock is
     * released first so the ad-hoc engine can create WAL tables of its own (the registry lock is
     * otherwise held for the whole class's lifetime, and a second engine without it can open and
     * query existing tables fine but fails on CREATE TABLE with "table registry is not locked").
     * Restores the shared engine's own view of the registry afterward, so later code in the same
     * test - and {@code @After} teardown - see whatever the ad-hoc engine created.
     */
    protected static void executeWithPool(WorkerPool pool, CustomisableRunnable runnable) throws Exception {
        engine.closeNameRegistry();
        try {
            TestUtils.execute(pool, runnable, configuration, LOG);
        } finally {
            engine.reloadTableNames();
        }
    }

    protected static void forEachNode(QuestDBNodeTask task) {
        for (int i = 0; i < nodes.size(); i++) {
            task.run(nodes.get(i));
        }
    }

    protected static TableReader getReader(CharSequence tableName) {
        return engine.getReader(tableName);
    }

    protected static TableReader getReader(TableToken tt) {
        return engine.getReader(tt);
    }

    protected static TableWriterAPI getTableWriterAPI(CharSequence tableName) {
        return engine.getTableWriterAPI(tableName, "test");
    }

    @NotNull
    protected static WalWriter getWalWriter(CharSequence tableName) {
        return engine.getWalWriter(engine.verifyTableName(tableName));
    }

    protected static TableWriter getWriter(CharSequence tableName) {
        return TestUtils.getWriter(engine, tableName);
    }

    protected static TableWriter getWriter(CairoEngine engine, CharSequence tableName) {
        return TestUtils.getWriter(engine, tableName);
    }

    protected static TableWriter getWriter(TableToken tt) {
        return engine.getWriter(tt, "testing");
    }

    /**
     * A session that checked the name before another session took it: its statements see no table, view or
     * materialized view of the name, and run into what holds the name when they create it.
     */
    protected static SqlExecutionContextImpl newContextMissing(CharSequence tableName) {
        return new SqlExecutionContextImpl(engine, 1) {
            @Override
            public int getTableStatus(Path path, CharSequence name) {
                return Chars.equalsIgnoreCase(name, tableName) ? TableUtils.TABLE_DOES_NOT_EXIST : super.getTableStatus(path, name);
            }

            @Override
            public TableToken getTableTokenIfExists(CharSequence name) {
                return Chars.equalsIgnoreCase(name, tableName) ? null : super.getTableTokenIfExists(name);
            }
        }.with(sqlExecutionContext.getSecurityContext(), bindVariableService);
    }

    protected static QuestDBTestNode newNode(int nodeId) {
        String root = TestUtils.unchecked(() -> temp.newFolder("dbRoot" + nodeId).getAbsolutePath());
        return newNode(root, true, nodeId, new Overrides(), getEngineFactory(), getConfigurationFactory());
    }

    protected static QuestDBTestNode newNode(
            String root,
            boolean ownRoot,
            int nodeId,
            Overrides overrides,
            TestCairoEngineFactory engineFactory,
            TestCairoConfigurationFactory configurationFactory
    ) {
        final QuestDBTestNode node = new QuestDBTestNode(nodeId);
        node.initCairo(root, ownRoot, overrides, engineFactory, configurationFactory);
        nodes.add(node);
        return node;
    }

    protected static TableReader newOffPoolReader(CairoConfiguration configuration, CharSequence tableName) {
        return newOffPoolReader(configuration, tableName, engine);
    }

    protected static TableWriter newOffPoolWriter(CairoConfiguration configuration, CharSequence tableName) {
        return TestUtils.newOffPoolWriter(configuration, engine.verifyTableName(tableName), engine);
    }

    protected static TableWriter newOffPoolWriter(CharSequence tableName) {
        return TestUtils.newOffPoolWriter(configuration, engine.verifyTableName(tableName), engine);
    }

    protected static String planText(RecordCursorFactory factory) {
        final TextPlanSink planSink = new TextPlanSink();
        planSink.of(factory, sqlExecutionContext);
        final StringSink text = new StringSink();
        for (int i = 1, n = planSink.getLineCount(); i <= n; i++) {
            text.put(planSink.getLine(i)).put('\n');
        }
        return text.toString();
    }

    protected static String printFactory(RecordCursorFactory factory) throws Exception {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
        }
        return sink.toString();
    }

    protected static void printSql(CharSequence sql) throws SqlException {
        printSql(sql, sink);
    }

    protected static void printSql(CharSequence sql, MutableUtf16Sink sink) throws SqlException {
        engine.print(sql, sink, sqlExecutionContext);
    }

    protected static void printSql(CharSequence sql, boolean fullFatJoins) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(fullFatJoins);
            try {
                TestUtils.printSql(compiler, sqlExecutionContext, sql, sink);
            } finally {
                compiler.setFullFatJoins(false);
            }
        }
    }

    /**
     * Sweeps {@code engine}, whichever engine that is - {@link QueryAssertion} may carry its own.
     */
    protected static void randomiseCompositePartitions(CairoEngine engine, SqlExecutionContext executionContext) {
        if (isCompositePartitionRandomisationEnabled) {
            CompositePartitionRandomiser.sweep(engine, executionContext);
        }
    }

    protected static void randomiseCompositePartitions(SqlExecutionContext executionContext, CharSequence sqlText) {
        if (isCompositePartitionRandomisationEnabled) {
            CompositePartitionRandomiser.sweepAfter(engine, executionContext, sqlText);
        }
    }

    // Gives the view the definition an earlier release recorded: its SQL with the dependencies, each "table" or
    // "table:column,...", in the format version of such a definition, which has no version block, see
    // ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL. An upgrade keeps the definition as it is. The WAL event
    // of the definition carries the version, and its apply records the definition as a replica does, see
    // ApplyWal2TableJob.
    protected static void recordEarlierReleaseViewDefinition(String viewName, String... dependencies) {
        final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencyMap = new LowerCaseCharSequenceObjHashMap<>();
        for (String dependency : dependencies) {
            final int colon = dependency.indexOf(':');
            final LowerCaseCharSequenceHashSet columns = new LowerCaseCharSequenceHashSet();
            if (colon > -1) {
                for (String column : dependency.substring(colon + 1).split(",")) {
                    columns.add(column);
                }
            }
            dependencyMap.put(colon > -1 ? dependency.substring(0, colon) : dependency, columns);
        }
        final TableToken viewToken = engine.verifyTableName(viewName);
        final ViewDefinition current = engine.getViewGraph().getViewDefinition(viewToken);
        Assert.assertNotNull(viewName, current);
        try (ViewWalWriter walWriter = engine.getViewWalWriter(viewToken)) {
            walWriter.replaceViewDefinition(current.getViewSql(), dependencyMap, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL);
        }
        drainWalAndViewQueues();
    }

    protected static void releaseInactive(CairoEngine engine) {
        engine.releaseInactive();
        engine.releaseInactiveTableSequencers();
        engine.resetNameRegistryMemory();
        engine.getTxnScoreboardPool().clear();
        // Drain the per-workload memory-tracker pool: a tracker acquired by a
        // registered query is returned to the pool (not freed) and would
        // otherwise trip the leak checker as a retained native block.
        engine.getMemoryTrackerProvider().clear();
        Assert.assertEquals("busy writer count", 0, engine.getBusyWriterCount());
        Assert.assertEquals("busy reader count", 0, engine.getBusyReaderCount());
    }

    /**
     * Lets partition housekeeping that deletes or shortens files (MAKE-PLAIN, a retired geometry generation's
     * purge, a superseded directory's removal) run now, whatever commit mode the suite runs under. Under
     * ADAPTIVE those steps wait until no save point names the files, a superseded directory until neither
     * save-point generation lists it, so this takes two save points on the table and then drains the partition
     * purge job, which is where an enrolled writer sends a directory it could not remove inline; under every
     * other mode it does nothing, and the test asserts what master wrote it to assert. Call it before draining
     * a purge job of your own or asserting that a compaction ran. A fold that only appends needs no save point.
     * A table without WAL never enrols in ADAPTIVE and takes no save point, so for it this does nothing either.
     */
    protected static void releaseSavePointHolds(CharSequence tableName) {
        if (engine.getResolvedCommitMode() != CommitMode.ADAPTIVE || !engine.verifyTableName(tableName).isWal()) {
            return;
        }
        try (TableWriter writer = getWriter(tableName)) {
            for (int i = 0; i < 2; i++) {
                writer.advanceDurableEpoch(engine.getConfiguration().getMicrosecondClock().getTicks() / 1000L);
            }
        }
        try (O3PartitionPurgeJob purgeJob = new O3PartitionPurgeJob(engine, 1)) {
            purgeJob.drain(0);
        }
    }

    protected static void replicate(String tableName, String wal, QuestDBTestNode srcNode, QuestDBTestNode dstNode) {
        TableToken srcTableToken = srcNode.getEngine().verifyTableName(tableName);
        TableToken dstTableToken = dstNode.getEngine().verifyTableName(tableName);

        dstNode.getEngine().getTableSequencerAPI().closeSequencer(dstTableToken);
        dstNode.getEngine().getTableSequencerAPI().releaseInactive();

        final FilesFacade ff = configuration.getFilesFacade();
        final int mkdirMode = configuration.getMkDirMode();

        final Path srcWal = Path.PATH.get().of(srcNode.getRoot()).concat(srcTableToken).concat(wal);
        final Path dstWal = Path.PATH2.get().of(dstNode.getRoot()).concat(dstTableToken).concat(wal);
        if (ff.exists(dstWal.$())) {
            Assert.assertTrue(ff.rmdir(dstWal));
        }
        Assert.assertEquals(0, ff.mkdir(dstWal.$(), mkdirMode));
        Assert.assertEquals(0, ff.copyRecursive(srcWal, dstWal, mkdirMode));

        final Path srcTxnLog = Path.PATH.get().of(srcNode.getRoot()).concat(srcTableToken).concat(WalUtils.SEQ_DIR);
        final Path dstTxnLog = Path.PATH2.get().of(dstNode.getRoot()).concat(dstTableToken).concat(WalUtils.SEQ_DIR);
        Assert.assertTrue(ff.rmdir(dstTxnLog));
        Assert.assertEquals(0, ff.copyRecursive(srcTxnLog, dstTxnLog, mkdirMode));

        dstNode.getEngine().getTableSequencerAPI().openSequencer(srcTableToken);
    }

    protected static void replicateAndApplyToAllNodes(String tableName, String walName) {
        for (int i = 1, n = nodes.size(); i < n; i++) {
            final QuestDBTestNode node = nodes.get(i);
            replicate(tableName, walName, node1, node);
            drainWalQueue(node);
        }
    }

    protected static RecordCursorFactory select(CharSequence selectSql, SqlExecutionContext sqlExecutionContext) throws SqlException {
        return engine.select(selectSql, sqlExecutionContext);
    }

    protected static RecordCursorFactory select(SqlCompiler compiler, CharSequence selectSql, SqlExecutionContext sqlExecutionContext) throws SqlException {
        return CairoEngine.select(compiler, selectSql, sqlExecutionContext);
    }

    protected static RecordCursorFactory select(CharSequence selectSql) throws SqlException {
        return select(selectSql, sqlExecutionContext);
    }

    protected static void setCurrentMicros(long currentMicros) {
        AbstractCairoTest.currentMicros = currentMicros;
        sqlExecutionContext.initNow();
    }

    protected static void setProperty(PropertyKey propertyKey, long maxValue) {
        staticOverrides.setProperty(propertyKey, maxValue);
    }

    protected static void setProperty(PropertyKey propertyKey, String value) {
        staticOverrides.setProperty(propertyKey, value);
    }

    protected static void tickWalQueue(int ticks) {
        try (ApplyWal2TableJob walApplyJob = createWalApplyJob()) {
            for (int i = 0; i < ticks; i++) {
                walApplyJob.run();
            }
        }
    }

    protected static void unsetSymbolNullFlag(CharSequence tableName, CharSequence columnName) {
        try (TableWriter writer = getWriter(tableName)) {
            writer.getSymbolMapWriter(writer.getMetadata().getColumnIndex(columnName)).updateNullFlag(false);
        }
        engine.releaseAllReaders();
        Assert.assertFalse(containsSymbolNullValue(tableName, columnName));
    }

    /**
     * Reports whether the WAL-level symbol dictionary of {@code columnName} still sits in
     * {@code walName}'s directory. Every already-written segment of that WAL resolves its clean
     * symbol band through {@code <wal>/<column>.o} and its siblings, so this is the artifact a
     * symbol capacity rebuild or a DROP COLUMN strands. Unlike the {@code assert*Existence}
     * helpers this returns the answer rather than asserting it, because callers both search for
     * the WAL that holds the dictionary and assert its disappearance.
     */
    protected static boolean walSymbolOffsetFileExists(@NotNull TableToken tableToken, String walName, String columnName) {
        try (Path path = new Path()) {
            path.of(engine.getConfiguration().getDbRoot()).concat(tableToken.getDirName()).concat(walName);
            TableUtils.offsetFileName(path, columnName, TableUtils.COLUMN_NAME_TXN_NONE);
            return engine.getConfiguration().getFilesFacade().exists(path.$());
        }
    }

    protected final void allowFunctionMemoization() {
        SqlCodeGenerator.ALLOW_FUNCTION_MEMOIZATION = true;
    }

    protected void assertCastQuery(String sql, String expectedTypes, String expectedRows) throws Exception {
        final int jitMode = sqlExecutionContext.getJitMode();
        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        try (RecordCursorFactory factory = select(sql)) {
            final StringSink types = new StringSink();
            for (int i = 0, n = factory.getMetadata().getColumnCount(); i < n; i++) {
                if (i > 0) {
                    types.put(',');
                }
                types.put(ColumnType.nameOf(factory.getMetadata().getColumnType(i)));
            }
            TestUtils.assertEquals(sql, expectedTypes, types);
            assertRowsOnly(factory, expectedRows);
        } finally {
            sqlExecutionContext.setJitMode(jitMode);
        }
    }

    protected void assertCursor(CharSequence expected, RecordCursor cursor, RecordMetadata metadata, boolean header) {
        TestUtils.assertCursor(expected, cursor, metadata, header, sink);
    }

    protected void assertCursorTwoPass(CharSequence expected, RecordCursor cursor, RecordMetadata metadata) {
        assertCursor(expected, cursor, metadata, true);
        cursor.toTop();
        assertCursor(expected, cursor, metadata, true);
    }

    /**
     * Asserts a query whose ORDER BY references a hidden key, such as an expression over a column
     * that the select list does not output, together with the wrappers over it: {@code SELECT *}
     * returns the query's rows, and {@link #assertRowCountInWrappersNoLeakCheck} checks the wrappers
     * that drop the ORDER BY. The row count comes from the lines of {@code expected}, less the header.
     * Every assertion skips the leak check, so the caller wraps this in {@code assertMemoryLeak()}.
     */
    protected void assertOrderByHiddenKeyNoLeakCheck(String sql, String expected, boolean isSizeKnown) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .expectSize(isSizeKnown)
                .returns(expected);
        assertQuery("SELECT * FROM (" + sql + ")")
                .noLeakCheck()
                .expectSize(isSizeKnown)
                .returns(expected);
        assertRowCountInWrappersNoLeakCheck(sql, expected.chars().filter(c -> c == '\n').count() - 1);
    }

    /**
     * Entry point for the fluent query-assertion builder. The expected output is supplied to the
     * terminal step ({@link QueryAssertion#returns}, {@link QueryAssertion#returnsRecords},
     * {@link QueryAssertion#fails}), so every chain reads as query -&gt; options -&gt; expectation:
     * <pre>
     * assertQuery("select * from x")
     *         .timestamp("ts")
     *         .expectSize()
     *         .returns(expected);
     *
     * assertQuery("select foo from bar").fails(12, "Invalid column");
     * </pre>
     * Defaults mirror the most common historical behavior: leak checking on,
     * {@code supportsRandomAccess=true}, {@code expectSize=false}, {@code sizeCanBeVariable=false},
     * and no designated timestamp (the result is asserted to have no timestamp unless
     * {@link QueryAssertion#timestamp} is called).
     */
    protected QueryAssertion assertQuery(CharSequence query) {
        return new QueryAssertion(engine, sqlExecutionContext, this::prepareForQueryAssertion, query);
    }

    /**
     * Asserts that {@code count()} over the query returns {@code rowCount}, and {@code count()} over
     * the UNION ALL of the query with itself returns twice that. Both wrappers drop the query's
     * ORDER BY, so a hidden ORDER BY key that splits the query's groups must still split them there.
     * Both assertions skip the leak check, so the caller wraps this in {@code assertMemoryLeak()}.
     */
    protected void assertRowCountInWrappersNoLeakCheck(String sql, long rowCount) throws Exception {
        assertQuery("SELECT count() FROM (" + sql + ")")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n" + rowCount + "\n");
        assertQuery("SELECT count() FROM ((" + sql + ") UNION ALL (" + sql + "))")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n" + 2 * rowCount + "\n");
    }

    protected void assertRowsOnly(RecordCursorFactory factory, String expected) throws Exception {
        assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary().returns(expected);
    }

    protected void assertRowsOnly(String sql, String expected) throws Exception {
        assertQuery(sql).noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(expected);
    }

    protected File assertSegmentExistence(boolean expectExists, String tableName, int walId, int segmentId) {
        TableToken tableToken = engine.verifyTableName(tableName);
        return assertSegmentExistence(expectExists, tableToken, walId, segmentId);
    }

    protected File assertSegmentExistence(boolean expectExists, @NotNull TableToken tableToken, int walId, int segmentId) {
        final CharSequence root = engine.getConfiguration().getDbRoot();
        try (Path path = new Path()) {
            path.of(root).concat(tableToken).concat("wal").put(walId).slash().put(segmentId);
            Assert.assertEquals(Utf8s.toString(path), expectExists, TestFilesFacadeImpl.INSTANCE.exists(path.$()));
            return new File(Utf8s.toString(path));
        }
    }

    protected void assertSegmentLocked(TableToken tableToken, int walId, int segmentId) {
        final WalLocker locker = engine.getWalLocker();
        Assert.assertTrue(locker.isSegmentLocked(tableToken, walId, segmentId));
    }

    protected void assertSegmentLocked(String tableName, @SuppressWarnings("SameParameterValue") int walId, int segmentId) {
        TableToken tableToken = engine.verifyTableName(tableName);
        assertSegmentLocked(tableToken, walId, segmentId);
    }

    protected void assertSqlRunWithJit(CharSequence selectSql) throws Exception {
        try (RecordCursorFactory factory = select(selectSql)) {
            Assert.assertTrue("JIT was not enabled for selectSql: " + selectSql, factory.usesCompiledFilter());
        }
    }

    protected void assertSqlWithTypes(CharSequence expected, CharSequence sql) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            TestUtils.assertSqlWithTypes(compiler, sqlExecutionContext, sql, sink, expected);
        }
    }

    protected void assertTableExistence(boolean expectExists, @NotNull TableToken tableToken) {
        final CharSequence root = engine.getConfiguration().getDbRoot();
        try (Path path = new Path()) {
            path.of(root).concat(tableToken);
            Assert.assertEquals(Utf8s.toString(path), expectExists, TestFilesFacadeImpl.INSTANCE.exists(path.$()));
        }
    }

    protected void assertWalExistence(boolean expectExists, String tableName, int walId) {
        TableToken tableToken = engine.verifyTableName(tableName);
        assertWalExistence(expectExists, tableToken, walId);
    }

    protected void assertWalExistence(boolean expectExists, @NotNull TableToken tableToken, int walId) {
        final CharSequence root = engine.getConfiguration().getDbRoot();
        try (Path path = new Path()) {
            path.of(root).concat(tableToken).concat("wal").put(walId);
            Assert.assertEquals(Utf8s.toString(path), expectExists, TestFilesFacadeImpl.INSTANCE.exists(path.$()));
        }
    }

    protected void assertWalLocked(String tableName, @SuppressWarnings("SameParameterValue") int walId) {
        TableToken tableToken = engine.verifyTableName(tableName);
        assertWalLocked(tableToken, walId);
    }

    protected void assertWalLocked(TableToken tableToken, int walId) {
        final WalLocker locker = engine.getWalLocker();
        Assert.assertTrue(locker.isWalLocked(tableToken, walId));
    }

    protected void assertWalNotLocked(String tableName, @SuppressWarnings("SameParameterValue") int walId) {
        TableToken tableToken = engine.verifyTableName(tableName);
        assertWalNotLocked(tableToken, walId);
    }

    protected void assertWalNotLocked(TableToken tableToken, int walId) {
        final WalLocker locker = engine.getWalLocker();
        Assert.assertFalse(locker.isWalLocked(tableToken, walId));
    }

    protected void createPopulateTable(TableModel tableModel, int totalRows, String startDate, int partitionCount) throws NumericException, SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            TestUtils.createPopulateTable(compiler, sqlExecutionContext, tableModel, totalRows, startDate, partitionCount);
        }
    }

    protected TableToken createPopulateTable(int tableId, TableModel tableModel, int totalRows, String startDate, int partitionCount) throws NumericException, SqlException {
        return createPopulateTable(tableId, tableModel, 1, totalRows, startDate, partitionCount);
    }

    protected TableToken createPopulateTable(int tableId, TableModel tableModel, int insertIterations, int totalRowsPerIteration, String startDate, int partitionCount) throws NumericException, SqlException {
        try (
                MemoryMARW mem = Vm.getCMARWInstance();
                Path path = new Path()
        ) {
            TableToken token = TestUtils.createTable(engine, mem, path, tableModel, tableId, tableModel.getTableName());
            for (int i = 0; i < insertIterations; i++) {
                execute(TestUtils.insertFromSelectPopulateTableStmt(tableModel, totalRowsPerIteration, startDate, partitionCount));
            }
            return token;
        }
    }

    protected PoolListener createWriterReleaseListener(CharSequence tableName, SOCountDownLatch latch) {
        return (factoryType, _, tableToken, event, _, _) -> {
            if (
                    factoryType == PoolListener.SRC_WRITER
                            && event == PoolListener.EV_RETURN
                            && tableToken != null
                            && Chars.equalsIgnoreCase(tableToken.getTableName(), tableName)
            ) {
                latch.countDown();
            }
        };
    }

    protected PlanSink getPlanSink(CharSequence query) throws SqlException {
        try (RecordCursorFactory factory = select(query)) {
            planSink.of(factory, sqlExecutionContext);
            return planSink;
        }
    }

    protected static boolean isBatchEngine() {
        return isBatchEngine(sqlExecutionContext);
    }

    protected static boolean isBatchEngine(SqlExecutionContext executionContext) {
        TestExecutionMode.markEngineObserved();
        return executionContext.getQueryEngine() == QueryEngine.BATCH;
    }

    protected static void withQueryEngine(QueryEngine queryEngine, TestUtils.LeakProneCode action) throws Exception {
        withQueryEngine(queryEngine, sqlExecutionContext, action);
    }

    protected static void withQueryEngine(
            QueryEngine queryEngine,
            SqlExecutionContext executionContext,
            TestUtils.LeakProneCode action
    ) throws Exception {
        final QueryEngine previous = executionContext.getQueryEngine();
        TestExecutionMode.enterPinnedEngineScope();
        setQueryEngineUnpinned(executionContext, queryEngine);
        try {
            action.run();
        } finally {
            setQueryEngineUnpinned(executionContext, previous);
            TestExecutionMode.exitPinnedEngineScope();
        }
    }

    private static void setQueryEngineUnpinned(SqlExecutionContext executionContext, QueryEngine queryEngine) {
        if (executionContext instanceof TestSqlExecutionContext testContext) {
            testContext.setQueryEngineUnpinned(queryEngine);
        } else {
            executionContext.setQueryEngine(queryEngine);
        }
    }

    protected boolean isWalTable(CharSequence tableName) {
        return engine.isWalTable(engine.verifyTableName(tableName));
    }

    protected TableWriter newOffPoolWriter(CairoConfiguration configuration, CharSequence tableName, MessageBus messageBus) {
        return TestUtils.newOffPoolWriter(configuration, engine.verifyTableName(tableName), messageBus, engine);
    }

    /**
     * Hook invoked by the {@link QueryAssertion} builder immediately before it runs a query assertion.
     * The default implementation does nothing. Subclasses override it to bring shared state up to date
     * before the assertion reads it (for example, draining the WAL apply queue).
     */
    protected void prepareForQueryAssertion() {
    }

    protected long update(CharSequence updateSql) throws SqlException {
        return update(updateSql, sqlExecutionContext, null);
    }

    protected long update(
            CharSequence updateSql,
            SqlExecutionContext sqlExecutionContext,
            @Nullable SCSequence eventSubSeq
    ) throws SqlException {
        return engine.update(updateSql, sqlExecutionContext, eventSubSeq);
    }

    protected enum SymbolAsFieldMode {
        WITH_SYMBOLS_AS_FIELD, NO_SYMBOLS_AS_FIELD
    }

    public enum WalMode {
        WITH_WAL, NO_WAL
    }

    @FunctionalInterface
    protected interface QuestDBNodeTask {
        void run(QuestDBTestNode node);
    }

    static {
        for (int i = 0; i < MemoryTag.SIZE; i++) {
            FACTORY_TAGS[i] = !Chars.startsWith(MemoryTag.nameOf(i), "MMAP");
        }

        FACTORY_TAGS[MemoryTag.NATIVE_O3] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_JOIN_MAP] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_OFFLOAD] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_TABLE_READER] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_SYMBOL_CACHE] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_TABLE_WRITER] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_IMPORT] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_PARALLEL_IMPORT] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_REPL] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_INDEX_READER] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_TABLE_WAL_WRITER] = false;
        // belongs to the compiled query, as the functions of the row engine do, and not to its cursor
        FACTORY_TAGS[MemoryTag.NATIVE_QUERY_PROGRAM] = false;
    }
}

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

import io.questdb.ConfigReloader;
import io.questdb.MessageBus;
import io.questdb.MessageBusImpl;
import io.questdb.Metrics;
import io.questdb.Telemetry;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.frm.file.FrameFactory;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointLifecycle;
import io.questdb.cairo.lv.LiveViewCheckpointPurgeState;
import io.questdb.cairo.lv.LiveViewCheckpointOutputUniqueness;
import io.questdb.cairo.lv.LiveViewCheckpointSuperblock;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.lv.LiveViewDefinition;
import io.questdb.cairo.lv.LiveViewEvent;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewLifecycleState;
import io.questdb.cairo.lv.LiveViewRegistry;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.lv.LiveViewStateReader;
import io.questdb.cairo.lv.LiveViewStateStore;
import io.questdb.cairo.lv.LiveViewStateStoreImpl;
import io.questdb.cairo.lv.LiveViewTableStructure;
import io.questdb.cairo.lv.NoOpLiveViewStateStore;
import io.questdb.cairo.mig.EngineMigration;
import io.questdb.cairo.mv.DependentViewGraph;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewRefreshTask;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.mv.MatViewStateStoreImpl;
import io.questdb.cairo.mv.MatViewTimerTask;
import io.questdb.cairo.mv.NoOpMatViewStateStore;
import io.questdb.cairo.pool.AbstractMultiTenantPool;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.pool.ReaderPool;
import io.questdb.cairo.pool.RecentWriteTracker;
import io.questdb.cairo.pool.ResourcePoolSupervisor;
import io.questdb.cairo.pool.SequencerMetadataPool;
import io.questdb.cairo.pool.SqlCompilerPool;
import io.questdb.cairo.pool.TableMetadataPool;
import io.questdb.cairo.pool.ViewWalWriterPool;
import io.questdb.cairo.pool.WalWriterPool;
import io.questdb.cairo.pool.WriterPool;
import io.questdb.cairo.pool.WriterSource;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AsyncWriterCommand;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.view.NoOpViewStateStore;
import io.questdb.cairo.view.ViewCompilerExecutionContext;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.view.ViewGraph;
import io.questdb.cairo.view.ViewMetadata;
import io.questdb.cairo.view.ViewState;
import io.questdb.cairo.view.ViewStateStore;
import io.questdb.cairo.view.ViewStateStoreImpl;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.cairo.wal.DefaultDurableAckRegistry;
import io.questdb.cairo.wal.DefaultWalDirectoryPolicy;
import io.questdb.cairo.wal.LocalDurabilityPolicy;
import io.questdb.cairo.wal.LocalDurableAckRegistry;
import io.questdb.cairo.wal.DefaultWalListener;
import io.questdb.cairo.wal.DurableAckRegistry;
import io.questdb.cairo.wal.QdbrWalLocker;
import io.questdb.cairo.wal.UnsupportedWalTxnTypeHandler;
import io.questdb.cairo.wal.ViewWalWriter;
import io.questdb.cairo.wal.WalDirectoryPolicy;
import io.questdb.cairo.wal.WalGroupCommitFlushQueue;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalEventReader;
import io.questdb.cairo.wal.WalListener;
import io.questdb.cairo.wal.WalLocker;
import io.questdb.cairo.wal.WalReader;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.SequencerMetadata;
import io.questdb.cairo.wal.seq.TableSequencerAPI;
import io.questdb.cairo.wal.seq.TableTransactionLogFile;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.cairo.wal.seq.WalTxnFiberWait;
import io.questdb.cutlass.qwp.codec.QwpServerInfoProvider;
import io.questdb.cutlass.text.CopyExportContext;
import io.questdb.cutlass.text.CopyImportContext;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.ExecutionState;
import io.questdb.griffin.ExpiryPolicyVersionChangedException;
import io.questdb.griffin.ExpiryReadPolicy;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.FunctionFactoryCacheBuilder;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerFactory;
import io.questdb.griffin.SqlCompilerFactoryImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionLease;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.CreateLiveViewOperation;
import io.questdb.griffin.engine.ops.CreateMatViewOperation;
import io.questdb.griffin.engine.ops.CreateViewOperation;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.mp.ConcurrentQueue;
import io.questdb.mp.NoOpQueue;
import io.questdb.mp.Queue;
import io.questdb.mp.SCSequence;
import io.questdb.mp.Sequence;
import io.questdb.mp.SimpleWaitingLock;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.TimerShards;
import io.questdb.preferences.SettingsStore;
import io.questdb.std.BoolList;
import io.questdb.std.Chars;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.FiberLocal;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.MemoryTrackerProvider;
import io.questdb.std.Misc;
import io.questdb.std.NativeMemoryBudget;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Transient;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.MutableCharSink;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.tasks.AbstractTelemetryTask;
import io.questdb.tasks.TelemetryMatViewTask;
import io.questdb.tasks.TelemetryTask;
import io.questdb.tasks.TelemetryWalTask;
import io.questdb.tasks.WalTxnNotificationTask;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongConsumer;

import static io.questdb.griffin.CompiledQuery.*;

public class CairoEngine implements Closeable, WriterSource {
    /**
     * Runs once, on the first fatal flush failure of the engine, after the engine has fenced further writes,
     * acknowledgements, purge and CHECKPOINT CREATE, and before the failure site throws. Entry points guarded by
     * {@link #throwIfDurabilityFailed()} refuse further work with {@link CairoError}. Production
     * ({@code ServerMain}) halts the process here, without closing writers. The default handler returns: an
     * embedded engine or a test JVM keeps the fence as its stop, and the embedder closes the engine, fixes the
     * cause and constructs a new one; nothing past the failure was acknowledged, and the new engine recovers as a
     * restart does. The engine never closes itself from here, since the callback runs inside a flush, under writer
     * monitors or the sequencer lock, and a library never halts its host.
     */
    @FunctionalInterface
    public interface DurabilityFailureHandler {
        void onFailure(DurabilityFailure failure);
    }

    public static final class DurabilityFailure {
        private final int errno;
        private final String message;
        private final String operation;

        private DurabilityFailure(int errno, String operation, String message) {
            this.errno = errno;
            this.operation = operation;
            this.message = message;
        }

        @TestOnly
        public int getErrno() {
            return errno;
        }

        @TestOnly
        public String getMessage() {
            return message;
        }

        @TestOnly
        public String getOperation() {
            return operation;
        }

        @Override
        public String toString() {
            return "operation=" + operation + ", errno=" + errno + ", message=" + message;
        }
    }

    public static final String REASON_BUSY_READER = "busyReader";
    public static final String REASON_BUSY_SEQUENCER_METADATA_POOL = "busySequencerMetaPool";
    public static final String REASON_BUSY_TABLE_READER_METADATA_POOL = "busyTableReaderMetaPool";
    public static final String REASON_CHECKPOINT_IN_PROGRESS = "checkpointInProgress";
    public static final String REASON_TABLE_EXISTS = "table exists";
    private static final long LOCK_ALL_RETRY_MAX_SLEEP_MILLIS = 32;
    private static final Log LOG = LogFactory.getLog(CairoEngine.class);
    // Every engine between construction and close: a failed flush is told to the engines whose files facade ran it.
    private static final CopyOnWriteArrayList<CairoEngine> LIVE_ENGINES = new CopyOnWriteArrayList<>();
    // Hard cap on TableReferenceOutOfDateException recompile retries in execute(). A
    // healthy table converges in 1-2 retries; an unbounded loop here turns a permanent
    // metadata/token mismatch into a silent infinite hang (see PR #7031 CI timeout).
    private static final int MAX_EXECUTE_RETRIES = 1000;
    private static final int MAX_SLEEP_MILLIS = 250;
    // Bounds the partition compaction requests waiting on PartitionCompactionScanJob; a requester finding it full
    // retries on its own schedule.
    private static final int PARTITION_COMPACTION_REQUEST_QUEUE_CAPACITY = 256;
    private static final FiberLocal<ObjList<LiveViewInstance>> tlInvalidateSink = new FiberLocal<>(ObjList::new);
    private static final FiberLocal<StringSink> tlInvalidationReasonSink = new FiberLocal<>(StringSink::new);
    private static final FiberLocal<MatViewRefreshTask> tlMatViewRefreshTask = new FiberLocal<>(MatViewRefreshTask::new);
    // Fences client commits against the PRIMARY-to-REPLICA role flip. Commit/DDL paths
    // (TableUpdateDetails.commit/closeNoLock/releaseWriter, the /exec and pg-wire executor
    // commits, the ILP-UDP flush) hold the READ side while re-checking read-only mode and
    // calling writerAPI.commit(); the role-flip path in EntCairoEngine holds the WRITE side
    // around the REPLICA flag publish only. Read/read concurrency restores N-way commit
    // throughput across tables and protocols; the read/write exclusion is the invariant that
    // keeps a commit from slipping through the gate-read and landing on a demoting node. The
    // write side is never held across drainWriterPool. A plain OSS deployment that never flips
    // role only pays one carrier-local lookup and an uncontended read acquire, so no separate
    // "no flip path" gate is needed.
    // Test seam: when non-null, fireRoleSwitchMintObserver() runs this hook at an externalization that
    // mints replicated state, so a witness can pause the externalization there and interleave a
    // concurrent PRIMARY-to-REPLICA demote deterministically (without host load). It fires from two
    // kinds of sites, on BOTH the fenced and the unfenced tree, so a witness that arms this one seam
    // trips whether or not the role-switch fence wraps the externalization:
    //   1. Inside the role-switch read-lock hold of the parse-time DDL fences (TRUNCATE truncateSoft,
    //      RENAME TABLE, ALTER VIEW ... AS, ALTER TABLE ... SET STORAGE POLICY / SET TYPE) and the
    //      ENT replicated-write / mat-view fences. These mints externalize inside compile() and never
    //      reach OperationDispatcher.
    //   2. At the OperationDispatcher externalization site BEFORE its read-lock acquire (the WAL
    //      UPDATE / ALTER inline-apply and async-enqueue paths), so a reverted/absent dispatcher fence
    //      still fires the observer rather than degrading the witness to a timing-only sleep window.
    // A paused witness either blocks the demote behind the read hold or expires its tryLock budget,
    // exercising the demote race deterministically. Null in production (the default): every fire-site is
    // a single static volatile read with no side effect when no test installed a hook.
    @TestOnly
    private static volatile Runnable roleSwitchMintObserver;
    protected final CairoConfiguration configuration;
    private final AtomicLong asyncCommandCorrelationId = new AtomicLong();
    private final BackupSeqPartLock backupSeqPartLock = new BackupSeqPartLock();
    private final DatabaseCheckpointAgent checkpointAgent;
    private final CopyExportContext copyExportContext;
    private final CopyImportContext copyImportContext;
    private final ConcurrentHashMap<TableToken> createTableLock = new ConcurrentHashMap<>();
    private final DataID dataID;
    private final ReentrantReadWriteLock deltaSwitchFenceLock = new ReentrantReadWriteLock();
    private final DependentViewGraph dependentViewGraph;
    private final AtomicReference<DurabilityFailure> durabilityFailure = new AtomicReference<>();
    private final FunctionFactoryCache ffCache;
    private final LiveViewCheckpointPurgeState liveViewCheckpointPurgeState = new LiveViewCheckpointPurgeState();
    private final LiveViewRegistry liveViewRegistry = new LiveViewRegistry();
    // Bumped by every setLocalDurabilityPolicy(), after the new policy is published. A TableWriter compares it
    // with the version it last reconciled its adaptive durable-epoch anchor against, so it re-checks the anchor
    // after any role change, including a demote and promote that both land between two of its apply batches.
    private final AtomicLong localDurabilityPolicyVersion = new AtomicLong();
    private final Queue<MatViewTimerTask> matViewTimerQueue;
    private final MessageBusImpl messageBus;
    private final Metrics metrics;
    private final AtomicLong nextLiveViewLifecycleIdentity = new AtomicLong(1);
    private final PartitionCompactionRequestQueue partitionCompactionRequestQueue = new PartitionCompactionRequestQueue(PARTITION_COMPACTION_REQUEST_QUEUE_CAPACITY);
    private final PartitionOverwriteControl partitionOverwriteControl = new PartitionOverwriteControl();
    // Tables, by directory name, that a writer has opened in this process; see isPartitionPurgeSafe().
    private final ConcurrentHashMap<TableToken> partitionPurgeSafeTables = new ConcurrentHashMap<>();
    private final QueryRegistry queryRegistry;
    private final ReaderPool readerPool;
    private final RecentWriteTracker recentWriteTracker;
    // The role-switch lock tracks read nesting by logical execution, so a fiber can re-enter after
    // migration without queueing behind a writer that is waiting for its outer read hold.
    private final RoleSwitchReadWriteLock roleSwitchLock = new RoleSwitchReadWriteLock();
    private final Lock roleSwitchReadLock = roleSwitchLock.readLock();
    private final Lock roleSwitchWriteLock = roleSwitchLock.writeLock();
    private final SqlExecutionContext rootExecutionContext;
    private final TxnScoreboardPool scoreboardPool;
    private final SequencerMetadataPool sequencerMetadataPool;
    private final SymbolMapCachePool symbolMapCachePool;
    private final TableDiskSizeCache tableDiskSizeCache;
    private final TableFlagResolver tableFlagResolver;
    private final IDGenerator tableIdGenerator;
    private final TableMetadataPool tableMetadataPool;
    private final TableSequencerAPI tableSequencerAPI;
    private final ObjList<Telemetry<? extends AbstractTelemetryTask>> telemetries;
    private final Telemetry<TelemetryTask> telemetry;
    private final Telemetry<TelemetryMatViewTask> telemetryMatView;
    private final Telemetry<TelemetryWalTask> telemetryWal;
    private final TimerShards timerShards;
    // initial value of unpublishedWalTxnCount is 1 because we want to scan for non-applied WAL transactions on startup
    private final AtomicLong unpublishedWalTxnCount = new AtomicLong(1);
    private final ViewGraph viewGraph;
    private final ViewWalWriterPool viewWalWriterPool;
    private final SimpleWaitingLock walPurgeJobLock = new SimpleWaitingLock();
    private final WalWriterPool walWriterPool;
    private final WriterPool writerPool;
    private volatile boolean closing;
    // volatile: configReloader is reassigned by EntCairoEngine.switchRole on the lifecycle
    // thread and read by SqlCompilerImpl, GenericDropOperation, WriterPool, WalWriterPool,
    // CopyImportTask on worker threads; no implicit fence between writer and readers.
    private volatile @NotNull ConfigReloader configReloader = new ConfigReloader() {
        @Override
        public boolean reload() {
            return false;
        }

        @Override
        public void unwatch(long watchId) {

        }

        @Override
        public long watch(Listener listener) {
            return WatchRegistry.UNREGISTERED;
        }
    }; // no-op
    // volatile: ddlListener is reassigned by EntCairoEngine.switchRole on the lifecycle thread
    // (DefaultDdlListener.INSTANCE on REPLICA, EntDdlListener instance on PRIMARY) and read by
    // SqlCompilerImpl on worker threads. Matches the sibling volatile durableAckRegistry.
    private volatile @NotNull DdlListener ddlListener = DefaultDdlListener.INSTANCE;
    // The standalone/test-engine default only fences the engine; handleDataSyncFailure still throws a
    // CairoError if this callback returns. ServerMain installs the production hard-halt callback.
    private volatile @NotNull DurabilityFailureHandler durabilityFailureHandler = failure -> {
    };
    // The constructor sets it to a LocalDurableAckRegistry, which needs `this`; Enterprise replaces it through
    // setDurableAckRegistry.
    private volatile @NotNull DurableAckRegistry durableAckRegistry;
    private FrameFactory frameFactory;
    private volatile boolean isCompleteInitDone;
    private boolean isSqlExecutionCooperativePollingEnabled;
    private @NotNull LiveViewStateStore liveViewStateStore = NoOpLiveViewStateStore.INSTANCE;
    // volatile: a test thread arms these while createLiveView reads them on a worker thread.
    private volatile @Nullable Runnable liveViewCreateRollbackAfterResetHook;
    private volatile @Nullable Runnable liveViewCreateRollbackBeforeFenceHook;
    // Governs the adaptive durable epoch on the apply side (ApplyWal2TableJob.maybeAdvanceDurableEpoch).
    // ALWAYS_ON unless Enterprise installs REPLICA_SKIP while the node is a live replica. Role changes swap it on
    // the lifecycle thread and apply workers read it, hence volatile.
    private volatile @NotNull LocalDurabilityPolicy localDurabilityPolicy = LocalDurabilityPolicy.ALWAYS_ON;
    private @NotNull MatViewStateStore matViewStateStore = NoOpMatViewStateStore.INSTANCE;
    // Lazily initialized on first call to getMemoryTrackerProvider(), because the
    // FactoryProvider that produces it is not bound until config.init(engine, ...)
    // runs, which is *after* the engine constructor returns.
    private volatile MemoryTrackerProvider memoryTrackerProvider;
    // volatile: assigned by completeInit() on the orchestrator thread, read by worker threads
    // and hydration threads; volatile ensures safe cross-thread publication after completeInit.
    private volatile MetadataCache metadataCache;
    private volatile Runnable recentWriteTrackerHydrationCallback;
    // volatile: see metadataCache comment above.
    private volatile SettingsStore settingsStore;
    // volatile: see metadataCache comment above.
    private volatile SqlCompilerPool sqlCompilerPool;
    // volatile: see metadataCache comment above.
    private volatile TableNameRegistry tableNameRegistry;
    private volatile Runnable viewCompileHolderLookupCallback;
    private volatile Runnable viewCompileHolderScanCallback;
    private volatile Runnable viewCompileRetryCallback;
    private @NotNull ViewStateStore viewStateStore = NoOpViewStateStore.INSTANCE;
    private @NotNull WalDirectoryPolicy walDirectoryPolicy = DefaultWalDirectoryPolicy.INSTANCE;
    // volatile: walListener is reassigned by PrimaryRoleState.openLoops on the lifecycle thread
    // and read by TableSequencerImpl and TableSequencerAPI on sequencer/apply threads; no
    // implicit fence between writer and readers.
    private volatile @NotNull WalListener walListener = DefaultWalListener.INSTANCE;
    private @NotNull WalLocker walLocker;
    // WAL writers whose last commit still awaits its device flush, under a group-commit window above 0. The
    // WalPurgeJob flusher sweeps it, so an idle writer's last commit becomes durable within the window. Empty
    // when the window is 0.
    private final WalGroupCommitFlushQueue walGroupCommitFlushQueue = new WalGroupCommitFlushQueue();

    public CairoEngine(CairoConfiguration configuration) {
        this(configuration, new QdbrWalLocker());
    }

    public CairoEngine(CairoConfiguration configuration, boolean completeInit) {
        this(configuration, new QdbrWalLocker(), completeInit);
    }

    public CairoEngine(CairoConfiguration configuration, @NotNull WalLocker walLocker) {
        this(configuration, walLocker, true);
    }

    /**
     * Three-argument constructor that holds the substantive initialization body.
     * <p>
     * When {@code completeInit} is {@code false}, construction stops after
     * {@link DataID#open(CairoConfiguration)} -- the fields
     * {@code tableNameRegistry}, {@code metadataCache}, {@code sqlCompilerPool},
     * and {@code settingsStore} are {@code null}. The caller MUST invoke
     * {@link #completeInit()} before using those fields.
     * <p>
     * The back-compat one-arg and two-arg constructors delegate here with
     * {@code completeInit=true} so all existing call sites are unaffected.
     */
    public CairoEngine(CairoConfiguration configuration, @NotNull WalLocker walLocker, boolean completeInit) {
        this(configuration, walLocker, completeInit, failure -> {
        });
    }

    public CairoEngine(
            CairoConfiguration configuration,
            @NotNull WalLocker walLocker,
            boolean completeInit,
            @NotNull DurabilityFailureHandler durabilityFailureHandler
    ) {
        this.durabilityFailureHandler = durabilityFailureHandler;
        try {
            this.walLocker = walLocker;
            this.ffCache = new FunctionFactoryCache(configuration, getFunctionFactories());
            this.tableFlagResolver = newTableFlagResolver(configuration);
            this.configuration = configuration;
            LIVE_ENGINES.add(this);
            this.copyImportContext = new CopyImportContext(this, configuration);
            this.copyExportContext = new CopyExportContext(this);
            this.tableSequencerAPI = new TableSequencerAPI(this, configuration);
            this.durableAckRegistry = new LocalDurableAckRegistry(this);
            // Timer waits run independently of worker pools.
            this.timerShards = new TimerShards(
                    configuration.getTimerShardCount(),
                    "questdb-timer",
                    LOG
            );
            this.timerShards.start();
            this.messageBus = new MessageBusImpl(configuration);
            this.metrics = configuration.getMetrics();
            // Message bus and metrics must be initialized before the pools.
            this.recentWriteTracker = new RecentWriteTracker(configuration.getRecentWriteTrackerCapacity());
            this.writerPool = new WriterPool(configuration, this, recentWriteTracker);
            // The adaptive durable-epoch pin outlives any pooled scoreboard instance: see restoreEpochPin().
            this.scoreboardPool = new TxnScoreboardPoolV2(configuration, this::restoreEpochPin);
            this.symbolMapCachePool = new SymbolMapCachePool(new NativeMemoryBudget(configuration.getSymbolCacheMaxSize()));
            this.readerPool = new ReaderPool(configuration, scoreboardPool, symbolMapCachePool, messageBus, partitionOverwriteControl);
            this.sequencerMetadataPool = new SequencerMetadataPool(configuration, this);
            this.tableMetadataPool = new TableMetadataPool(configuration);
            this.walWriterPool = new WalWriterPool(configuration, this);
            this.viewWalWriterPool = new ViewWalWriterPool(configuration, this);
            this.telemetry = createTelemetry(TelemetryTask.TELEMETRY, configuration);
            this.telemetryWal = createTelemetry(TelemetryWalTask.WAL_TELEMETRY, configuration);
            this.telemetryMatView = createTelemetry(TelemetryMatViewTask.MAT_VIEW_TELEMETRY, configuration);
            this.telemetries = new ObjList<>(telemetryWal, telemetryMatView);
            if (configuration.getTelemetryConfiguration().getEnabled()) {
                // This is the only one that can be switched off by the configuration
                telemetries.add(telemetry);
            }
            this.tableIdGenerator = IDGeneratorFactory.newIDGenerator(configuration, TableUtils.TAB_INDEX_FILE_NAME, 1);
            this.checkpointAgent = new DatabaseCheckpointAgent(this);
            this.queryRegistry = new QueryRegistry(configuration);
            this.rootExecutionContext = createRootExecutionContext();
            this.matViewTimerQueue = createMatViewTimerQueue();
            this.dependentViewGraph = createDependentViewGraph();
            this.viewGraph = createViewGraph();
            this.tableDiskSizeCache = createTableDiskSizeCache();
            this.frameFactory = new FrameFactory(configuration, messageBus);
            this.dataID = DataID.open(configuration);

            if (completeInit) {
                completeInit();
            }
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    public static void execute(
            SqlCompiler compiler,
            CharSequence sqlText,
            SqlExecutionContext sqlExecutionContext,
            @Nullable SCSequence eventSubSeq
    ) throws SqlException {
        CompiledQuery cq = compiler.compile(sqlText, sqlExecutionContext);
        switch (cq.getType()) {
            case CREATE_TABLE:
            case CREATE_TABLE_AS_SELECT:
            case CREATE_MAT_VIEW:
            case CREATE_VIEW:
            case CREATE_LIVE_VIEW:
            case DROP:
                assert sqlExecutionContext.getCairoEngine() == compiler.getEngine();
                try (Operation op = cq.getOperation()) {
                    assert op != null;
                    try (OperationFuture fut = op.execute(sqlExecutionContext, null)) {
                        fut.await();
                    }
                }
                break;
            case INSERT:
            case INSERT_AS_SELECT:
                insert(cq, sqlExecutionContext);
                break;
            case SELECT:
                throw SqlException.$(0, "use select()");
            default:
                try (OperationFuture future = cq.execute(eventSubSeq)) {
                    future.await();
                }
                break;
        }
    }

    public static RecordCursorFactory select(SqlCompiler compiler, CharSequence selectSql, SqlExecutionContext sqlExecutionContext) throws SqlException {
        return compiler.compile(selectSql, sqlExecutionContext).getRecordCursorFactory();
    }

    /**
     * Test seam: installs a hook fired at the replicated-state externalization sites on both the fenced
     * and the unfenced tree -- inside the parse-time DDL / replicated-write fences (within their
     * role-switch read-lock hold) and at the OperationDispatcher externalization site before its
     * read-lock acquire. Pass null to uninstall. The hook is shared across engines, so an installer must
     * scope its own pause to the statement under test. Never set outside tests -- the field defaults to
     * null and the fire-site is a no-op then.
     */
    @TestOnly
    public static void setRoleSwitchMintObserver(Runnable observer) {
        roleSwitchMintObserver = observer;
    }

    /**
     * Per-function half of {@link #validateLiveViewFactory}: rejects a window function
     * the incremental refresh path cannot drive. Extracted so the reject contract can be
     * unit-tested directly.
     * <p>
     * The {@code !supportsCheckpointState()} reject fires for real functions: an un-partitioned
     * aggregate window (e.g. {@code avg(x) OVER (ORDER BY ts ROWS ...)} with no
     * {@code PARTITION BY}) is {@link WindowFunction#ZERO_PASS} but has no partition Map to
     * snapshot, so it clears the pass-count check and is rejected here - and, lacking a
     * partition Map, it is never live-view-eligible, so this reject is permanent. A function
     * that answers {@link WindowFunction#isCheckpointStateless()} clears the same gate from the
     * other side: it has no state for the checkpoint to carry, which is a different claim from
     * having state the checkpoint cannot encode, and only the second is a reason to refuse the
     * view. The two are exclusive, so a function claiming both is refused ahead of either. The
     * partitioned ZERO_PASS aggregate frame shapes - including the full DECIMAL aggregate
     * window family - are migrated to the snapshot contract and accepted. A partitioned
     * {@code rank()} / {@code dense_rank()} whose ORDER BY key is a wide-fixed type
     * (UUID / LONG256 / DECIMAL) also reaches this reject: its chain-prefix slots restore
     * through MapValue setters that cover only narrow fixed-width types, so
     * {@code supportsCheckpointState()} stays false even though it does carry a partition Map. The
     * pass-count reject, by contrast, is
     * defensive - multi-pass / lead / percent_rank shapes compile to a cached factory and
     * are caught upstream by {@link #validateLiveViewFactory}, so no GA function reaches
     * it; a ZERO_PASS stub lacking snapshot support is the only way to exercise its wording.
     * <p>
     * A non-{@link WindowFunction#ZERO_PASS} function needs caching or a lookahead pass
     * that incremental refresh has no way to supply. A function without snapshot support
     * would make the refresh worker silently skip checkpoint writes for the whole view,
     * routing every restart and every O3 through full head-miss replay from
     * viewLowerBoundTimestamp; surfacing the gap at CREATE keeps that surprise off the
     * steady-state hot path.
     */
    public static void validateLiveViewWindowFunction(WindowFunction f, int position) throws SqlException {
        // unreachable in practice: a multi-pass / lead / percent_rank shape compiles to
        // a cached factory and is caught upstream by validateLiveViewFactory; only a
        // ZERO_PASS stub reaches here (see the javadoc). Kept as a defensive backstop.
        if (f.getPassCount() != WindowFunction.ZERO_PASS) {
            throw SqlException.$(position, "live view select may only use window functions that support incremental refresh");
        }
        if (f.supportsCheckpointState() && f.isCheckpointStateless()) {
            // Defensive: the two are exclusive dispositions, and a function claiming both
            // would be carried through the checkpoint image by one call site and skipped by
            // the next.
            throw SqlException.$(position, "live view window function ")
                    .put(f.getName())
                    .put("() declares both checkpoint state and no checkpoint state");
        }
        if (!f.supportsCheckpointState() && !f.isCheckpointStateless()) {
            throw SqlException.$(position, "live view select cannot use window function ")
                    .put(f.getName())
                    .put("(); incremental snapshot is not supported for this function yet");
        }
        if (f.checkpointFunctionIdentity() == null || f.checkpointDependency() == null) {
            throw SqlException.$(position, "live view checkpoint compiler metadata is missing for window function ")
                    .put(f.getName()).put("()");
        }
        final int fixedStateLength = f.checkpointStateFixedLength();
        if (fixedStateLength != -1
                && (fixedStateLength <= 0 || !f.supportsCheckpointState() || f.supportsCheckpointRingState())) {
            // A leaf-inlined entry is sized by the declared width, so only a whole-state, non-ring
            // function may declare one, and it must be positive.
            throw SqlException.$(position, "live view window function ")
                    .put(f.getName())
                    .put("() declares an invalid fixed checkpoint state width");
        }
    }

    /**
     * Tells the engine that owns a failed flush the moment {@link CairoException#dataSyncFailure} creates it; it
     * decides by its own commit mode ({@link #isDataSyncFailureFatal(Throwable)}). The owner is an engine whose files
     * facade is {@code ff} and whose roots hold {@code path}, so engines that share one facade object (a primary and
     * a replica in one JVM) hear only their own failures. When the path is not known, or no such engine holds it,
     * every engine on {@code ff} is told, so a stop is never lost. In production the stop halts the process here,
     * before any caller can retry the flush or lose the error.
     */
    static void recordDataSyncFailure(FilesFacade ff, @Nullable CharSequence path, CairoException failure) {
        // The snapshot iterators and the root lookups allocate, on a failure only.
        boolean isOwned = false;
        if (path != null) {
            for (CairoEngine engine : LIVE_ENGINES) {
                if (engine.configuration.getFilesFacade() == ff && engine.holdsPath(path)) {
                    isOwned = true;
                    break;
                }
            }
        }
        for (CairoEngine engine : LIVE_ENGINES) {
            if (engine.configuration.getFilesFacade() == ff
                    && (!isOwned || engine.holdsPath(path))
                    && engine.isDataSyncFailureFatal(failure)) {
                engine.poisonEngine(failure);
            }
        }
    }

    /**
     * Adds a table to the runtime hard-suspend set, excluding it from WAL apply until removed.
     * Called by {@code ALTER TABLE ... SUSPEND WAL}.
     */
    public void addWalApplySuspended(TableToken tableToken) {
        tableSequencerAPI.setHardSuspended(tableToken, true);
    }

    /**
     * Advances the live view's {@code lvConsumedSeqTxn} to {@code maxBaseSeqTxn} after
     * the LV's own WAL block has been applied to its on-disk table. The advance is
     * monotonic and persisted to {@code _lv.s} so WAL purge sees the latest floor across
     * restarts. Called by {@link io.questdb.cairo.lv.LiveViewRefreshJob} after each
     * inline apply, and again on the no-row branch when the refresh cycle walks past
     * non-DATA / all-filtered seqTxns and emits no LV WAL block. Synchronizes on the
     * instance to coordinate with the refresh worker's own {@code _lv.s} rewrites for
     * {@code lastProcessedSeqTxn} bookkeeping.
     * <p>
     * Persists the new value to {@code _lv.s} before mutating in-memory state — disk is
     * the contract with {@code WalPurgeJob}. On persist failure, throws
     * {@link CairoException}; the in-memory floor stays at the prior durable value so the
     * next apply re-attempts the advance from the same point.
     * <p>
     * The {@code blockFileWriter} and {@code path} are caller-supplied so the per-FLUSH-
     * cycle hot path can reuse a single instance instead of allocating both per call.
     * The caller retains ownership and may use them again after this method returns; the
     * method does not call {@code close()} on either.
     */
    public void advanceLiveViewConsumedSeqTxn(
            TableToken liveViewToken,
            long maxBaseSeqTxn,
            BlockFileWriter blockFileWriter,
            Path path
    ) {
        if (maxBaseSeqTxn < 0) {
            return;
        }
        LiveViewInstance instance = liveViewRegistry.getViewInstance(liveViewToken.getTableName());
        if (instance == null) {
            return;
        }
        synchronized (instance) {
            // No waitForUnfrozen() here: the only caller is the refresh worker, which holds
            // the refresh latch across the whole turn. startCheckpoint sets freezeInProgress
            // then takes-and-releases that same latch before its file copy, so the copy
            // cannot begin until this rewrite's turn releases the latch -- the handshake
            // already serialises the two. Parking on waitForUnfrozen() while holding the
            // latch would instead deadlock: startCheckpoint spins for the latch this worker
            // still holds, and only endCheckpoint (never reached) clears the freeze. This is
            // the same lock-order inversion invalidateLiveView avoids by running off-latch.
            LiveViewStateReader reader = instance.getStateReader();
            if (maxBaseSeqTxn <= reader.getLvConsumedSeqTxn()) {
                return;
            }
            // Durability rule: _lv.s is the contract with
            // WalPurgeJob; the in-memory floor must trail disk. Persist the new value first,
            // then publish in-memory. If persist fails, the in-memory value stays at the old
            // durable floor, so the next apply re-attempts the advance from the same point.
            try {
                path.of(configuration.getDbRoot()).concat(liveViewToken).concat(LiveViewState.LIVE_VIEW_STATE_FILE_NAME);
                blockFileWriter.of(path.$());
                LiveViewState.append(
                        reader.isInvalid(),
                        reader.getInvalidationReason(),
                        reader.getInvalidationTimestampUs(),
                        reader.getSubscribeFromSeqTxn(),
                        reader.getLastProcessedSeqTxn(),
                        reader.getAppliedWatermark(),
                        maxBaseSeqTxn,
                        reader.getSeedState(),
                        reader.getSeedTargetSeqTxn(),
                        blockFileWriter
                );
            } catch (Throwable t) {
                LiveViewEvent.CONSUMED_SEQTXN_PERSIST_FAILED.error(LOG).$("could not persist live view consumed seqTxn [view=").$(liveViewToken)
                        .$(", maxBaseSeqTxn=").$(maxBaseSeqTxn)
                        .$(", error=").$(t).I$();
                throw CairoException.critical(0).put("could not persist live view consumed seqTxn [view=")
                        .put(liveViewToken.getTableName()).put(", maxBaseSeqTxn=").put(maxBaseSeqTxn).put(']');
            }
            instance.setLvConsumedSeqTxn(maxBaseSeqTxn);
        }
    }

    /**
     * Advances a live view's {@code _lv.s} and in-memory instance to {@code maxBaseSeqTxn}
     * after {@code reconcileAppliedFloorAfterRestart} re-applied the view's pending LV WAL on
     * restart -- reconciling a durable floor left behind by a crash between the inline apply and
     * the trailing {@code _lv.s} persist. The steady-state advance runs through
     * {@link #advanceLiveViewConsumedSeqTxn}; this is the restart-recovery variant.
     * <p>
     * {@code maxBaseSeqTxn} is the single in-band watermark the refresh cycle fed to
     * {@code WalWriter.commitLiveView} and to {@code lastProcessedSeqTxn} /
     * {@code appliedWatermark} / {@code lvConsumedSeqTxn} in one refresh cycle, so all three
     * coincide here. Persists {@code _lv.s} before publishing in-memory, matching the
     * durability rule in {@link #advanceLiveViewConsumedSeqTxn}: the durable state never
     * sits ahead of the applied LV WAL, so a crash between apply and persist leaves a
     * trailing (never a leading) {@code _lv.s}, which a later cycle re-advances.
     * <p>
     * The only caller ({@code reconcileAppliedFloorAfterRestart}) runs while the refresh worker
     * holds the refresh latch, so the {@code startCheckpoint} latch handshake already serialises
     * this rewrite against a concurrent checkpoint copy -- no {@code waitForUnfrozen()} park is
     * needed (and parking while holding the latch would deadlock the agent against it).
     */
    public void applyLiveViewData(
            TableToken liveViewToken,
            long maxBaseSeqTxn,
            BlockFileWriter blockFileWriter,
            Path path
    ) {
        if (maxBaseSeqTxn < 0) {
            return;
        }
        LiveViewInstance instance = liveViewRegistry.getViewInstance(liveViewToken.getTableName());
        if (instance == null) {
            return;
        }
        synchronized (instance) {
            LiveViewStateReader reader = instance.getStateReader();
            if (maxBaseSeqTxn <= reader.getLastProcessedSeqTxn()) {
                return;
            }
            // Never move a slot backwards. Each of these advances independently and
            // lvConsumedSeqTxn legitimately runs AHEAD of lastProcessedSeqTxn in steady state
            // (advanceLiveViewConsumedSeqTxn produces exactly that), so stamping all three with
            // maxBaseSeqTxn would regress it on every such restart and make WalPurgeJob re-retain
            // the base segments in (maxBaseSeqTxn, lvConsumedSeqTxn] again.
            final long appliedWatermark = Math.max(maxBaseSeqTxn, reader.getAppliedWatermark());
            final long lvConsumedSeqTxn = Math.max(maxBaseSeqTxn, reader.getLvConsumedSeqTxn());
            try {
                path.of(configuration.getDbRoot()).concat(liveViewToken).concat(LiveViewState.LIVE_VIEW_STATE_FILE_NAME);
                blockFileWriter.of(path.$());
                LiveViewState.append(
                        reader.isInvalid(),
                        reader.getInvalidationReason(),
                        reader.getInvalidationTimestampUs(),
                        reader.getSubscribeFromSeqTxn(),
                        maxBaseSeqTxn, // lastProcessedSeqTxn
                        appliedWatermark,
                        lvConsumedSeqTxn,
                        reader.getSeedState(),
                        reader.getSeedTargetSeqTxn(),
                        blockFileWriter
                );
            } catch (Throwable t) {
                LiveViewEvent.REPLICA_STATE_PERSIST_FAILED.error(LOG).$("could not persist live view state on replica apply [view=").$(liveViewToken)
                        .$(", maxBaseSeqTxn=").$(maxBaseSeqTxn)
                        .$(", error=").$(t).I$();
                throw CairoException.critical(0).put("could not persist live view state on replica apply [view=")
                        .put(liveViewToken.getTableName()).put(", maxBaseSeqTxn=").put(maxBaseSeqTxn).put(']');
            }
            instance.setLastProcessedSeqTxn(maxBaseSeqTxn);
            instance.setAppliedWatermark(appliedWatermark);
            instance.setLvConsumedSeqTxn(lvConsumedSeqTxn);
        }
    }

    public void applyTableRename(TableToken token, TableToken updatedTableToken) {
        if (updatedTableToken.isMatView() && dependentViewGraph.getViewDefinition(updatedTableToken) == null) {
            throw CairoException.nonCritical().put("materialized view has not been registered yet [name=").put(updatedTableToken.getTableName()).put(']');
        }
        updatedTableToken = tableNameRegistry.rename(token.getTableName(), updatedTableToken.getTableName(), token);
        if (token.isWal()) {
            tableSequencerAPI.applyRename(updatedTableToken);
        }
        if (updatedTableToken.isMatView()) {
            dependentViewGraph.updateToken(updatedTableToken);
        }
        if (updatedTableToken.isLiveView()) {
            // A live view is renamed only by the replication apply path: a downloaded view whose
            // real name was taken registers under a pending temp name and moves here once the name
            // frees up. The LV registry is keyed BY NAME, so without the re-key the instance stays
            // reachable only under the dead name - a later drop's removeView(realName) misses it,
            // so it is never marked dropped, never fenced and never freed, while WalPurgeJob keeps
            // clamping the base WAL floor to its frozen lvConsumedSeqTxn for the life of the
            // process. The dependents graph is re-keyed in the same pass because TableToken.equals
            // compares the name too.
            final LiveViewInstance renamed = liveViewRegistry.renameView(token.getTableName(), updatedTableToken);
            if (renamed != null && renamed.getDefinition() != null) {
                dependentViewGraph.updateLiveViewToken(updatedTableToken, renamed.getDefinition().getBaseTableName());
            }
        } else {
            // The renamed object is somebody's base table. The primary's SQL rename invalidates
            // dependent live views ("base table rename"), and _lv.s never replicates, so a replica
            // that skipped this would keep serving an ACTIVE view whose definition still pins the
            // pre-rename base - permanently diverging from the primary's invalid one. Skip the
            // pending-temp-name resolution EntCheckWalTransactionsJob and registerTable drive:
            // that rename publishes a newly downloaded table under its real name for the first
            // time, so nothing was ever derived from the temp name.
            if (TableUtils.isFinalTableName(token.getTableName(), configuration.getTempRenamePendingTablePrefix())) {
                invalidateLiveViewsForBaseTable(token, "base table rename");
            }
        }
        enqueueCompileView(token);
        enqueueCompileView(updatedTableToken);
    }

    public void attachReader(TableReader reader) {
        // Ignore the object close() call until attached back
        readerPool.attach(reader);
    }

    public void awaitTable(String tableName, long timeout, TimeUnit timeoutUnit) {
        awaitTxn(tableName, -1, timeout, timeoutUnit);
    }

    @TestOnly
    public void awaitTxn(String tableName, long txn, long timeout, TimeUnit timeoutUnit) {
        final long startTime = configuration.getMillisecondClock().getTicks();
        long maxWait = timeoutUnit.toMillis(timeout);
        int sleep = 10;

        TableToken tableToken = null;
        long seqTxn = txn;
        long writerTxn = -1;
        while (configuration.getMillisecondClock().getTicks() - startTime < maxWait) {
            if (tableToken == null) {
                try {
                    tableToken = verifyTableName(tableName);
                } catch (CairoException ex) {
                    Os.sleep(sleep);
                    sleep = Math.min(MAX_SLEEP_MILLIS, sleep * 2);
                    continue;
                }
            }

            if (tableToken != null) {
                seqTxn = seqTxn > -1 ? seqTxn : getTableSequencerAPI().getTxnTracker(tableToken).getSeqTxn();
                writerTxn = getTableSequencerAPI().getTxnTracker(tableToken).getWriterTxn();
                if (seqTxn <= writerTxn) {
                    return;
                }

                boolean isSuspended = getTableSequencerAPI().isSuspended(tableToken);
                if (isSuspended) {
                    throw CairoException.nonCritical().put("table is suspended [tableName=").put(tableName).put(']');
                }
                Os.sleep(sleep);
                sleep = Math.min(MAX_SLEEP_MILLIS, sleep * 2);
            }
        }
        throw CairoException.nonCritical()
                .put("txn timed out [table=").put(tableName)
                .put(", expectedTxn=").put(seqTxn)
                .put(", writerTxn=").put(writerTxn);
    }

    public long beginSqlExecution(
            CharSequence query,
            SqlExecutionContext executionContext,
            short compiledQueryType
    ) {
        return -1;
    }

    public void buildViewGraphs() {
        final ObjHashSet<TableToken> tableTokenBucket = new ObjHashSet<>();
        getTableTokens(tableTokenBucket, false);

        try (
                Path path = new Path();
                Path liveViewDirPath = new Path();
                BlockFileReader reader = new BlockFileReader(configuration);
                WalEventReader walEventReader = new WalEventReader(configuration);
                MemoryCMR txnMem = Vm.getCMRInstance(configuration.getBypassWalFdCache())
        ) {
            path.of(configuration.getDbRoot());
            final int pathLen = path.size();
            final MatViewStateReader matViewStateReader = new MatViewStateReader();
            for (int i = 0, n = tableTokenBucket.size(); i < n; i++) {
                final TableToken tableToken = tableTokenBucket.get(i);
                if (tableToken.isView() && TableUtils.isViewDefinitionFileExists(configuration, path, tableToken.getDirName())) {
                    try {
                        ViewDefinition viewDefinition = viewGraph.getViewDefinition(tableToken);
                        if (viewDefinition == null) {
                            viewDefinition = new ViewDefinition();
                            ViewDefinition.readFrom(
                                    viewDefinition,
                                    reader,
                                    path,
                                    pathLen,
                                    tableToken
                            );
                            if (viewGraph.addView(viewDefinition)) {
                                viewStateStore.createViewState(viewDefinition);
                                // createViewState hydrates the metadata cache from the on-disk
                                // view definition only, which carries no designated timestamp.
                                // Enqueue a compile so the view compiler job recomputes the full
                                // view metadata (including the designated timestamp) once it starts,
                                // matching how the WAL apply path registers a freshly replicated view.
                                enqueueCompileView(tableToken);
                            }
                        }
                    } catch (Throwable th) {
                        // errorW: a full log ring must not drop the only record of why the view is missing
                        final LogRecord rec = LOG.errorW().$("could not load view [view=").$(tableToken);
                        if (th instanceof CairoException ce) {
                            rec.$(", msg=").$(ce.getFlyweightMessage())
                                    .$(", errno=").$(ce.getErrno());
                        } else {
                            rec.$(", msg=").$(th.getMessage());
                        }
                        rec.I$();
                    }
                }
                if (tableToken.isMatView() && TableUtils.isMatViewDefinitionFileExists(configuration, path, tableToken.getDirName())) {
                    // Boot path: read the on-disk definition when the graph has not seen this view yet,
                    // adding it to the graph and creating its state. createState=false here so a view
                    // already present in the graph keeps its existing state -- buildViewGraphs runs once
                    // at boot before the store has any state. The load also walks the view's unapplied WAL, see
                    // loadMatViewUnappliedWal().
                    loadMatViewIntoStore(
                            matViewStateStore,
                            tableToken,
                            path,
                            pathLen,
                            reader,
                            walEventReader,
                            txnMem,
                            matViewStateReader,
                            false
                    );
                }
                if (tableToken.isLiveView()) {
                    if (TableUtils.isLiveViewDropSentinelFileExists(configuration, path, tableToken.getDirName())) {
                        // dropLiveView wrote the _lv.drop sentinel before any
                        // in-memory or on-disk teardown, then crashed.
                        // Finish the drop now so the directory does not survive
                        // and re-register as a healthy LV. Best-effort: a
                        // failure here only delays cleanup; the sentinel stays
                        // and the next start retries.
                        LiveViewEvent.DROPPED_VIEW_REAPED.info(LOG).$("reaping live view with _lv.drop sentinel [view=").$(tableToken).I$();
                        try {
                            reapLiveView(path, tableToken);
                        } catch (Throwable th) {
                            LiveViewEvent.DROPPED_VIEW_REAP_FAILED.error(LOG).$("could not reap dropped live view [view=").$(tableToken)
                                    .$(", msg=").$safe(th.getMessage()).I$();
                        }
                        continue;
                    }
                    if (!TableUtils.isLiveViewDefinitionFileExists(configuration, path, tableToken.getDirName())) {
                        // LV-typed token with no _lv on disk. TableUtils.createTable writes _lv
                        // before _txn, so a crashed CREATE cannot produce this shape: the definition
                        // is there before the directory even reports TABLE_EXISTS. What reaches here
                        // is a committed view whose _lv was lost (deleted / truncated out of band),
                        // so the reap below drops its data too. That is the deliberate trade: an LV
                        // with no definition cannot be loaded, refreshed or recreated under its own
                        // name, and leaving it strands the directory as an undroppable zombie.
                        // Best-effort: a failure here only delays cleanup.
                        LiveViewEvent.HALF_CREATED_VIEW_REAPED.info(LOG).$("reaping half-created live view [view=").$(tableToken).I$();
                        try {
                            reapLiveView(path, tableToken);
                        } catch (Throwable th) {
                            LiveViewEvent.HALF_CREATED_VIEW_REAP_FAILED.error(LOG).$("could not reap half-created live view [view=").$(tableToken)
                                    .$(", msg=").$safe(th.getMessage()).I$();
                        }
                        continue;
                    }
                    if (!configuration.isLiveViewRefreshEnabled()) {
                        // No LiveViewRefreshJob will run - the feature is off, or the dedicated
                        // refresh pool has no workers - so nothing would advance this view's
                        // watermarks. Reap above regardless (pure cleanup), but do NOT register an
                        // instance: WalPurgeJob clamps the base WAL floor to every registered view's
                        // lvConsumedSeqTxn, so an unattended one would pin the base WAL at its
                        // genesis watermark forever while the base keeps ingesting.
                        //
                        // Not registering costs less than it looks. The view stays on disk and
                        // stays queryable - LiveViewRecordCursorFactory falls back to the plain
                        // disk cursor when the registry has no instance - it only drops out of
                        // live_views() and loses its in-memory tier. When the pool comes back the
                        // view resumes, re-deriving from the applied base table if the base WAL it
                        // owed itself has been purged meanwhile (see
                        // LiveViewRefreshJob.rederiveFromAppliedBaseAfterWalLoss); that recovery is
                        // graceful, not an invalidation.
                        //
                        // Read-only is deliberately NOT part of the predicate: a replica runs no
                        // refresh job either, but it follows the replicated on-disk tier and needs
                        // its instances registered for reads and for a later promote. It creates no
                        // WalPurgeJob at all, so there is no floor to release there.
                        continue;
                    }
                    try {
                        if (liveViewRegistry.getViewInstance(tableToken.getTableName()) == null) {
                            final GenericRecordMetadata metadata;
                            try (TableReaderMetadata readerMetadata = new TableReaderMetadata(configuration, tableToken)) {
                                readerMetadata.loadMetadata();
                                metadata = GenericRecordMetadata.copyOfNew(readerMetadata);
                            }
                            final TableToken baseTableToken = tableNameRegistry.getTableToken(
                                    LiveViewDefinition.readBaseTableName(reader, path, pathLen, tableToken)
                            );
                            final boolean baseTableExists = baseTableToken != null && !tableNameRegistry.isTableDropped(baseTableToken);
                            LiveViewDefinition definition = LiveViewDefinition.readFrom(
                                    reader,
                                    path,
                                    pathLen,
                                    tableToken,
                                    baseTableToken,
                                    metadata
                            );
                            // The dedup flags come from the table's own _meta, not the
                            // configuration: a view CREATEd with the identity keeps it however the
                            // switch moves afterwards.
                            LiveViewInstance instance = new LiveViewInstance(
                                    definition,
                                    tableToken,
                                    nextLiveViewLifecycleIdentity(),
                                    metadata.getTimestampIndex() > -1
                                            && metadata.isDedupKey(metadata.getTimestampIndex()),
                                    dedupKeyColumnIndexOf(metadata)
                            );
                            // _lv is written before _txn and _lv.s after it, so a definition with no
                            // state is the shape a CREATE that crashed mid-way leaves behind (and,
                            // equally, an _lv.s lost out of band). Either way there is no resume
                            // floor: loading with lastProcessed defaulted to -1 would re-replay the
                            // entire base table from seqTxn 0. Refuse the load - the outer catch
                            // surfaces it as a droppable state_unreadable stub, which is what a
                            // half-created view should look like to an operator.
                            if (!TableUtils.isLiveViewStateFileExists(configuration, path, tableToken.getDirName())) {
                                throw CairoException.critical(0)
                                        .put("live view state file missing alongside committed definition [view=")
                                        .put(tableToken.getTableName()).put(']');
                            }
                            path.of(configuration.getDbRoot()).concat(tableToken).concat(LiveViewState.LIVE_VIEW_STATE_FILE_NAME);
                            LiveViewStateReader stateReader = new LiveViewStateReader();
                            boolean tornStateRecovered = false;
                            try {
                                reader.of(path.$());
                                stateReader.of(reader, tableToken);
                            } catch (Exception stateEx) {
                                if (stateEx instanceof CairoException ce
                                        && ce.getErrno() == CairoException.LV_FILE_VERSION_UNSUPPORTED) {
                                    // A too-new state format is not corruption; let the outer
                                    // catch surface it as version_unsupported.
                                    throw ce;
                                }
                                // The _lv.s is torn / corrupt, but the _lv table data and the
                                // checkpoint timeline are intact. The read fails in two shapes: a
                                // CairoException (a non-version read error), or a plain runtime
                                // exception thrown while decoding garbage bytes at a bad offset
                                // (e.g. IndexOutOfBounds). Both mean the same thing here, so catch
                                // Exception and treat any non-version failure as torn. (Errors such
                                // as OOM still propagate.) Every lost durable watermark is a base
                                // seqTxn, and they track the applied point together (see
                                // LiveViewRefreshJob.finishLeadRefresh / tryRestoreFromTimeline), so
                                // reconstruct them from the last applied LIVE_VIEW_DATA block
                                // recorded in the LV's own WAL sequencer log. If that is gone too
                                // (purged / unreadable), there is no safe resume floor - registering
                                // ACTIVE with a too-low floor would replay the base from the start
                                // and duplicate rows - so fall back to a droppable state_unreadable
                                // stub.
                                final int stateErrno;
                                final CharSequence stateMsg;
                                if (stateEx instanceof CairoException cairoEx) {
                                    stateErrno = cairoEx.getErrno();
                                    stateMsg = cairoEx.getFlyweightMessage();
                                } else {
                                    stateErrno = 0;
                                    stateMsg = stateEx.getMessage();
                                }
                                final long appliedFloor = readLiveViewAppliedMaxBaseSeqTxn(tableToken);
                                if (appliedFloor < 0) {
                                    LiveViewEvent.STATE_UNREADABLE_NO_FLOOR.error(LOG).$("live view state unreadable and no recoverable floor, surfacing as state_unreadable [view=")
                                            .$(tableToken)
                                            .$(", errno=").$(stateErrno)
                                            .$(", msg=").$safe(stateMsg)
                                            .I$();
                                    registerLiveViewStubIfAbsent(tableToken, LiveViewLifecycleState.STATE_UNREADABLE);
                                    continue;
                                }
                                LiveViewEvent.STATE_UNREADABLE_RECOVERING_FLOOR.info(LOG).$("live view state unreadable, recovering durable floor from applied WAL [view=")
                                        .$(tableToken)
                                        .$(", appliedMaxBaseSeqTxn=").$(appliedFloor)
                                        .$(", errno=").$(stateErrno)
                                        .$(", msg=").$safe(stateMsg)
                                        .I$();
                                // clear() defaults seedState to ACTIVE. A view torn
                                // mid-seed therefore recovers as ACTIVE and resumes the
                                // forward (incremental) drain from the applied floor with
                                // correct results; an unfinished seed sweep does not
                                // resume, so historical rows it had not yet swept can be
                                // missing. That is a narrow corruption-during-seed case
                                // and still strictly better than an undroppable zombie.
                                stateReader.clear();
                                stateReader.setSubscribeFromSeqTxn(appliedFloor)
                                        .setLastProcessedSeqTxn(appliedFloor)
                                        .setAppliedWatermark(appliedFloor)
                                        .setLvConsumedSeqTxn(appliedFloor);
                                tornStateRecovered = true;
                            }
                            instance.initFromState(stateReader);
                            // A persisted invalidation always wins — the original reason is more
                            // specific (base drop vs base rename vs schema change), so we only
                            // synthesize "base table does not exist" when nothing was persisted.
                            if (!instance.isInvalid()) {
                                long nowUs = configuration.getMicrosecondClock().getTicks();
                                if (!baseTableExists && isReadOnlyMode()) {
                                    // Read-only replica: the LV can download/register before its base
                                    // (object-store ordering). Invalidating is terminal here (no DROP+CREATE
                                    // on a replica), so leave the token null for scanForLaggingViews to
                                    // re-resolve once the base lands. A primary keeps invalidating below.
                                    LiveViewEvent.BASE_TABLE_UNRESOLVED_ON_READ_ONLY_NODE.info(LOG).$("live view base table not yet resolved on read-only node, deferring to runtime heal [table=")
                                            .$safe(definition.getBaseTableName())
                                            .$(", view=").$(tableToken)
                                            .I$();
                                } else if (!baseTableExists) {
                                    LiveViewEvent.BASE_TABLE_MISSING.info(LOG).$("base table for live view does not exist [table=").$safe(definition.getBaseTableName())
                                            .$(", view=").$(tableToken)
                                            .I$();
                                    instance.markInvalid("base table does not exist", nowUs);
                                } else if (!baseTableToken.isWal() || baseTableToken.isDelta()) {
                                    LiveViewEvent.BASE_TABLE_NOT_WAL.info(LOG).$("base table for live view is not WAL table [table=").$safe(definition.getBaseTableName())
                                            .$(", view=").$(tableToken)
                                            .I$();
                                    instance.markInvalid(baseTableToken.isDelta() ? "live views are not supported on Delta tables" : "base table is not WAL table", nowUs);
                                }
                            }
                            if (tornStateRecovered) {
                                // Rewrite the torn _lv.s from the reconstructed state (now also
                                // reflecting any base-existence invalidation above) so a later
                                // restart reads a valid file and takes the normal load path.
                                persistLiveViewState(tableToken, instance.getStateReader());
                            }
                            liveViewRegistry.registerView(instance);
                            // Register the LV with the shared dependents graph so
                            // orderByDependentViews honors LV-before-base ordering
                            // during DatabaseCheckpointAgent snapshots. Skipping this
                            // would deadlock the snapshot agent on multi-LV chains
                            // over the same base.
                            dependentViewGraph.addLiveView(tableToken, definition.getBaseTableName());
                            liveViewStateStore.registerBaseTable(definition.getBaseTableName());
                            // Publish the durable timeline's generation-based WAL
                            // floor before any purge job can race startup recovery.
                            // The refresh worker re-opens the same bounded-selected
                            // generation and pins it while choosing/restoring a root.
                            // Role-agnostic: under symmetric local refresh a replica
                            // seals its own node-local timeline over its own durable
                            // output, so this boot pass reconciles what THIS node
                            // sealed before it stopped - the artefact a replica used
                            // to skip as a stale ex-primary one no longer exists.
                            // Skipping it here would leave the node with a timeline
                            // it cannot recover from and no WAL floor holding the
                            // base commits that recovery replays.
                            liveViewDirPath.of(configuration.getDbRoot())
                                    .concat(tableToken)
                                    .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
                            try {
                                final LiveViewCheckpointLifecycle.ReconcileResult reconciliation =
                                        LiveViewCheckpointLifecycle.reconcile(
                                                configuration,
                                                liveViewDirPath,
                                                tableToken.getTableId(),
                                                0,
                                                true
                                        );
                                if (reconciliation.isFormatUpgrade()) {
                                    // An older layout version, written while live views were beta:
                                    // the view rebuilds from its base table on its first refresh
                                    // and stays active and queryable until then. The older
                                    // superblock stays on disk until the rebuild retires it.
                                    // Checked ahead of isFormatBlocked(), which an upgrade refines.
                                    LiveViewEvent.STARTUP_TIMELINE_OLDER_FORMAT_REBUILDING.info(LOG).$("live view checkpoint timeline was written by an older format, rebuilding from base [view=")
                                            .$(tableToken)
                                            .$(", version=").$(reconciliation.getForeignFormatVersion())
                                            .$(", supported=").$(LiveViewCheckpointSuperblock.SLOT_FORMAT_VERSION)
                                            .I$();
                                    instance.markCheckpointUpgradeRebuildPending(reconciliation.getForeignFormatVersion());
                                    continue;
                                }
                                if (reconciliation.isFormatBlocked()) {
                                    // A newer layout version than this build implements. The
                                    // directory, rows and watermarks stay as the other build left
                                    // them; the view stays queryable and droppable, reports itself
                                    // invalid and releases its base WAL floor - see
                                    // LiveViewCheckpointRecoveryPhase.
                                    LiveViewEvent.STARTUP_TIMELINE_UNSUPPORTED_FORMAT.error(LOG).$("live view checkpoint timeline declares an unsupported format version, blocking refresh [view=")
                                            .$(tableToken)
                                            .$(", version=").$(reconciliation.getForeignFormatVersion())
                                            .$(", supported=").$(LiveViewCheckpointSuperblock.SLOT_FORMAT_VERSION)
                                            .I$();
                                    final StringSink blockedReason = Misc.getThreadLocalSink();
                                    blockedReason
                                            .put("checkpoint timeline format version ")
                                            .put(reconciliation.getForeignFormatVersion())
                                            .put(" is not supported by this build (supported version ")
                                            .put(LiveViewCheckpointSuperblock.SLOT_FORMAT_VERSION)
                                            .put("); refresh is stopped and the view's checkpoints, rows and watermarks are retained. ")
                                            .put("Start a build that implements this version to resume the view, ")
                                            .put("or DROP and re-create it to rebuild from the base rows available today");
                                    instance.markCheckpointRecoveryBlocked(blockedReason);
                                    continue;
                                }
                                if (reconciliation.isFormatReset()) {
                                    // A development build with a different
                                    // on-disk layout owned this directory.
                                    // Reconciliation removed it; the refresh
                                    // worker rebuilds derived state from the
                                    // applied base, as it would for a view
                                    // that never checkpointed.
                                    LiveViewEvent.STARTUP_CHECKPOINT_DIRECTORY_FOREIGN_FORMAT.info(LOG).$("live view checkpoint directory was written by another format, rebuilding [view=")
                                            .$(tableToken)
                                            .I$();
                                }
                                if (reconciliation.getWalPurgeFloor() >= 0) {
                                    instance.recordCheckpointTimelineWalPurgeFloor(
                                            reconciliation.getWalPurgeFloor()
                                    );
                                }
                                // The adopted generation's shape, and what the
                                // purge sweep found while walking its segment
                                // catalogue. Both stay NULL/empty when no valid
                                // slot was adopted, which is the disposition of a
                                // view that has never sealed a root. A sweep that
                                // failed counted nothing, so its counts stay NULL
                                // until the next sweep reports them.
                                if (reconciliation.getStats() != null) {
                                    instance.recordCheckpointTimelineStats(reconciliation.getStats());
                                    if (!reconciliation.isPurgeFailed()) {
                                        instance.recordCheckpointGcSweep(
                                                reconciliation.getLiveSegmentCount(),
                                                reconciliation.getObsoleteSegmentBytes()
                                        );
                                    }
                                }
                                // Publish the durable checkpoint head from the
                                // generation's base coordinate so live_views()
                                // reports a real head between restart and the
                                // first refresh tick. maxTs and stateBytes stay
                                // placeholders: they belong to the selected root,
                                // which only the refresh worker reads, under a
                                // generation pin. tryRestoreFromTimeline replaces
                                // the whole trio with the root's own values.
                                final long normalizedBaseSeqTxn =
                                        reconciliation.getNormalizedBaseSeqTxn();
                                if (normalizedBaseSeqTxn != Numbers.LONG_NULL) {
                                    instance.setHeadCheckpoint(
                                            normalizedBaseSeqTxn,
                                            normalizedBaseSeqTxn,
                                            Numbers.LONG_NULL,
                                            0L,
                                            Numbers.LONG_NULL
                                    );
                                }
                            } catch (Exception e) {
                                LiveViewEvent.STARTUP_TIMELINE_VALIDATION_FAILED.error(LOG).$("could not validate live view checkpoint timeline [view=")
                                        .$(tableToken)
                                        .$(", msg=").$safe(e.getMessage())
                                        .I$();
                            }
                        }
                    } catch (CairoException ce) {
                        if (ce.getErrno() == CairoException.LV_FILE_VERSION_UNSUPPORTED) {
                            // The on-disk _lv / _lv.s carry a newer schema this
                            // build cannot read. Surface the view in live_views()
                            // as version_unsupported instead of hiding it, so
                            // operators see it exists and why it will not load. The
                            // refresh worker never starts for the stub; the row
                            // data stays intact and DROP LIVE VIEW still works.
                            LiveViewEvent.STARTUP_FORMAT_UNSUPPORTED.error(LOG).$("live view on-disk format not supported, surfacing as version_unsupported [view=")
                                    .$(tableToken)
                                    .$(", errno=").$(ce.getErrno())
                                    .$(", msg=").$safe(ce.getFlyweightMessage())
                                    .I$();
                            registerLiveViewStubIfAbsent(tableToken, LiveViewLifecycleState.VERSION_UNSUPPORTED);
                        } else {
                            // Torn / corrupt _lv or _lv.s with no recoverable state (the
                            // definition read failed, or the _lv.s recovery above could not
                            // reconstruct a floor). Surface it as a droppable state_unreadable
                            // stub rather than silently skipping it, which would strand the
                            // directory as an invisible, undroppable zombie.
                            LiveViewEvent.STARTUP_LOAD_FAILED.error(LOG).$("could not load live view, surfacing as state_unreadable [view=").$(tableToken)
                                    .$(", errno=").$(ce.getErrno())
                                    .$(", msg=").$safe(ce.getFlyweightMessage())
                                    .I$();
                            registerLiveViewStubIfAbsent(tableToken, LiveViewLifecycleState.STATE_UNREADABLE);
                        }
                    } catch (Throwable th) {
                        if (th instanceof VirtualMachineError) {
                            // OutOfMemoryError / StackOverflowError during a load are
                            // transient resource exhaustion, not view corruption. The
                            // inner _lv.s recovery (catch Exception) already lets these
                            // propagate for that reason; the outer catch must not
                            // re-swallow them, or a boot-time OOM would mislabel a
                            // healthy view state_unreadable and mislead an operator into
                            // dropping it. A corrupt-file decode failure (an ordinary
                            // exception, or an AssertionError under -ea) still falls
                            // through to the droppable stub below.
                            throw th;
                        }
                        LiveViewEvent.STARTUP_LOAD_FAILED.error(LOG).$("could not load live view, surfacing as state_unreadable [view=").$(tableToken)
                                .$(", msg=").$safe(th.getMessage())
                                .I$();
                        registerLiveViewStubIfAbsent(tableToken, LiveViewLifecycleState.STATE_UNREADABLE);
                    }
                }
            }
        }
    }

    /**
     * Vetoes dropping a specific table outright, independently of permissions. Distinct from
     * {@code isProtected()}, which denies every kind of access: a table can be readable, writable
     * and truncatable by anyone holding the permission, yet still be one the database refuses to
     * let go of. Overridden by Enterprise for the view audit table.
     * <p>
     * Consulted on every route by which a client drops an existing <b>table</b>: {@code DROP TABLE},
     * {@code DROP ALL TABLES}, and a text import that overwrites the table. It sits on the engine
     * so that each of them can reach it, and it is not on {@link #dropTableOrViewOrMatView} itself,
     * which also drops what the engine created and has to clean up. The view, materialized view
     * and live view drops have their own statements and do not consult it: a view cannot be made
     * undroppable this way.
     */
    public void checkTableDroppable(TableToken tableToken) {
    }

    /**
     * Refuses {@code ALTER TABLE ... RESUME WAL FROM TXN} on a table whose committed transactions
     * no client may skip, whatever it is authorized to do. Resuming a suspended table from a later
     * transaction marks every transaction before it as applied, so their rows never reach the
     * table. Overridden by Enterprise for the view audit table. A plain {@code RESUME WAL} retries
     * the failed transaction and skips nothing, so it does not consult this.
     */
    public void checkTableResumableFromTxn(TableToken tableToken, int tableNamePosition) {
    }

    /**
     * Refuses {@code ALTER TABLE ... SUSPEND WAL} on a table whose WAL apply no client may stop,
     * whatever it is authorized to do. Overridden by Enterprise for the view audit table.
     */
    public void checkTableSuspendable(TableToken tableToken, int tableNamePosition) {
    }

    public void checkpointCreate(SqlExecutionCircuitBreaker circuitBreaker, boolean isIncrementalBackup) throws SqlException {
        // A checkpoint copies the tables' state, and an Enterprise incremental backup takes one without the final
        // sync(): neither may copy a state whose flush failed. checkpointRelease stays open, it only releases.
        throwIfDurabilityFailed();
        checkpointAgent.checkpointCreate(circuitBreaker, false, isIncrementalBackup);
    }

    /**
     * Recovers database from checkpoint after restoring data from a snapshot.
     */
    public final void checkpointRecover() {
        try {
            checkpointAgent.recover();
            // Startup calls this before completeInit is done, and completeInit completes the restore only after
            // adaptive recovery. A later call completes it here.
            if (isCompleteInitDone) {
                tableNameRegistry.reload();
                new RecoveryCoordinator(this).recover();
                checkpointAgent.completeRecovery();
            }
        } catch (Throwable th) {
            handleDataSyncFailure(th);
            throw th;
        }
    }

    public void checkpointRelease() throws SqlException {
        checkpointAgent.checkpointRelease();
    }

    @TestOnly
    public boolean clear() {
        checkpointAgent.clear();
        messageBus.clear();
        try (MetadataCacheWriter w = getMetadataCache().writeLock()) {
            w.clearCache();
        }
        viewGraph.clear();
        dependentViewGraph.clear();
        tableDiskSizeCache.clear();
        matViewStateStore.clear();
        matViewTimerQueue.clear();
        liveViewRegistry.clear();
        liveViewCheckpointPurgeState.clear();
        liveViewStateStore.clear();
        boolean b1 = readerPool.releaseAll();
        boolean b2 = writerPool.releaseAll();
        boolean b3 = tableSequencerAPI.releaseAll();
        boolean b4 = sequencerMetadataPool.releaseAll();
        boolean b5 = walWriterPool.releaseAll();
        boolean b6 = viewWalWriterPool.releaseAll();
        boolean b7 = tableMetadataPool.releaseAll();
        scoreboardPool.clear();
        symbolMapCachePool.clear();
        partitionCompactionRequestQueue.clear();
        partitionOverwriteControl.clear();
        frameFactory.clear();
        copyExportContext.clear();
        // Drain the per-workload memory-tracker pool so a tracker acquired in
        // a previous test does not survive as a retained native block and
        // trip the test infrastructure's leak checker.
        Misc.clear(memoryTrackerProvider);
        return b1 & b2 & b3 & b4 & b5 & b6 & b7;
    }

    @SuppressWarnings("unused")
    @TestOnly
    // this is used in replication test
    public void clearWalWriterPool() {
        walWriterPool.releaseAll();
    }

    @Override
    public void close() {
        // Every step runs even when an earlier one throws (a pooled writer's close can raise a fatal flush
        // failure): the first failure is thrown last, later ones are attached to it as suppressed.
        Throwable failure = null;
        try {
            if (timerShards != null) {
                assert closing || timerShards.size() == 0
                        : "close() reached with parked continuations but without a prior signalClose(); they will be stranded";
                try {
                    timerShards.halt();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            // Return any base-table readers pinned by an in-flight seed sweep to the
            // reader pool before it is freed below, so the pool teardown does not report
            // a still-borrowed reader as left behind. Safe here: close() runs after the
            // refresh workers have stopped, so no sweep turn is reading from them.
            // Same for a localized out-of-order repair that yielded between refresh
            // turns: it holds a pinned base reader, a live-view WAL writer carrying an
            // uncommitted replacement, and a staged temporary data segment, none of
            // which can outlive the pools below.
            try {
                liveViewRegistry.discardSuspendedRepairs();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            try {
                liveViewRegistry.freeSeedBaseReaders();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            // Free the live-view state ABOVE the pools rather than below them. Every pooled handle a
            // live view can hold - base readers, live-view WAL writers - is returned by this free, so
            // ordering it here makes the teardown correct by construction instead of resting on the
            // hand-maintained pre-release calls above. clear() already sequences it this way; adding
            // one pooled handle to LiveViewInstance would otherwise turn the old order into a
            // use-after-free that no test catches.
            failure = Misc.freeBestEffort(failure, liveViewRegistry);
            try {
                liveViewCheckpointPurgeState.clear();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            failure = Misc.freeBestEffort(failure, liveViewStateStore);
            failure = Misc.freeBestEffort(failure, sqlCompilerPool);
            failure = Misc.freeBestEffort(failure, writerPool);
            failure = Misc.freeBestEffort(failure, symbolMapCachePool);
            failure = Misc.freeBestEffort(failure, readerPool);
            failure = Misc.freeBestEffort(failure, sequencerMetadataPool);
            failure = Misc.freeBestEffort(failure, tableMetadataPool);
            failure = Misc.freeBestEffort(failure, walWriterPool);
            failure = Misc.freeBestEffort(failure, viewWalWriterPool);
            failure = Misc.freeBestEffort(failure, tableIdGenerator);
            failure = Misc.freeBestEffort(failure, messageBus);
            failure = Misc.freeBestEffort(failure, tableSequencerAPI);
            failure = Misc.freeObjListBestEffort(failure, telemetries);
            failure = Misc.freeBestEffort(failure, tableNameRegistry);
            failure = Misc.freeBestEffort(failure, checkpointAgent);
            failure = Misc.freeBestEffort(failure, metadataCache);
            failure = Misc.freeBestEffort(failure, scoreboardPool);
            failure = Misc.freeBestEffort(failure, matViewStateStore);
            failure = Misc.freeBestEffort(failure, settingsStore);
            failure = Misc.freeBestEffort(failure, frameFactory);
            failure = Misc.freeBestEffort(failure, walLocker);
            failure = Misc.freeBestEffort(failure, memoryTrackerProvider);
        } finally {
            // also when a free above throws, so a closed engine never hears a failure
            LIVE_ENGINES.remove(this);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @TestOnly
    public void closeNameRegistry() {
        tableNameRegistry.close();
    }

    /**
     * Runs the post-restore engine initialization that historically lived inside the constructor.
     * MUST be called after
     * BackupRestoreEnvelope.start() reaches READY when the orchestrator boots the engine envelope.
     * Ordering is now enforced by the lifecycle DAG (engine.hardDeps includes "backup-restore"),
     * not by sequential statement ordering as it used to be inside the constructor.
     * <p>
     * Calling twice on the same instance has undefined behavior -- fields like tableNameRegistry
     * and metadataCache would be re-assigned, leaking the previous instances. Production code
     * (the orchestrator EngineEnvelope.start() and the back-compat constructors) invoke it
     * exactly once.
     */
    public void completeInit() {
        initDataID();
        saveLastRunVersion();
        settingsStore = new SettingsStore(configuration);
        tableIdGenerator.open();
        checkpointRecover();
        // Initialize settings store after checkpoint recovery so it reads the restored file
        settingsStore.init();
        // Migrate database files.
        EngineMigration.migrateEngineTo(this, ColumnType.VERSION, ColumnType.MIGRATION_VERSION, false);
        tableNameRegistry = createTableNameRegistry(configuration, tableFlagResolver);
        tableNameRegistry.reload();
        // Adaptive recovery runs after the table registry loads, so tables are enumerable, and before any WAL
        // apply or table open. For each WAL table with a save point it restores _txn, _cv and _meta from it, and
        // WAL apply then replays (epoch.seqTxn, frontier]. Outside adaptive it removes the save point.
        new RecoveryCoordinator(this).recover();
        // Remove the restore trigger and checkpoint only after recovery: a crash before this repeats the restore.
        try {
            checkpointAgent.completeRecovery();
        } catch (Throwable th) {
            handleDataSyncFailure(th);
            throw th;
        }
        this.sqlCompilerPool = new SqlCompilerPool(this);
        if (configuration.isPartitionO3OverwriteControlEnabled()) {
            enablePartitionOverwriteControl();
        }
        this.metadataCache = new MetadataCache(this);
        this.isCompleteInitDone = true;
    }

    /**
     * Called once per SqlExecutionContextImpl construction. Engines that need per-execution
     * state attached to every execution context return an ExecutionState instance; the default
     * engine attaches nothing. Note: invoked from the engine constructor's root-context
     * creation, i.e. potentially before a subclass's own fields are initialized — overrides
     * must not read subclass state here, only capture references.
     */
    public @Nullable ExecutionState createExecutionState() {
        return null;
    }

    public @NotNull CreateTableResult createLiveView(
            CreateLiveViewOperation op,
            TableToken baseTableToken,
            SqlExecutionContext executionContext
    ) throws SqlException {
        // Defense-in-depth authorize mirroring createMatView: the compiler path
        // already authorizes, but a future direct caller cannot bypass the ACL.
        executionContext.getSecurityContext().authorizeLiveViewCreate();
        // A DEDUP base table is supported: the refresh worker routes such a view
        // onto the coupled, applied-reader path (see LiveViewRefreshJob) so it reads
        // the post-dedup base rather than the pre-dedup raw WAL. The steady-state
        // classifier re-derives dedup state each cycle from live metadata, because
        // base dedup config is mutable via ALTER ... DEDUP ENABLE/DISABLE.
        final int basePartitionBy;
        final String baseTimestampName;
        final int baseTimestampType;
        final long viewLowerBoundTimestamp;
        try (TableMetadata baseMetadata = getTableMetadata(baseTableToken)) {
            basePartitionBy = baseMetadata.getPartitionBy();
            int tsIndex = baseMetadata.getTimestampIndex();
            // unreachable in practice: the base is validated as a WAL table upstream
            // (executeCreateLiveView), and a WAL table is always partitioned with a
            // designated timestamp. Kept as a defensive backstop.
            if (tsIndex < 0) {
                throw SqlException.$(op.getBaseTableNamePosition(),
                        "live view base table must have a designated timestamp");
            }
            baseTimestampType = baseMetadata.getColumnType(tsIndex);
            baseTimestampName = Chars.toString(baseMetadata.getColumnName(tsIndex));
        }
        // viewLowerBoundTimestamp is the resolved START FROM boundary, and it is the view's
        // whole membership rule: a base row belongs to the view iff its designated timestamp
        // sits at or above the bound. The initial seed, the forward-append path and every
        // applied-base replay all apply it, so they agree on the row set by construction.
        // Each start mode resolves the bound once, here, and the view persists it:
        //
        // - NOW takes the wall-clock CREATE moment, scaled into base units via the base's
        //   driver so MICRO and NANO bases both produce a comparable value. The catalogue
        //   converts back to TIMESTAMP_MICRO at display time.
        // - An explicit timestamp parses the user's literal against the base's driver, so it
        //   keeps the base's precision.
        // - BEGINNING has no lower bound: it persists Numbers.LONG_NULL, which is
        //   Long.MIN_VALUE, so `ts >= bound` admits every row without a mode branch on the
        //   refresh hot paths. Deriving a floor from the base's minimum timestamp instead -
        //   as this used to - would wrongly reject a later O3 row back-dated below whatever
        //   the minimum happened to be at CREATE.
        final int startFromKind = op.getStartFromKind();
        final long createMomentLowerBound = ColumnType.getTimestampDriver(baseTimestampType)
                .fromMicros(configuration.getMicrosecondClock().getTicks());
        switch (startFromKind) {
            case LiveViewDefinition.START_FROM_BEGINNING:
                viewLowerBoundTimestamp = Numbers.LONG_NULL;
                break;
            case LiveViewDefinition.START_FROM_TIMESTAMP:
                viewLowerBoundTimestamp = LiveViewDefinition.parseStartFromTimestamp(
                        op.getStartFromTimestamp(),
                        baseTimestampType,
                        op.getStartFromTimestampPosition()
                );
                break;
            case LiveViewDefinition.START_FROM_NOW:
                viewLowerBoundTimestamp = createMomentLowerBound;
                break;
            default:
                // The parser requires START FROM and sets one of the three kinds; an unset
                // kind means a caller built the operation by hand and skipped the clause.
                throw SqlException.$(op.getViewNamePosition(), "live view START FROM is unset");
        }

        // compile the SELECT to validate and get metadata. The live-view-compile flag
        // suppresses indexed-symbol key extraction in WhereClauseParser so the planner
        // emits a plain FilteredRecordCursorFactory shape that the incremental refresh
        // path can handle.
        GenericRecordMetadata metadata;
        // The non-timestamp output column a sparse repair publication upserts on, or NO_KEY_COLUMN.
        // A CREATE-time schema decision: the flags stay in the view's _meta.
        int sparsePublicationKeyColumnIndex = LiveViewCheckpointOutputUniqueness.NO_KEY_COLUMN;
        // Base-column names the SELECT's filter + window inputs + designated ts
        // depend on. ApplyWal2TableJob's schema-change hook narrows invalidation
        // using this set: only changes that touch one of these columns mark the
        // view INVALID; unrelated ALTERs leave it ACTIVE.
        final ObjList<String> dependencyColumnNames = new ObjList<>();
        // Compile-time type of each dependency column, positionally parallel to
        // dependencyColumnNames. Persisted in _lv so a later ALTER COLUMN TYPE on a
        // referenced base column invalidates the view instead of re-reading the new
        // bytes through the stale compile-time stride.
        final IntList dependencyColumnTypes = new IntList();
        // Per output column, the SYMBOL cache flag the view's table is created
        // with: positionally parallel to the view's own metadata, and carrying
        // the server default for a column that does not project a base SYMBOL
        // column. See LiveViewTableStructure.
        final BoolList outputSymbolCacheFlags = new BoolList();
        for (int retryCount = 0; ; retryCount++) {
            final long initialExpiryPolicyVersion = metadataCache.getExpiryPolicyVersion();
            dependencyColumnNames.clear();
            dependencyColumnTypes.clear();
            outputSymbolCacheFlags.clear();
            try (SqlCompiler compiler = getSqlCompiler()) {
                // Arm the shared non-determinism guard for the LV body, mirroring the
                // mat-view compile (SqlCompilerImpl.compileCreateMatView). With it armed,
                // FunctionParser rejects now()/sysdate()/systimestamp()/rnd_*/etc. anywhere
                // in the SELECT - projection, WHERE filter, and window-function arguments -
                // so the view can never produce non-reproducible results that diverge on a
                // re-refresh, O3 replay, or checkpoint restore. The ANCHOR EXPRESSION is
                // covered separately by validateAnchorPurity below.
                final boolean ogAllowNonDeterministic = executionContext.allowNonDeterministicFunctions();
                final ExpiryReadPolicy previousExpiryReadPolicy = executionContext.getExpiryReadPolicy();
                final CharSequence previousMaterializingViewName = executionContext.getExpiryMaterializingViewName();
                executionContext.setLiveViewCompile(true);
                executionContext.setAllowNonDeterministicFunction(false);
                executionContext.setExpiryReadPolicy(ExpiryReadPolicy.REJECT, op.getViewName());
                CompiledQuery cq;
                try {
                    cq = compiler.compile(op.getSelectSql(), executionContext);
                } catch (SqlException e) {
                    // compile() reads the stored SELECT text alone: map its positions into the CREATE statement
                    e.setPosition(e.getPosition() + op.getSelectSqlPosition());
                    throw e;
                } catch (ImplicitCastException e) {
                    throw e.position(e.getPosition() + op.getSelectSqlPosition());
                } catch (CairoException e) {
                    // Only CairoException itself is created per throw and positioned in the SELECT text. Its
                    // subclasses carry no position of the text, and some are shared: PoolClosedException.INSTANCE
                    // and the fiber-local EntryLockedException / LimitOverflowException flyweights never reset
                    // their position, so writing one would leak into later throws.
                    if (e.getClass() == CairoException.class) {
                        e.position(e.getPosition() + op.getSelectSqlPosition());
                    }
                    throw e;
                } finally {
                    executionContext.setLiveViewCompile(false);
                    executionContext.setAllowNonDeterministicFunction(ogAllowNonDeterministic);
                    executionContext.setExpiryReadPolicy(previousExpiryReadPolicy, previousMaterializingViewName);
                }
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    final LiveViewCompiledPlan plan = validateLiveViewFactory(factory, baseTableToken, op.getViewNamePosition());
                    metadata = GenericRecordMetadata.copyOfNew(factory.getMetadata());
                    validateLiveViewTimestamp(metadata, baseTimestampName, op.getViewNamePosition());
                    validateLiveViewColumnTypes(metadata, op.getSelectColumnPositions());

                    // Resolved by the same helper the repair's uniqueness check reads, so the pair the
                    // table deduplicates on and the pair a repair proves unique always match.
                    if (configuration.isLiveViewCheckpointRepairSparsePublicationEnabled()) {
                        sparsePublicationKeyColumnIndex =
                                LiveViewCheckpointOutputUniqueness.outputKeyColumnIndex(plan);
                    }

                    // Capture each base-column name the SELECT projects. Resolving
                    // against the base table here also catches the rare case of an LV
                    // SELECT that names a column the base no longer has — better to fail
                    // CREATE early than to land an LV that's invalid on first refresh.
                    final RecordMetadata baseProjMeta = plan.getBaseScanMetadata();
                    try (MetadataCacheReader metaRO = getMetadataCache().readLock()) {
                        final CairoTable baseTable = metaRO.getTable(baseTableToken);
                        if (baseTable == null) {
                            throw CairoException.tableDoesNotExist(baseTableToken.getTableName());
                        }
                        for (int i = 0, n = baseProjMeta.getColumnCount(); i < n; i++) {
                            CharSequence colName = baseProjMeta.getColumnName(i);
                            final CairoColumn baseColumn = baseTable.getColumnQuiet(colName);
                            if (baseColumn == null) {
                                throw CairoException.critical(0)
                                        .put("live view base column not found [view=").put(op.getViewName())
                                        .put(", column=").put(colName).put(']');
                            }
                            dependencyColumnNames.add(Chars.toString(colName));
                            dependencyColumnTypes.add(baseColumn.getType());
                        }

                        // A SYMBOL column the view projects straight out of the base
                        // inherits the base column's cache flag, so a base that asked
                        // for NOCACHE does not get writer and reader caching turned
                        // back on through its view. The projection does not carry
                        // the flag
                        // (SqlCodeGenerator mints a fresh TableColumnMetadata for a
                        // SYMBOL output column), so resolve it here.
                        //
                        // Traced through the plan's nodes rather than matched by name:
                        // a live view now admits an alias and a projection on either
                        // side of the window, and `sym AS s` leaves an output column
                        // whose name no base column carries. A name match answers "not
                        // found" there and falls back to the server default, which is
                        // the direction that turns caching back on for a base that
                        // asked for NOCACHE. The trace follows the column functions and
                        // the mapping's cross index instead, so it survives the rename.
                        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                            boolean isCached = configuration.getDefaultSymbolCacheFlag();
                            if (ColumnType.isSymbol(metadata.getColumnType(i))) {
                                final int scanIndex = plan.traceOutputColumnToBaseScan(i);
                                final CairoColumn baseColumn = scanIndex < 0
                                        ? null
                                        : baseTable.getColumnQuiet(baseProjMeta.getColumnName(scanIndex));
                                if (baseColumn != null && ColumnType.isSymbol(baseColumn.getType())) {
                                    isCached = baseColumn.isSymbolCached();
                                }
                            }
                            outputSymbolCacheFlags.add(isCached);
                        }
                    }

                    // Authorize reading the base columns the view projects. CREATE LIVE VIEW
                    // never opens a cursor over the compiled factory - unlike CREATE
                    // MATERIALIZED VIEW, which does and thereby triggers the cursor-open
                    // authorizeSelect in AbstractPartitionFrameCursorFactory - so the write-side
                    // authorizeLiveViewCreate would otherwise be the only check. A principal
                    // holding live-view-create but no SELECT on the base could then read the
                    // base's columns through the view it creates. dependencyColumnNames is the
                    // base-scan read set (projection + filter columns), so this grants exactly
                    // the per-column precision the cursor-open path applies to a plain SELECT.
                    // Runs before the table is created, so a denial leaves nothing behind.
                    final SecurityContext securityContext = executionContext.getSecurityContext();
                    if (dependencyColumnNames.size() > 0) {
                        // Widen to the authorizeSelect signature; CREATE is not a hot path.
                        final ObjList<CharSequence> authorizeColumnNames = new ObjList<>(dependencyColumnNames.size());
                        for (int i = 0, n = dependencyColumnNames.size(); i < n; i++) {
                            authorizeColumnNames.add(dependencyColumnNames.getQuick(i));
                        }
                        securityContext.authorizeSelect(baseTableToken, authorizeColumnNames);
                    } else {
                        securityContext.authorizeSelectOnAnyColumn(baseTableToken);
                    }

                    // Pass 2 of the ANCHOR EXPRESSION validator. Pass 1 (AST-level rejects of subqueries,
                    // bind variables, rnd_*/now()/etc.) ran in the parser; this is the
                    // function-property half that needs the compiled tree so it can see
                    // post-constant-fold flags and runtime-state predicates per-fn.
                    // Runs at CREATE only, never at restart.
                    final LiveViewDefinition.LvAnchorSpec anchor = op.getAnchorSpec();
                    if (anchor != null && anchor.anchorExpressionSql != null) {
                        validateAnchorExpression(compiler, anchor, baseProjMeta, executionContext);
                    }
                }
            } catch (TableReferenceOutOfDateException e) {
                if (e instanceof ExpiryPolicyVersionChangedException) {
                    if (retryCount == configuration.getMaxSqlRecompileAttempts()) {
                        throw SqlException.position(0).put("too many row-expiry policy changes during live view compilation");
                    }
                    continue;
                }
                if (initialExpiryPolicyVersion == metadataCache.getExpiryPolicyVersion()) {
                    throw e;
                }
                if (retryCount == configuration.getMaxSqlRecompileAttempts()) {
                    throw SqlException.position(0).put("too many row-expiry policy changes during live view compilation");
                }
                continue;
            } catch (SqlException e) {
                if (!e.isMaterializationExpiryConflict() || initialExpiryPolicyVersion == metadataCache.getExpiryPolicyVersion()) {
                    throw e;
                }
                if (retryCount == configuration.getMaxSqlRecompileAttempts()) {
                    throw SqlException.position(0).put("too many row-expiry policy changes during live view compilation");
                }
                continue;
            }
            if (initialExpiryPolicyVersion == metadataCache.getExpiryPolicyVersion()) {
                break;
            }
            if (retryCount == configuration.getMaxSqlRecompileAttempts()) {
                throw SqlException.position(0).put("too many row-expiry policy changes during live view compilation");
            }
        }

        // Resolve PARTITION BY: PartitionBy.NONE is the "inherit" sentinel.
        final int partitionBy = LiveViewTableStructure.resolvePartitionBy(op.getPartitionBy(), basePartitionBy);

        // Capture base sequencer head. It is the upper bound of the initial seed
        // (seedTargetSeqTxn) and, one past it, the first base commit the incremental drain
        // is responsible for (subscribeFromSeqTxn). Whichever start mode the view uses, the
        // seed sweep reads the base snapshot and feeds the rows that satisfy the START FROM
        // boundary, so a pre-CREATE row above the boundary is in the view from the moment the
        // seed completes rather than appearing later when a replay happens to run.
        //
        // The tracker's writerTxn is UNINITIALIZED (-1) until CheckWalTransactionsJob
        // first sees the base table, and notifyWalTxnRepublisher resets it back to -1
        // whenever the WAL notification queue overflows. A CREATE landing in either
        // window would read -1 as the head: the view would subscribe from seqTxn 0 and
        // re-consume the base's entire committed history (WAL segments that purge may
        // already have deleted), and it would publish a -1 purge floor, which
        // WalPurgeJob reads as "no floor at all" (lvConsumed > -1). Fall back to the
        // base table's own applied seqTxn - the same value the tracker initialises
        // from - so the head is a real coordinate either way.
        long baseHeadSeqTxn = tableSequencerAPI.getTxnTracker(baseTableToken).getWriterTxn();
        if (baseHeadSeqTxn == SeqTxnTracker.UNINITIALIZED_TXN) {
            try (TableReader baseReader = getReader(baseTableToken)) {
                baseHeadSeqTxn = baseReader.getSeqTxn();
            }
        }
        final long subscribeFromSeqTxn = baseHeadSeqTxn + 1;
        // The seed exists to cover the base's pre-CREATE history, and a base with no
        // committed transaction has none: seqTxn 0 means no commit has ever landed, so the
        // snapshot the seed would scan is empty by construction and the view can start
        // ACTIVE. This is not an optimisation - it is what keeps the seed from reaching
        // forward. The sweep cannot pin a reader at an exact past seqTxn, so it scans
        // whatever the base has applied by the time its first turn runs; over an empty base
        // that snapshot would already hold the rows of any commit that landed between CREATE
        // and that turn, and the seed would swallow commits the incremental drain owns -
        // bypassing the FLUSH EVERY cadence and the in-memory tier for them. Membership is
        // unaffected either way (both paths apply the same boundary), but the drain is the
        // path that is meant to carry post-CREATE rows.
        final boolean hasBaseHistory = baseHeadSeqTxn > 0;
        final byte seedState = hasBaseHistory
                ? LiveViewState.SEED_STATE_SEEDING
                : LiveViewState.SEED_STATE_ACTIVE;
        final long seedTargetSeqTxn = hasBaseHistory
                ? baseHeadSeqTxn
                : Numbers.LONG_NULL;
        // Initial WAL purge floor this view publishes. A SEEDING view sits at
        // seedTargetSeqTxn - 1: the snapshot reader MVCC-pins everything <= the target, so
        // base WAL up to the target is not load-bearing, while one extra segment stays
        // retained for the deferred ring drain the sweep hands over to. A view that starts
        // ACTIVE owns everything from subscribeFromSeqTxn forward, so it floors at
        // subscribeFromSeqTxn - 1 (which is 0 for the empty base that put it there).
        // Clamp at 0 regardless: a raw -1 collides with the "no floor" sentinel WalPurgeJob
        // tests (lvConsumed > -1), which would let purge delete base WAL 1..K before the
        // first drain reads it. 0 pins the floor without retaining anything.
        final long initialLvConsumedSeqTxn = Math.max(0, hasBaseHistory
                ? seedTargetSeqTxn - 1
                : subscribeFromSeqTxn - 1);

        // Build the definition up front so it can ride into the sequencer
        // directory as part of table creation (SequencerMetadata.create writes
        // _lv next to _meta.0, mirroring _mv). That seq-dir copy is what
        // replicates; the table-dir _lv below is the primary's own commit marker.
        LiveViewDefinition definition = new LiveViewDefinition(
                op.getViewName(),
                op.getSelectSql(),
                op.getBaseTableName(),
                baseTableToken,
                baseTimestampType,
                op.getFlushEveryInterval(),
                op.getFlushEveryIntervalUnit(),
                op.getInMemoryInterval(),
                op.getInMemoryIntervalUnit(),
                partitionBy,
                viewLowerBoundTimestamp,
                op.getStartFromKind(),
                op.getAnchorSpec(),
                dependencyColumnNames,
                dependencyColumnTypes,
                metadata
        );
        LiveViewTableStructure struct = new LiveViewTableStructure(
                configuration,
                op.getViewName(),
                partitionBy,
                metadata,
                definition,
                outputSymbolCacheFlags,
                sparsePublicationKeyColumnIndex
        );
        if (sparsePublicationKeyColumnIndex != LiveViewCheckpointOutputUniqueness.NO_KEY_COLUMN) {
            LiveViewEvent.SPARSE_PUBLICATION_DEDUP_KEYS.info(LOG).$("live view carries sparse publication dedup keys [view=").$safe(op.getViewName())
                    .$(", timestamp=").$safe(metadata.getColumnName(metadata.getTimestampIndex()))
                    .$(", key=").$safe(metadata.getColumnName(sparsePublicationKeyColumnIndex))
                    .I$();
        }
        try (
                MemoryMARW mem = Vm.getCMARWInstance();
                BlockFileWriter blockFileWriter = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode());
                Path path = new Path()
        ) {
            // Reserve the table name and create the WAL-backed FS skeleton, but
            // hold the name lock + create lock until _lv.s and _lv land durably
            // below. The registry commit is the LV's atomic CREATE point - a
            // concurrent reader that resolves the name will get
            // "table does not exist" until commitDeferredTableNameAndRelease
            // runs, so it cannot see a half-built LV. When IF NOT EXISTS finds
            // the name taken, no deferred handoff happened, and there is
            // nothing left to finalise.
            final CreateTableResult result = createTableOrViewOrMatViewUnsecure(
                    executionContext.getSecurityContext(),
                    mem,
                    blockFileWriter,
                    path,
                    op.isIgnoreIfExists(),
                    struct,
                    false,
                    false,
                    TableUtils.TABLE_KIND_REGULAR_TABLE,
                    true
            );
            if (!result.isCreated()) {
                return result;
            }
            final TableToken liveViewToken = result.tableToken();

            // From here on, any failure must roll back the table to avoid orphan
            // LV-typed directories the startup loader skips and never reclaims.
            LiveViewInstance instance = null;
            try {
                // TableUtils.createTable already wrote the table-dir _lv (definition), BEFORE _txn -
                // see the note there. _txn is what exists() keys on, so a crash between them leaves
                // a directory the loader does not mistake for a plain WAL table.
                //
                // What is still written here is _lv.s (state), and it lands AFTER _lv. A crash in
                // that window leaves a definition with no state, which buildViewGraphs surfaces as a
                // droppable state_unreadable stub rather than loading it: without _lv.s,
                // lastProcessed would default to -1 and the next refresh would re-replay the entire
                // base table. The registry name commit below is the LV's atomic CREATE point.
                //
                // The seq-dir _lv (written above by SequencerMetadata.create) is a separate copy
                // for replication and is rolled back with the table on failure.

                // _checkpoints/ subdirectory holds the checkpoint timeline.
                // Created before _lv.s so the rollback
                // path in dropTableOrViewOrMatView below covers it; _lv stays the
                // atomic CREATE commit marker. mkdirs() is used (not mkdir()) so
                // an IF NOT EXISTS CREATE against a pre-existing LV - whose
                // directory and _checkpoints/ are already present - re-enters this
                // path idempotently rather than failing with EEXIST.
                path.of(configuration.getDbRoot()).concat(liveViewToken)
                        .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME).slash();
                if (configuration.getFilesFacade().mkdirs(path, configuration.getMkDirMode()) != 0) {
                    throw CairoException.critical(configuration.getFilesFacade().errno())
                            .put("could not create live view checkpoints directory [path=")
                            .put(path).put(']');
                }

                // write _lv.s state file with the seqTxns captured above. A view over a base
                // with history lands SEED_STATE_SEEDING plus the target seqTxn its sweep must
                // cover; over an empty base it lands ACTIVE with no target.
                path.of(configuration.getDbRoot()).concat(liveViewToken);
                blockFileWriter.of(path.concat(LiveViewState.LIVE_VIEW_STATE_FILE_NAME).$());
                LiveViewState.append(
                        false,
                        null,
                        Numbers.LONG_NULL,
                        subscribeFromSeqTxn,
                        subscribeFromSeqTxn - 1,
                        -1L,
                        initialLvConsumedSeqTxn,
                        seedState,
                        seedTargetSeqTxn,
                        blockFileWriter
                );

                // _lv is written by TableUtils.createTable, before _txn - see the note there.
                instance = new LiveViewInstance(
                        definition,
                        liveViewToken,
                        nextLiveViewLifecycleIdentity(),
                        sparsePublicationKeyColumnIndex != LiveViewCheckpointOutputUniqueness.NO_KEY_COLUMN,
                        sparsePublicationKeyColumnIndex
                );
                instance.setSubscribeFromSeqTxn(subscribeFromSeqTxn);
                instance.setLastProcessedSeqTxn(subscribeFromSeqTxn - 1);
                instance.setAppliedWatermark(-1L);
                instance.setLvConsumedSeqTxn(initialLvConsumedSeqTxn);
                instance.setSeedState(seedState);
                instance.setSeedTargetSeqTxn(seedTargetSeqTxn);
                liveViewRegistry.registerView(instance);
                dependentViewGraph.addLiveView(liveViewToken, definition.getBaseTableName());
                liveViewStateStore.registerBaseTable(definition.getBaseTableName());

                // _lv.s and _lv are now durable; in-memory registries are populated.
                // Flip the registry name as the last step so concurrent readers
                // either see a fully-built LV or no LV at all.
                commitDeferredTableNameAndRelease(liveViewToken);
            } catch (Throwable t) {
                // Best-effort rollback. Failures here just leave the orphan in place;
                // the original cause is what the operator needs to see.
                try {
                    // If we got past liveViewRegistry.registerView before failing,
                    // remove the in-memory entry so the registry does not leak the
                    // freed instance after the table-drop below succeeds. The
                    // graph-side entry is removed in the same pass so a retried
                    // CREATE does not see a stale dependent.
                    final LiveViewInstance partial = instance;
                    // registerView already published the instance to getViews, so a
                    // refresh worker may hold its latch. Free via the DROP path's
                    // latch-aware teardown, not close() (which frees off-latch and
                    // would race the worker into a UAF/leak): tryCloseIfDropped frees
                    // only if unlatched, else defers to the worker's finally hook.
                    if (partial != null) {
                        // markAsDropped takes the view's monitor, which an invalidation holds while it checks for
                        // the mark and writes _lv.s, so none writes over the teardown below.
                        partial.markAsDropped();
                        final Runnable beforeFenceHook = liveViewCreateRollbackBeforeFenceHook;
                        if (beforeFenceHook != null) {
                            beforeFenceHook.run();
                        }
                        partial.fenceRefresh();
                        liveViewCheckpointPurgeState.reset(partial.getLifecycleIdentity());
                        final Runnable afterResetHook = liveViewCreateRollbackAfterResetHook;
                        if (afterResetHook != null) {
                            afterResetHook.run();
                        }
                        partial.clearCheckpointTimelineOwnership();
                    }
                    liveViewRegistry.removeView(op.getViewName());
                    dependentViewGraph.removeLiveView(liveViewToken, op.getBaseTableName());
                    if (partial != null) {
                        partial.tryCloseIfDropped();
                    }
                } catch (Throwable rollbackErr) {
                    LiveViewEvent.PARTIAL_CREATE_UNREGISTER_FAILED.error(LOG).$("could not unregister partially-created live view [view=").$(liveViewToken)
                            .$(", error=").$(rollbackErr).I$();
                }
                try {
                    // Release _lv.s before the rollback unlinks the directory holding it. This
                    // catch runs inside the enclosing try-with-resources, so the writer is still
                    // open here; POSIX tolerates unlinking an open file, Windows refuses it and
                    // leaves an orphan directory the restart reap will not clear (it has an _lv,
                    // so the half-created arm does not fire, and there is no _lv.drop). Closing
                    // twice is safe - the underlying mapping is guarded on its page address, so
                    // the try-with-resources close below is a no-op.
                    blockFileWriter.close();
                    rollbackDeferredLiveViewCreate(path, liveViewToken);
                } catch (Throwable rollbackErr) {
                    LiveViewEvent.PARTIAL_CREATE_ROLLBACK_FAILED.error(LOG).$("could not roll back partially-created live view [view=").$(liveViewToken)
                            .$(", error=").$(rollbackErr).I$();
                }
                throw t;
            }
            return result;
        }
    }

    public @NotNull CreateTableResult createMatView(
            SecurityContext securityContext,
            MemoryMARW mem,
            BlockFileWriter blockFileWriter,
            Path path,
            boolean ifNotExists,
            CreateMatViewOperation operation,
            boolean keepLock,
            boolean inVolume
    ) {
        securityContext.authorizeMatViewCreate();
        final CreateTableResult result = createTableOrViewOrMatViewUnsecure(securityContext, mem, blockFileWriter, path, ifNotExists, operation, keepLock, inVolume, TableUtils.TABLE_KIND_REGULAR_TABLE, false);
        if (!result.isCreated()) {
            return result;
        }
        final TableToken matViewToken = result.tableToken();
        final MatViewDefinition matViewDefinition = operation.getMatViewDefinition();
        try {
            if (dependentViewGraph.addView(matViewDefinition)) {
                matViewStateStore.createViewState(matViewDefinition);
                if (!matViewDefinition.isDeferred()) {
                    matViewStateStore.enqueueIncrementalRefresh(matViewToken);
                }
            }
        } catch (CairoException e) {
            dropTableOrViewOrMatView(path, matViewToken);
            throw e;
        }
        return result;
    }

    public @NotNull TableToken createTable(
            SecurityContext securityContext,
            MemoryMARW mem,
            Path path,
            boolean ifNotExists,
            TableStructure struct,
            boolean keepLock
    ) {
        return createTable(securityContext, mem, path, ifNotExists, struct, keepLock, false, TableUtils.TABLE_KIND_REGULAR_TABLE).tableToken();
    }

    public @NotNull TableToken createTable(
            SecurityContext securityContext,
            MemoryMARW mem,
            Path path,
            boolean ifNotExists,
            TableStructure struct,
            boolean keepLock,
            int tableKind
    ) {
        return createTable(securityContext, mem, path, ifNotExists, struct, keepLock, false, tableKind).tableToken();
    }

    public @NotNull CreateTableResult createTable(
            SecurityContext securityContext,
            MemoryMARW mem,
            Path path,
            boolean ifNotExists,
            TableStructure struct,
            boolean keepLock,
            boolean inVolume,
            int tableKind
    ) {
        if (tableKind != TableUtils.TABLE_KIND_TEMP_PARQUET_EXPORT && Chars.startsWith(struct.getTableName(), configuration.getParquetExportTableNamePrefix())) {
            throw CairoException.nonCritical().put("table name cannot start with reserved prefix [tableName=").put(struct.getTableName())
                    .put(", parquetExportPrefix=").put(configuration.getParquetExportTableNamePrefix())
                    .put(']');
        }
        securityContext.authorizeTableCreate(tableKind);
        return createTableOrViewOrMatViewUnsecure(securityContext, mem, null, path, ifNotExists, struct, keepLock, inVolume, tableKind, false);
    }

    public @NotNull CreateTableResult createView(
            SecurityContext securityContext,
            MemoryMARW mem,
            BlockFileWriter blockFileWriter,
            Path path,
            boolean ifNotExists,
            CreateViewOperation operation,
            @Nullable RecordMetadata metadata
    ) {
        securityContext.authorizeViewCreate();
        final CreateTableResult result = createTableOrViewOrMatViewUnsecure(securityContext, mem, blockFileWriter, path, ifNotExists, operation, false, false, TableUtils.TABLE_KIND_REGULAR_TABLE, false);
        if (!result.isCreated()) {
            return result;
        }
        final TableToken viewToken = result.tableToken();
        final ViewDefinition viewDefinition = operation.getViewDefinition();
        try {
            if (viewGraph.addView(viewDefinition)) {
                viewStateStore.createViewState(viewDefinition, metadata);
            }
        } catch (CairoException e) {
            dropTableOrViewOrMatView(path, viewToken);
            throw e;
        }
        return result;
    }

    public ViewCompilerExecutionContext createViewCompilerContext(int workerCount) {
        return new ViewCompilerExecutionContext(this, workerCount);
    }

    // The reader will ignore close() calls until attached back.
    public void detachReader(TableReader reader) {
        readerPool.detach(reader);
    }

    public void dropLiveView(CharSequence name, SecurityContext securityContext) {
        // Stamp the _lv.drop sentinel before tearing anything down. A crash
        // between any of the steps below leaves a queryable-but-no-longer-
        // registered LV directory; the sentinel lets the startup loader tell
        // that case apart from a healthy LV and finish the drop on the next
        // start (see buildViewGraphs LV branch). The sentinel write runs first
        // so the signal is on disk before any in-memory state or on-disk file
        // mutates - ordering that holds across a process crash, but not across
        // a power loss, since nothing fsyncs the parent directory entry (see
        // TableUtils.writeLiveViewDropSentinel).
        final TableToken token = tableNameRegistry.getTableToken(name);
        if (token != null && !token.isLiveView()) {
            // dropLiveView only authorizes and only unwinds live-view state when the
            // token isLiveView(). A non-LV token would skip authorizeLiveViewDrop and
            // fall straight through to the generic, authorization-free teardown below,
            // deleting an ordinary table/view/mat view. Reject it here, before any
            // sentinel, registry or filesystem mutation, so this method can never
            // destroy a non-live-view object. SQL callers already guard the kind, but
            // the public engine API must be self-protecting.
            throw CairoException.nonCritical().put("live view name expected [name=").put(name).put(']');
        }
        if (token != null && token.isLiveView()) {
            // Defense-in-depth authorize mirroring createLiveView: the compiler path
            // already authorizes, but a future direct caller cannot bypass the ACL.
            // Runs before the sentinel so a denied drop mutates nothing.
            securityContext.authorizeLiveViewDrop(token);
            TableUtils.writeLiveViewDropSentinel(configuration, token);
        }
        // Look the instance up WITHOUT unregistering it yet. Marking dropped and fencing the
        // refresh worker must happen while the view is still registry-visible: a concurrent
        // DatabaseCheckpointAgent freeze looks the instance up by name (getViewInstance) and only
        // calls startCheckpoint() when it finds one. If removeView ran first, that lookup could
        // return null in the window before the fence completes, so the agent would skip the freeze
        // and copy _lv.s + the table data while an in-flight refresh turn is still mutating them.
        // Fencing before unregistering guarantees that a checkpoint which no longer finds the view
        // is looking at an already-quiesced refresh worker.
        LiveViewInstance instance = liveViewRegistry.getViewInstance(name);
        if (instance != null) {
            // Settle the checkpoint/drop handshake, then fence the refresh worker, both
            // before the table teardown below.
            //
            // markDroppedAndAwaitCheckpoint marks the view dropped and waits out any
            // in-progress DatabaseCheckpointAgent freeze under the instance monitor. It
            // interlocks with startCheckpoint(): a freeze already in flight makes this park
            // until endCheckpoint, so the snapshot copy of _lv / _lv.s / _meta / partition
            // data can never race the file teardown; a freeze that has not started yet
            // instead observes dropped and skips this view. Without it, fenceRefresh() only
            // quiesces the refresh worker and the drop would delete files mid-copy.
            //
            // fenceRefresh (spin-acquire+release the latch) then waits out any in-flight
            // refresh turn so the drop does not race it (LV-WAL commit / _lv.s rewrite ->
            // transient errors, orphans) and the worker's next isDropped() recheck sees the
            // drop.
            instance.markDroppedAndAwaitCheckpoint();
            instance.fenceRefresh();
        }
        if (instance != null) {
            liveViewCheckpointPurgeState.reset(instance.getLifecycleIdentity());
        }
        if (instance != null) {
            instance.clearCheckpointTimelineOwnership();
        }
        // Role-agnostic, like every other write to _checkpoints/: the timeline this drop
        // retires is one THIS node sealed over its own durable output, so whichever role
        // the node holds when the drop lands is the role that owns the files.
        if (token != null) {
            try (Path checkpointsDir = new Path()) {
                checkpointsDir.of(configuration.getDbRoot())
                        .concat(token)
                        .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
                if (!LiveViewCheckpointLifecycle.retireTimeline(
                        configuration,
                        checkpointsDir,
                        null,
                        true
                )) {
                    LiveViewEvent.DROPPED_VIEW_TIMELINE_RETIRE_FAILED.error(LOG).$("could not retire dropped live view checkpoint timeline [view=").$(token).I$();
                }
            }
        }
        // Now unregister: the instance is quiesced (or was never present), so a checkpoint that
        // observes it gone races nothing.
        liveViewRegistry.removeView(name);
        if (instance != null) {
            // A definition-less load-failure stub was never added to the dependents
            // graph (its base table could not be resolved), so skip that cleanup for it.
            if (!instance.isStub()) {
                // Drop the LV from the dependents graph too so a multi-LV chain's
                // snapshot ordering does not still see the dropped view.
                dependentViewGraph.removeLiveView(instance.getLiveViewToken(), instance.getDefinition().getBaseTableName());
            }
            // Immediate free; bails if a reader holds the lock, leaving the free to
            // the refresh finally hook or cursor close.
            instance.tryCloseIfDropped();
        }
        if (token != null) {
            try (Path path = new Path()) {
                dropTableOrViewOrMatView(path, token);
            }
        }
    }

    public void dropTableOrViewOrMatView(@Transient Path path, TableToken tableToken) {
        tableToken = verifyTableToken(tableToken);
        if (tableToken.isWal()) {
            if (tableSequencerAPI.dropTableWithNotification(tableToken)) {
                durableAckRegistry.onTableDropped(tableToken);
                notifyViewStoresAboutDrop(tableToken);
                matViewStateStore.removeViewState(tableToken);
                dependentViewGraph.removeView(tableToken);
                invalidateLiveViewsForBaseTable(tableToken, "base table drop");
                recentWriteTracker.removeTable(tableToken);
            } else {
                LOG.info().$("table is already dropped [table=").$(tableToken).I$();
            }
        } else {
            CharSequence lockedReason = lockAllAfterViewCompiles(tableToken, "removeTable");
            if (lockedReason == null) {
                try {
                    path.of(configuration.getDbRoot()).concat(tableToken).$();
                    if (!configuration.getFilesFacade().unlinkOrRemove(path, LOG)) {
                        throw CairoException.critical(configuration.getFilesFacade().errno())
                                .put("could not remove table [table=").put(tableToken).put(", thread=").put(Thread.currentThread().threadId()).put(']');
                    }

                    tableNameRegistry.dropTable(tableToken);
                    // Remove the scoreboard after dropping the table from the registry
                    // Otherwise someone (like Column Purge Job) can create pooled instances of the scoreboard
                    // it from the registry without knowing that the table is being dropped.
                    // Then it can push the scoreboard max txn value into incorrect state.
                    scoreboardPool.remove(tableToken);
                    notifyViewStoresAboutDrop(tableToken);
                    invalidateLiveViewsForBaseTable(tableToken, "base table drop");
                    recentWriteTracker.removeTable(tableToken);
                } finally {
                    unlockTableUnsafe(tableToken, null, false);
                }
                return;
            }
            throw CairoException.nonCritical().put("could not lock '").put(tableToken)
                    .put("' [reason='").put(lockedReason).put("']");
        }
    }

    public void enablePartitionOverwriteControl() {
        LOG.info().$("partition overwrite control is enabled").$();
        partitionOverwriteControl.enable();
    }

    /**
     * Completes a protocol-owned SQL execution started by {@link #beginSqlExecution}.
     */
    public void endSqlExecution(long ownerId, SqlExecutionContext executionContext) {
    }

    public void enqueueCompileView(TableToken tableToken) {
        viewStateStore.enqueueCompile(tableToken);
    }

    public void execute(CharSequence sqlText) throws SqlException {
        execute(sqlText, rootExecutionContext);
    }

    public void execute(CharSequence sqlText, SqlExecutionContext sqlExecutionContext) throws SqlException {
        execute(sqlText, sqlExecutionContext, null);
    }

    public void execute(CharSequence sqlText, SqlExecutionContext sqlExecutionContext, @Nullable SCSequence eventSubSeq) throws SqlException {
        int retryCount = 0;
        while (true) {
            try (SqlCompiler compiler = getSqlCompiler()) {
                execute(compiler, sqlText, sqlExecutionContext, eventSubSeq);
                return;
            } catch (TableReferenceOutOfDateException e) {
                // Retry on this exception, all interfaces like HTTP, Pg wire are supposed to retry too.
                // The retry is bounded: a permanent mismatch (stale metadata/token vs writer) would
                // otherwise spin here forever with no output, which is exactly the CI hang we are
                // chasing. Surface the offending SQL and the exception detail and give up instead.
                if (++retryCount >= MAX_EXECUTE_RETRIES) {
                    LOG.error().$("giving up recompiling, table reference repeatedly out of date [retries=").$(retryCount)
                            .$(", sql=").$(sqlText)
                            .$(", ex=").$(e.getFlyweightMessage())
                            .$(']').$();
                    throw e;
                }
                if (retryCount == 1) {
                    LOG.info().$("retrying execute after table reference out of date [sql=").$(sqlText)
                            .$(", ex=").$(e.getFlyweightMessage())
                            .$(']').$();
                }
            }
        }
    }

    public void finishDeltaTableSwitch(TableToken tableToken) {
        final TableToken current = getUpdatedTableToken(tableToken);
        if (current == null || isTableDropped(current)) {
            return;
        }
        final TableToken delta = current.isDelta() ? current : current.withDelta();
        if (!isDeltaTableSupported()) {
            throw CairoException.nonCritical().put("Delta table writer is not available");
        }
        // Old borrowers keep their snapshots/buffers; close idle metadata tenants without marking dropped,
        // so converted Delta tables continue pooling metadata normally.
        tableMetadataPool.releaseIdle(current);
        readerPool.releaseIdle(current);
        walWriterPool.notifyDropped(current, false);
        try (TableWriterAPI ignored = createDeltaTableWriter(delta, "Delta table switch")) {
            // Initialize the real provider while legacy admission remains closed.
        }
        final TableToken liveDelta = tableNameRegistry.replaceTableToken(delta);
        if (liveDelta == null || isTableDropped(liveDelta)) {
            return;
        }
        try (MetadataCacheWriter metadata = metadataCache.writeLock()) {
            final TableToken authoritative = getUpdatedTableToken(liveDelta);
            if (authoritative != null && !isTableDropped(authoritative)) {
                metadata.hydrateTable(authoritative);
            }
        }
        tableSequencerAPI.completeDeltaTableSwitch(liveDelta);
    }

    /**
     * Fires the role-switch mint hook when a test installed one. A strict no-op (single static volatile
     * read) in production where the field is null. Called both inside the parse-time DDL / replicated-write
     * fences (within their role-switch read-lock hold) and at the OperationDispatcher externalization site
     * before its read-lock acquire, so the one hook fires on both the fenced and the unfenced tree and a
     * witness can pause the externalization and interleave a demote deterministically regardless of whether
     * the fence wraps it.
     */
    public void fireRoleSwitchMintObserver() {
        final Runnable observer = roleSwitchMintObserver;
        if (observer != null) {
            observer.run();
        }
    }

    public BackupSeqPartLock getBackupSeqPartLock() {
        return backupSeqPartLock;
    }

    @TestOnly
    public int getBusyReaderCount() {
        return readerPool.getBusyCount();
    }

    @TestOnly
    public int getBusyWalWriterCount() {
        return walWriterPool.getBusyCount();
    }

    @TestOnly
    public int getBusyWriterCount() {
        return writerPool.getBusyCount();
    }

    public boolean isWriterBusy(TableToken tableToken) {
        return writerPool.isBusy(tableToken);
    }

    public @NotNull CheckpointListener getCheckpointListener() {
        return configuration.getCheckpointListener();
    }

    public DatabaseCheckpointStatus getCheckpointStatus() {
        return checkpointAgent;
    }

    public long getCommandCorrelationId() {
        return asyncCommandCorrelationId.incrementAndGet();
    }

    public @NotNull ConfigReloader getConfigReloader() {
        return configReloader;
    }

    public CairoConfiguration getConfiguration() {
        return configuration;
    }

    public CopyExportContext getCopyExportContext() {
        return copyExportContext;
    }

    public CopyImportContext getCopyImportContext() {
        return copyImportContext;
    }

    public @NotNull DataID getDataID() {
        return dataID;
    }

    public @NotNull DdlListener getDdlListener(TableToken tableToken) {
        return getDdlListener(tableToken.getTableName());
    }

    public @NotNull DdlListener getDdlListener(String tableName) {
        return tableFlagResolver.isSystem(tableName) ? DefaultDdlListener.INSTANCE : ddlListener;
    }

    public @NotNull DependentViewGraph getDependentViewGraph() {
        return dependentViewGraph;
    }

    public @NotNull DurableAckRegistry getDurableAckRegistry() {
        return isDurabilityFailed() ? DefaultDurableAckRegistry.INSTANCE : durableAckRegistry;
    }

    @TestOnly
    public @Nullable DurabilityFailure getDurabilityFailure() {
        return durabilityFailure.get();
    }

    public FrameFactory getFrameFactory() {
        return frameFactory;
    }

    public FunctionFactoryCache getFunctionFactoryCache() {
        return ffCache;
    }

    public TableRecordMetadata getLegacyMetadata(TableToken tableToken) {
        return getLegacyMetadata(tableToken, TableUtils.ANY_TABLE_VERSION);
    }

    /**
     * Retrieves up-to-date table metadata regardless of table type.
     *
     * @param tableToken     table token
     * @param desiredVersion version of table metadata used previously if consistent metadata reads are required
     * @return returns {@link SequencerMetadata} for WAL tables and {@link TableMetadata}
     * for non-WAL, which would be metadata of the {@link TableReader}
     */
    public TableRecordMetadata getLegacyMetadata(TableToken tableToken, long desiredVersion) {
        if (!tableToken.isWal()) {
            return getTableMetadata(tableToken, desiredVersion);
        }
        return getSequencerMetadata(tableToken, desiredVersion);
    }

    public LiveViewCheckpointPurgeState getLiveViewCheckpointPurgeState() {
        return liveViewCheckpointPurgeState;
    }

    public LiveViewRegistry getLiveViewRegistry() {
        return liveViewRegistry;
    }

    @TestOnly
    public void setLiveViewCreateRollbackHooks(
            @Nullable Runnable beforeFenceHook,
            @Nullable Runnable afterResetHook
    ) {
        this.liveViewCreateRollbackBeforeFenceHook = beforeFenceHook;
        this.liveViewCreateRollbackAfterResetHook = afterResetHook;
    }

    public LiveViewStateStore getLiveViewStateStore() {
        return liveViewStateStore;
    }

    public @NotNull LocalDurabilityPolicy getLocalDurabilityPolicy() {
        return localDurabilityPolicy;
    }

    /**
     * Changes on every {@link #setLocalDurabilityPolicy} call. Read it before {@link #getLocalDurabilityPolicy()}:
     * the version is bumped after the policy is published, so a reader that sees a version also sees a policy at
     * least as new as the one that version stands for.
     */
    public long getLocalDurabilityPolicyVersion() {
        return localDurabilityPolicyVersion.get();
    }

    public @NotNull MatViewStateStore getMatViewStateStore() {
        return matViewStateStore;
    }

    public Queue<MatViewTimerTask> getMatViewTimerQueue() {
        return matViewTimerQueue;
    }

    public MemoryTrackerProvider getMemoryTrackerProvider() {
        MemoryTrackerProvider p = memoryTrackerProvider;
        if (p == null) {
            synchronized (this) {
                p = memoryTrackerProvider;
                if (p == null) {
                    p = configuration.getFactoryProvider().getMemoryTrackerProvider(configuration);
                    memoryTrackerProvider = p;
                }
            }
        }
        return p;
    }

    public MessageBus getMessageBus() {
        return messageBus;
    }

    public MetadataCache getMetadataCache() {
        return metadataCache;
    }

    public Metrics getMetrics() {
        return metrics;
    }

    public int getNextTableId() {
        return (int) tableIdGenerator.getNextId();
    }

    public PartitionCompactionRequestQueue getPartitionCompactionRequestQueue() {
        return partitionCompactionRequestQueue;
    }

    public PartitionOverwriteControl getPartitionOverwriteControl() {
        return partitionOverwriteControl;
    }

    @TestOnly
    public PoolListener getPoolListener() {
        return this.writerPool.getPoolListener();
    }

    public QueryRegistry getQueryRegistry() {
        return queryRegistry;
    }

    public @NotNull QwpServerInfoProvider getQwpServerInfoProvider() {
        return configuration.getQwpServerInfoProvider();
    }

    public TableReader getReader(CharSequence tableName) {
        TableToken tableToken = verifyTableNameForRead(tableName);
        // Do not call getReader(TableToken tableToken), it will do unnecessary token verification
        try {
            return readerPool.get(tableToken);
        } catch (CairoException e) {
            repairTornFilesOrRethrow(tableToken, e);
        }
        return readerPool.get(tableToken);
    }

    public TableReader getReader(TableToken tableToken) {
        tableToken = verifyTableToken(tableToken);
        try {
            return readerPool.get(tableToken);
        } catch (CairoException e) {
            repairTornFilesOrRethrow(tableToken, e);
        }
        return readerPool.get(tableToken);
    }

    public TableReader getReader(TableToken tableToken, @Nullable ResourcePoolSupervisor<TableReader> readerPoolSupervisor) {
        tableToken = verifyTableToken(tableToken);
        try {
            return readerPool.get(tableToken, readerPoolSupervisor);
        } catch (CairoException e) {
            repairTornFilesOrRethrow(tableToken, e);
        }
        return readerPool.get(tableToken, readerPoolSupervisor);
    }

    public TableReader getReader(TableToken tableToken, long metadataVersion, @Nullable ResourcePoolSupervisor<TableReader> readerPoolSupervisor) {
        tableToken = verifyTableToken(tableToken);
        TableReader reader;
        try {
            reader = readerPool.get(tableToken, readerPoolSupervisor);
        } catch (CairoException e) {
            repairTornFilesOrRethrow(tableToken, e);
            reader = readerPool.get(tableToken, readerPoolSupervisor);
        }
        return checkReaderVersion(tableToken, metadataVersion, reader);
    }

    /**
     * Returns a pooled table reader that is pointed at the same transaction number
     * as the source reader.
     * <p>
     * If the source reader is detached, not in use, and has no Delta rows, returns it.
     * The source reader must be used only through calling this method.
     */
    public TableReader getReaderAtTxn(TableReader srcReader, SqlExecutionContext executionContext) {
        assert srcReader.isOpen() && srcReader.isActive();
        // Fast path: go with the base reader if it's not in-use. It was borrowed before the
        // current query, so it is intentionally not attributed to the query's supervisor.
        // Delta readers need pooled copies so cursor close frees checkpoints before tracker recycling.
        if (readerPool.isDetached(srcReader) && readerPool.getDetachedRefCount(srcReader) == 0 && !srcReader.hasAnyDelta()) {
            readerPool.incDetachedRefCount(srcReader);
            return srcReader;
        }
        // Slow path: obtain a base reader copy from the pool, attributed to the query.
        return readerPool.getCopyOf(srcReader, executionContext.getReaderPoolSupervisor());
    }

    public void getReaderPoolEntries(ConcurrentHashMap.EntryCursor<AbstractMultiTenantPool.Entry<ReaderPool.R>> cursor) {
        readerPool.entries(cursor);
    }

    public TableReader getReaderWithRepair(TableToken tableToken) {
        // todo: untested verification
        verifyTableToken(tableToken);
        try {
            return getReader(tableToken);
        } catch (CairoException e) {
            if (!isRepairable(e)) {
                throw e;
            }
            // Cannot open reader on existing table is pretty bad.
            // In some messed states, for example after _meta file swap failure Reader cannot be opened
            // but writer can be. Opening writer fixes the table mess.
            tryRepairTable(tableToken, e);
        }
        try {
            return getReader(tableToken);
        } catch (CairoException e) {
            LOG.critical()
                    .$("could not open reader [table=").$(tableToken)
                    .$(", msg=").$safe(e.getFlyweightMessage())
                    .$(", errno=").$(e.getErrno())
                    .I$();
            throw e;
        }
    }

    public RecentWriteTracker getRecentWriteTracker() {
        return recentWriteTracker;
    }

    /**
     * The configured grade resolved through the live role policy, never cached.
     */
    public int getResolvedCommitMode() {
        return LocalDurabilityPolicy.resolveCommitMode(configuration.getCommitMode(), localDurabilityPolicy);
    }

    public Lock getDeltaSwitchFenceReadLock() {
        return deltaSwitchFenceLock.readLock();
    }

    public Lock getDeltaSwitchFenceWriteLock() {
        return deltaSwitchFenceLock.writeLock();
    }

    public Lock getRoleSwitchReadLock() {
        return roleSwitchReadLock;
    }

    /**
     * Returns an estimate of the number of physical role-switch read-lock holds. Outside a pending
     * write-to-read downgrade, this estimates the number of distinct logical executions holding the
     * read fence: reentrant acquisitions by one execution share one physical hold and count once. A
     * read acquisition by the write-lock owner remains a pending downgrade and counts zero until the
     * final write unlock converts the physical write hold to a read hold.
     * <p>
     * This value is for diagnostics only and must not be used for synchronization control.
     */
    public int getRoleSwitchReadLockCount() {
        return roleSwitchLock.getReadLockCount();
    }

    public Lock getRoleSwitchWriteLock() {
        return roleSwitchWriteLock;
    }

    public TableRecordMetadata getSequencerMetadata(TableToken tableToken) {
        return getSequencerMetadata(tableToken, TableUtils.ANY_TABLE_VERSION);
    }

    /**
     * Table metadata as seen by the table sequencer. This is the most up-to-date table
     * metadata, and it can be used to positively confirm column metadata changes immediately after
     * making them.
     * <p>
     * However, this metadata cannot confirm all the changes, one of which is "dedup" flag on a table.
     * This is a shortcoming and to confirm the "dedup" flag {{@link #getTableMetadata(TableToken, long)}} should
     * be polled instead. We expect to fix issues like this one in the near future.
     *
     * @param tableToken     table token
     * @param desiredVersion version of table metadata used previously if consistent metadata reads are required
     * @return sequence metadata instance
     */
    public TableRecordMetadata getSequencerMetadata(TableToken tableToken, long desiredVersion) {
        assert tableToken.isWal();
        verifyTableToken(tableToken);
        if (tableToken.isView()) {
            return getViewMetadata(tableToken);
        }
        final TableRecordMetadata metadata = sequencerMetadataPool.get(tableToken);
        validateDesiredMetadataVersion(tableToken, metadata, desiredVersion);
        return metadata;
    }

    public @NotNull SettingsStore getSettingsStore() {
        return settingsStore;
    }

    public SqlCompiler getSqlCompiler() {
        return sqlCompilerPool.get();
    }

    public SqlCompilerFactory getSqlCompilerFactory() {
        return SqlCompilerFactoryImpl.INSTANCE;
    }

    public SqlCompilerPool getSqlCompilerPool() {
        return sqlCompilerPool;
    }

    @TestOnly
    public SymbolMapCachePool getSymbolMapCachePool() {
        return symbolMapCachePool;
    }

    public TableDiskSizeCache getTableDiskSizeCache() {
        return tableDiskSizeCache;
    }

    public TableFlagResolver getTableFlagResolver() {
        return tableFlagResolver;
    }

    @TestOnly
    public IDGenerator getTableIdGenerator() {
        return tableIdGenerator;
    }

    /**
     * Same as {{@link #getTableMetadata(TableToken, long)}} but it will provide the most
     * up-to-date version of the metadata without correlating it with anything else.
     *
     * @param tableToken table token
     * @return pooled metadata instance
     */
    public TableMetadata getTableMetadata(TableToken tableToken) {
        return getTableMetadata(tableToken, TableUtils.ANY_TABLE_VERSION);
    }

    /**
     * This is explicitly "table" metadata. For legacy (non-WAL) tables, this metadata
     * is the same as writer metadata. For new WAL tables, table metadata could be "old",
     * as in not all WAL transactions has reached the table yet. In scenarios where
     * table modification is made and positively confirmed immediately after via metadata, {@link #getSequencerMetadata(TableToken, long)}
     * must be used instead.
     * <p>
     * Metadata provided by this method is good enough for the read-only queries.
     *
     * @param tableToken     table token
     * @param desiredVersion version of table metadata used previously if consistent metadata reads are required
     * @return pooled metadata instance
     */
    public TableMetadata getTableMetadata(TableToken tableToken, long desiredVersion) {
        tableToken = verifyTableToken(tableToken);
        if (tableToken.isView()) {
            return getViewMetadata(tableToken);
        }
        try {
            final TableMetadata metadata = tableMetadataPool.get(tableToken);
            validateDesiredMetadataVersion(tableToken, metadata, desiredVersion);
            return metadata;
        } catch (CairoException e) {
            if (tableToken.isWal() || !isRepairable(e)) {
                throw e;
            }
            tryRepairTable(tableToken, e);
        }
        TableMetadata metadata = tableMetadataPool.get(tableToken);
        validateDesiredMetadataVersion(tableToken, metadata, desiredVersion);
        return metadata;
    }

    public TableNameRegistry getTableNameRegistry() {
        return tableNameRegistry;
    }

    public TableSequencerAPI getTableSequencerAPI() {
        return tableSequencerAPI;
    }

    public int getTableStatus(Path path, TableToken tableToken) {
        if (tableToken == TableNameRegistry.LOCKED_TOKEN) {
            return TableUtils.TABLE_RESERVED;
        }
        if (tableToken == TableNameRegistry.LOCKED_DROP_TOKEN) {
            return TableUtils.TABLE_DOES_NOT_EXIST;
        }
        if (tableToken == null || !tableToken.equals(tableNameRegistry.getTableToken(tableToken.getTableName()))) {
            return TableUtils.TABLE_DOES_NOT_EXIST;
        }
        return TableUtils.exists(configuration.getFilesFacade(), path, configuration.getDbRoot(), tableToken.getDirName());
    }

    public int getTableStatus(Path path, CharSequence tableName) {
        final TableToken tableToken = tableNameRegistry.getTableToken(tableName);
        if (tableToken == null) {
            return TableUtils.TABLE_DOES_NOT_EXIST;
        }
        return getTableStatus(path, tableToken);
    }

    @TestOnly
    public int getTableStatus(CharSequence tableName) {
        return getTableStatus(Path.getThreadLocal(configuration.getDbRoot()), tableName);
    }

    public @Nullable TableToken getTableTokenByDirName(CharSequence dirName) {
        return tableNameRegistry.getTableTokenByDirName(dirName);
    }

    public int getTableTokenCount(boolean includeDropped) {
        return tableNameRegistry.getTableTokenCount(includeDropped);
    }

    public TableToken getTableTokenIfExists(CharSequence tableName) {
        final TableToken token = tableNameRegistry.getTableToken(tableName);
        if (TableNameRegistry.isLocked(token)) {
            return null;
        }
        return token;
    }

    public TableToken getTableTokenIfExists(CharSequence tableName, int lo, int hi) {
        final StringSink sink = Misc.getThreadLocalSink();
        sink.put(tableName, lo, hi);
        return getTableTokenIfExists(sink);
    }

    public void getTableTokens(ObjHashSet<TableToken> bucket, boolean includeDropped) {
        tableNameRegistry.getTableTokens(bucket, includeDropped);
    }

    @Override
    public TableWriterAPI getTableWriterAPI(TableToken tableToken, @NotNull String lockReason) {
        tableToken = verifyTableToken(tableToken);
        if (!tableToken.isWal()) {
            return writerPool.get(tableToken, lockReason);
        }
        return getSequencedWriter(tableToken, lockReason, true);
    }

    @Override
    public TableWriterAPI getTableWriterAPI(CharSequence tableName, @NotNull String lockReason) {
        TableToken tableToken = verifyTableNameForRead(tableName);
        // Do not call getTableWriterAPI(TableToken tableToken, String lockReason),
        // it will do unnecessary token verification
        if (!tableToken.isWal()) {
            return writerPool.get(tableToken, lockReason);
        }
        return getSequencedWriter(tableToken, lockReason, true);
    }

    /**
     * Acquires a writer without sleeping on a pending Delta table switch. Non-fiber callers such as
     * ILP/TCP use this so they can yield their connection on {@link EntryUnavailableException}
     * instead of blocking a shared network I/O worker.
     */
    public TableWriterAPI getTableWriterAPINonBlocking(TableToken tableToken, @NotNull String lockReason) {
        if (isReadOnlyMode()) {
            throw CairoException.readOnlyAccess();
        }
        tableToken = verifyTableToken(tableToken);
        if (!tableToken.isWal()) {
            return writerPool.get(tableToken, lockReason);
        }
        return getSequencedWriter(tableToken, lockReason, false);
    }

    public ObjList<Telemetry<? extends AbstractTelemetryTask>> getTelemetries() {
        return telemetries;
    }

    public Telemetry<TelemetryTask> getTelemetry() {
        return telemetry;
    }

    public Telemetry<TelemetryMatViewTask> getTelemetryMatView() {
        return telemetryMatView;
    }

    public Telemetry<TelemetryWalTask> getTelemetryWal() {
        return telemetryWal;
    }

    public TimerShards getTimerShards() {
        return timerShards;
    }

    public TxnScoreboard getTxnScoreboard(@NotNull TableToken tableToken) {
        return scoreboardPool.getTxnScoreboard(tableToken);
    }

    public TxnScoreboardPool getTxnScoreboardPool() {
        return scoreboardPool;
    }

    public long getUnpublishedWalTxnCount() {
        return unpublishedWalTxnCount.get();
    }

    public TableToken getUpdatedTableToken(TableToken tableToken) {
        return tableNameRegistry.getTokenByDirName(tableToken.getDirName());
    }

    public @NotNull ViewGraph getViewGraph() {
        return viewGraph;
    }

    public @NotNull ViewStateStore getViewStateStore() {
        return viewStateStore;
    }

    public @NotNull ViewWalWriter getViewWalWriter(TableToken viewToken) {
        throwIfDurabilityFailed();
        verifyTableToken(viewToken);
        try {
            return viewWalWriterPool.get(viewToken);
        } catch (CairoException e) {
            if (isTableDropped(viewToken)) {
                throw CairoException.tableDropped(viewToken);
            }
            // Check if the view is concurrently dropped after token verification
            TableToken tt = tableNameRegistry.getTableToken(viewToken.getTableName());
            if (tt == null || TableNameRegistry.isLocked(tt)) {
                // Throw view does not exist exception to indicate that the view is gone.
                throw CairoException.viewDoesNotExist(viewToken.getTableName());
            }
            throw e;
        }
    }

    public @NotNull WalDirectoryPolicy getWalDirectoryPolicy() {
        return walDirectoryPolicy;
    }

    public @NotNull WalListener getWalListener() {
        return walListener;
    }

    /**
     * Returns the WAL writers whose last commit awaits its device flush under a group-commit window above 0.
     */
    public @NotNull WalGroupCommitFlushQueue getWalGroupCommitFlushQueue() {
        return walGroupCommitFlushQueue;
    }

    public @NotNull WalLocker getWalLocker() {
        return walLocker;
    }

    // For testing only
    @TestOnly
    public WalReader getWalReader(
            @SuppressWarnings("unused") SecurityContext securityContext,
            TableToken tableToken,
            CharSequence walName,
            int segmentId,
            long walRowCount
    ) {
        if (tableToken.isWal()) {
            return new WalReader(configuration, tableToken, walName, segmentId, walRowCount);
        }
        throw CairoException.nonCritical().put("WAL reader is not supported for table ").put(tableToken.getTableName());
    }

    public WalTxnTypeHandler getWalTxnTypeHandler() {
        return UnsupportedWalTxnTypeHandler.INSTANCE;
    }

    public @NotNull WalWriter getWalWriter(TableToken tableToken) {
        return getWalWriterUnsafe(tableToken);
    }

    /**
     * Acquires a WAL writer WITHOUT the read-only client gate {@link #getWalWriter} carries
     * (the twin of {@link #getWriterUnsafe} for the WAL writer pool). The enterprise override of
     * {@link #getWalWriter} refuses on {@code isReadOnlyMode()} to block client writes on a read-only
     * replica / demoting node; this method is intentionally NOT overridden there, so engine-internal
     * paths that legitimately mint on a read-only node -- replica WAL apply and the read-only replica's
     * own {@code REBASE WAL INTO} reconstruction -- acquire through here. Callers are responsible for the
     * read-only/role gating themselves (e.g. rebaseWalTable0's assertRebaseRole + variant check).
     */
    public @NotNull WalWriter getWalWriterUnsafe(TableToken tableToken) {
        throwIfDurabilityFailed();
        tableToken = verifyTableToken(tableToken);
        if (tableToken.isDelta()) {
            throw CairoException.nonCritical().put("WAL writers are not supported for Delta tables");
        }
        if (configuration.isWalApplySuspendedWriteDenied() && isWalApplySuspended(tableToken)) {
            throw CairoException.tableSuspended(tableToken);
        }
        try {
            return walWriterPool.get(tableToken);
        } catch (EntryLockedException e) {
            // WAL writer pool is locked only when the table is being dropped
            // Throw table does not exist exception to indicate that the table is gone already.
            throw CairoException.tableDoesNotExist(tableToken.getTableName());
        }
    }

    public TableWriter getWriter(TableToken tableToken, @NotNull String lockReason) {
        throwIfDurabilityFailed();
        verifyTableToken(tableToken);
        return writerPool.get(tableToken, lockReason);
    }

    public long getWriterId(TableToken tableToken) {
        return writerPool.getWriterId(tableToken);
    }

    public TableWriter getWriterOrPublishCommand(TableToken tableToken, @NotNull AsyncWriterCommand asyncWriterCommand) {
        throwIfDurabilityFailed();
        verifyTableToken(tableToken);
        if (tableToken.isWal()) {
            tableSequencerAPI.checkNoTableModeTransition(tableToken);
            if (isDeltaTable(tableToken)) {
                throw CairoException.nonCritical().put("legacy writer commands are not supported for Delta tables");
            }
        }
        return checkLegacyWriterMode(writerPool.getWriterOrPublishCommand(tableToken, asyncWriterCommand.getCommandName(), asyncWriterCommand));
    }

    public TableWriter getWriterOrPublishCommand(
            TableToken tableToken,
            @NotNull AsyncWriterCommand asyncWriterCommand,
            @NotNull LongConsumer publishedWriterIdSink
    ) {
        verifyTableToken(tableToken);
        if (tableToken.isWal()) {
            tableSequencerAPI.checkNoTableModeTransition(tableToken);
            if (isDeltaTable(tableToken)) {
                throw CairoException.nonCritical().put("legacy writer commands are not supported for Delta tables");
            }
        }
        return checkLegacyWriterMode(writerPool.getWriterOrPublishCommand(
                tableToken,
                asyncWriterCommand.getCommandName(),
                asyncWriterCommand,
                publishedWriterIdSink
        ));
    }

    public Map<CharSequence, WriterPool.Entry> getWriterPoolEntries() {
        return writerPool.entries();
    }

    public void getWriterPoolEntries(ConcurrentHashMap.EntryCursor<WriterPool.Entry> cursor) {
        writerPool.entries(cursor);
    }

    public TableWriter getWriterUnsafe(TableToken tableToken, @NotNull String lockReason) {
        throwIfDurabilityFailed();
        return writerPool.get(tableToken, lockReason);
    }

    /**
     * Repopulates {@code matViewStateStore} from the view graph and the on-disk {@code _mv}
     * state, for every mat-view already present in {@code dependentViewGraph}. Unlike
     * {@link #buildViewGraphs()} (which only creates state for views not yet in the graph), this
     * forces {@code createViewState} for each graph view that has no state yet, so a freshly built
     * store on a role promote ends up populated rather than empty. Idempotent: a view that already
     * has state is re-initialized from disk, not duplicated.
     * <p>
     * Delegates to {@link #hydrateMatViewStateStore(MatViewStateStore)} with the engine field as
     * target; see that overload for the enterprise role-switch contract.
     */
    public void hydrateMatViewStateStore() {
        hydrateMatViewStateStore(matViewStateStore);
    }

    public long readMatViewAppliedSeqTxn(TableToken viewToken) {
        final Path path = Path.PATH2.get().of(configuration.getDbRoot());
        return readMatViewAppliedSeqTxn(viewToken, path, path.size());
    }

    public boolean isMatViewWalApplied(@NotNull TableToken viewToken, @NotNull MatViewState viewState, long seqTxn) {
        if (viewState.getWalAppliedSeqTxn() >= seqTxn) {
            return true;
        }
        final long writerTxn = tableSequencerAPI.getTxnTracker(viewToken).getWriterTxn();
        if (writerTxn >= seqTxn) {
            return true;
        }
        return writerTxn == SeqTxnTracker.UNINITIALIZED_TXN && readMatViewAppliedSeqTxn(viewToken) >= seqTxn;
    }

    /**
     * Repopulates {@code target} from the view graph and the on-disk {@code _mv} state, for every
     * mat-view already present in {@code dependentViewGraph}. Unlike {@link #buildViewGraphs()} (which
     * only creates state for views not yet in the graph), this forces {@code createViewState} for
     * each graph view that has no state yet, so a freshly built store on a role promote ends up
     * populated rather than empty. Idempotent: a view that already has state is re-initialized from
     * disk, not duplicated.
     * <p>
     * Each view's state also records the user backfills that the view's WAL holds unapplied, as the boot load does,
     * but not the pending definition, see {@code loadMatViewUnappliedWal()}: on a replica, and on a demoted primary,
     * nothing recorded the old primary's accepted backfills in memory.
     * <p>
     * Used by the enterprise role switch: a promote hydrates a PRIVATE, not-yet-installed
     * {@link MatViewStateStore} and installs it into the engine only after hydration completes
     * and a final closing check passes. Keeping the store private for the whole load means a
     * close whose rendezvous budget expires mid-hydrate frees only the installed NoOp delegate,
     * never the store this loop is writing into. The loader still reads engine-owned state
     * (tableNameRegistry, sequencers), so the enterprise engine additionally quiesces an
     * in-flight hydration, bounded, before teardown frees those. The per-token isClosing()
     * poll below is the promptness half of that contract.
     *
     * @throws NullPointerException if {@code target} is null. Checked up front rather than left
     *                              to fail implicitly: with zero views on disk nothing ever
     *                              dereferences {@code target}, and with any view present the
     *                              per-view {@code catch (Throwable)} further down would swallow
     *                              the resulting NPE, so a null target could otherwise look like
     *                              a silent no-op hydrate.
     */
    public void hydrateMatViewStateStore(MatViewStateStore target) {
        Objects.requireNonNull(target, "target");
        if (isClosing()) {
            // Same abort as the per-token poll below, taken BEFORE the first engine-state read
            // (getTableTokens walks the tableNameRegistry): a close that already won the race
            // must not see this loader touch registry state at all.
            throw CairoException.nonCritical().put("engine is closing; mat-view hydration aborted");
        }
        final ObjHashSet<TableToken> tableTokenBucket = new ObjHashSet<>();
        getTableTokens(tableTokenBucket, false);
        try (
                Path path = new Path();
                BlockFileReader reader = new BlockFileReader(configuration);
                WalEventReader walEventReader = new WalEventReader(configuration);
                MemoryCMR txnMem = Vm.getCMRInstance(configuration.getBypassWalFdCache())
        ) {
            path.of(configuration.getDbRoot());
            final int pathLen = path.size();
            final MatViewStateReader matViewStateReader = new MatViewStateReader();
            for (int i = 0, n = tableTokenBucket.size(); i < n; i++) {
                if (isClosing()) {
                    // SIGTERM/close landed mid-promote hydrate. Abort so the caller can unwind its
                    // private, not-yet-installed target store: the enterprise close waits, bounded,
                    // for this loop to exit before freeing engine-owned state (tableNameRegistry,
                    // sequencers), and on budget expiry it LEAKS its teardown to process exit
                    // rather than freeing under a wedged loader. The enterprise caller runs this
                    // loader inside a role-switch critical-section span with two-sided admission
                    // (the span is counted before the closing flag is checked), so a close cannot
                    // miss a loader that was already admitted; this poll is the cooperative abort
                    // that lets close's bounded wait finish promptly instead of expiring.
                    // signalClose() sets closing before freeOnExit reaches the engine, so it is
                    // observable here. The poll stays in the loop body, not loadMatViewIntoStore,
                    // because that method's catch(Throwable) would swallow the abort.
                    throw CairoException.nonCritical().put("engine is closing; mat-view hydration aborted");
                }
                final TableToken tableToken = tableTokenBucket.get(i);
                if (tableToken.isMatView() && TableUtils.isMatViewDefinitionFileExists(configuration, path, tableToken.getDirName())) {
                    loadMatViewIntoStore(
                            target,
                            tableToken,
                            path,
                            pathLen,
                            reader,
                            walEventReader,
                            txnMem,
                            matViewStateReader,
                            true
                    );
                }
            }
        }
    }

    /**
     * Populates the RecentWriteTracker with data from existing tables.
     * This should be called at startup to ensure the tracker is not empty.
     * <p>
     * For each table, reads the _txn file to get the row count and uses
     * the file modification time as the last write timestamp.
     */
    public void hydrateRecentWriteTracker() {
        final FilesFacade ff = configuration.getFilesFacade();
        final CharSequence dbRoot = configuration.getDbRoot();
        final ObjHashSet<TableToken> tableTokens = new ObjHashSet<>();
        getTableTokens(tableTokens, false);

        try (TxReader txReader = new TxReader(ff); Path path = new Path().of(dbRoot)) {
            final int rootLen = path.size();

            int hydratedCount = 0;
            for (int i = 0, n = tableTokens.size(); i < n; i++) {
                TableToken tableToken = tableTokens.get(i);
                try {
                    path.trimTo(rootLen).concat(tableToken).concat(TableUtils.TXN_FILE_NAME).$();

                    if (!ff.exists(path.$())) {
                        continue;
                    }

                    // Get metadata for timestampType and partitionBy
                    try (TableMetadata metadata = getTableMetadata(tableToken)) {
                        txReader.ofRO(path.$(), metadata.getTimestampType(), metadata.getPartitionBy());
                        TableUtils.safeReadTxn(txReader, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());

                        long minTimestamp = txReader.getMinTimestamp();
                        long maxTimestamp = txReader.getMaxTimestamp();
                        long rowCount = txReader.getRowCount();
                        long writerTxn = txReader.getSeqTxn();

                        // For WAL tables, get sequencerTxn from the sequencer
                        long sequencerTxn = Numbers.LONG_NULL;
                        long walTimestamp = Numbers.LONG_NULL;
                        if (tableToken.isWal()) {
                            try {
                                sequencerTxn = tableSequencerAPI.lastTxn(tableToken);
                                walTimestamp = maxTimestamp;
                            } catch (CairoException e) {
                                // Sequencer may not be available, use LONG_NULL
                                LOG.debug().$("could not get sequencer txn during hydration [table=").$(tableToken)
                                        .$(", error=").$(e.getMessage()).I$();
                            }
                        }

                        // Use CAS insert - writer data always wins over hydrated data
                        if (recentWriteTracker.recordWriteIfAbsent(
                                tableToken,
                                maxTimestamp,
                                rowCount,
                                writerTxn,
                                sequencerTxn,
                                walTimestamp,
                                minTimestamp == Long.MAX_VALUE ? Numbers.LONG_NULL : minTimestamp,
                                maxTimestamp,
                                RecentWriteTracker.RowCountSource.of(txReader)
                        )) {
                            hydratedCount++;
                        }
                    }
                } catch (CairoException | TableReferenceOutOfDateException e) {
                    // Table may have been dropped or is in inconsistent state, skip it
                    LOG.info().$("skipping table during write tracker hydration [table=").$(tableToken)
                            .$(", error=").$(e.getMessage()).I$();
                } finally {
                    txReader.clear();
                }
            }

            LOG.info().$("recent write tracker hydrated [tables=").$(hydratedCount).I$();
        }

        Runnable callback = recentWriteTrackerHydrationCallback;
        if (callback != null) {
            callback.run();
        }
    }

    /**
     * Invalidates a single live view directly by instance reference, without going
     * through the per-base-table iteration. Used by paths that already hold the
     * instance — notably the refresh worker on flush retry budget exhaustion.
     * Mirrors the lock + persist pattern
     * of {@link #invalidateLiveViewsForBaseTable0}.
     * <p>
     * An invalidation never replaces another: the view keeps the first one's reason and
     * time, and a view that DROP LIVE VIEW or the rollback of a failed CREATE LIVE VIEW
     * has marked dropped is left to them.
     */
    public void invalidateLiveView(LiveViewInstance instance, String reason) {
        final long invalidationTimestampUs = configuration.getMicrosecondClock().getTicks();
        synchronized (instance) {
            // Queue invalidation behind any in-progress checkpoint freeze so
            // the snapshot reflects the pre-invalidation state and the agent's
            // _lv.s copy is not raced by this rewrite.
            instance.waitForUnfrozen();
            // DROP LIVE VIEW and the rollback of a failed CREATE LIVE VIEW mark the view dropped under
            // this monitor before they tear its files down, so a view found dropped here is theirs:
            // write nothing over the teardown.
            if (instance.isDropped()) {
                return;
            }
            final LiveViewStateReader reader = instance.getStateReader();
            // The first invalidation stands. Callers decide while the view is still valid and get here
            // later, off the refresh latch, so another invalidation can have landed in between: keep its
            // reason and time, in memory and in _lv.s. The rewrite still runs, so the view is durably
            // invalid even when the first one's write failed.
            final boolean isInvalid = reader.isInvalid();
            final CharSequence persistedReason = isInvalid ? reader.getInvalidationReason() : reason;
            final long persistedTimestampUs = isInvalid ? reader.getInvalidationTimestampUs() : invalidationTimestampUs;
            // Persist _lv.s BEFORE flipping the in-memory invalid bit. WalPurgeJob releases this
            // view's base-WAL purge floor as soon as it observes the in-memory bit (an unsynchronized
            // read), so writing the durable state first closes the window where a concurrent purge
            // could release the floor while _lv.s still records the view as valid, then a crash leaves
            // it that way. Mirrors the persist-before-publish rule in advanceLiveViewConsumedSeqTxn.
            //
            // On persist failure the view still flips invalid in-memory: invalidation is a terminal
            // circuit-breaker that must stop the refresh worker even when _lv.s is unwritable (a broken
            // disk is exactly what exhausts the flush-retry budget driving this call). A view
            // invalidated in-memory only loads valid on restart and resumes, unless a later
            // invalidation rewrites _lv.s with its reason. Both callers' causes are re-checked there:
            // the ahead-of-base guard runs on every scan, and a fault that persists exhausts the
            // flush-retry budget again. A fault that has cleared lets the view refresh on from its
            // durable state, which is consistent.
            try (
                    BlockFileWriter blockFileWriter = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode());
                    Path path = new Path()
            ) {
                path.of(configuration.getDbRoot()).concat(instance.getLiveViewToken()).concat(LiveViewState.LIVE_VIEW_STATE_FILE_NAME);
                blockFileWriter.of(path.$());
                LiveViewState.append(
                        true,
                        persistedReason,
                        persistedTimestampUs,
                        reader.getSubscribeFromSeqTxn(),
                        reader.getLastProcessedSeqTxn(),
                        reader.getAppliedWatermark(),
                        reader.getLvConsumedSeqTxn(),
                        reader.getSeedState(),
                        reader.getSeedTargetSeqTxn(),
                        blockFileWriter
                );
            } catch (Throwable t) {
                LiveViewEvent.INVALIDATION_PERSIST_FAILED.error(LOG).$("could not persist live view invalidation [view=").$(instance.getLiveViewToken())
                        .$(", reason=").$safe(persistedReason)
                        .$(", error=").$(t).I$();
            }
            // Publish the in-memory flip after the persist attempt: on the happy path the durable
            // state already leads it; if the persist failed the terminal circuit-breaker still fires.
            if (!isInvalid) {
                instance.markInvalid(reason, invalidationTimestampUs);
            }
        }
        // Free refresh-worker-internal runtime state now that the view is
        // INVALID. Best-effort: if a refresh cycle is in flight the latch CAS
        // fails and the worker's finally hook frees it once the cycle ends.
        instance.tryFreeRuntimeStateIfInvalid();
    }

    /**
     * Schema-change-aware invalidation. Iterates live views whose base is
     * {@code baseTableToken} and only invalidates those that depend on a column
     * missing from {@code postChangeMetadata}. This narrows the broad invalidation
     * the {@link #invalidateLiveViewsForBaseTable} variant does on TRUNCATE / DROP
     * (where every dependent view is invalidated regardless of dependency set).
     * <p>
     * For each affected view the persisted {@code invalidation_reason} appends the
     * offending dependency column name (e.g. {@code drop column operation
     * [column=value]}), so an operator can tell from {@code live_views()} exactly
     * which dependency broke without cross-reading the view's SELECT, unless the view
     * is already invalid, which keeps its first reason.
     */
    public void invalidateLiveViewsForBaseSchemaChange(
            TableToken baseTableToken,
            io.questdb.cairo.sql.RecordMetadata postChangeMetadata,
            String reason
    ) {
        invalidateLiveViewsForBaseTable0(baseTableToken, reason, postChangeMetadata);
    }

    public void invalidateLiveViewsForBaseTable(TableToken baseTableToken, String reason) {
        invalidateLiveViewsForBaseTable0(baseTableToken, reason, null);
    }

    /**
     * Completes deadline-aware work that must finish after worker pools stop and before
     * {@link #close()} releases engine-owned resources. Subclasses retain ownership and return
     * false when the work cannot complete before the absolute {@link System#nanoTime()} deadline.
     */
    public boolean isCloseReady(long deadlineNanos) {
        return deadlineNanos - System.nanoTime() > 0;
    }

    /**
     * Shared backfill gate for mat views: returns {@code true} when {@code matViewToken}
     * is a materialized view that has a non-zero {@code REFRESH LIMIT} set and the
     * frozen-zone feature is enabled (i.e. the wall-clock escape-hatch config is off).
     * In that case direct user INSERT, ILP, QWP and HTTP /imp into it are allowed in principle.
     * Returns {@code false} for non-mat-views (caller's existing path applies), for
     * mat views without {@code REFRESH LIMIT} (caller rejects with its existing
     * "cannot modify materialized view" error, or, when it has a status the client
     * retries and {@link #isMatViewBackfillOpening(TableToken)} finds a limit on its
     * way, with the refusal a later write can pass), and whenever the escape-hatch is on
     * (the entire feature is meant to be off).
     * <p>
     * Backfill is allowed even before the first refresh (bootstrap workflow). The
     * commit-time validator records each accepted backfill's anchor in the
     * {@link MatViewState#getAcceptedBackfillFrontier() accepted-backfill frontier} before
     * the commit is sequenced, and the WAL apply job records it in the persisted
     * {@link MatViewState#getBackfillFrontier() backfill frontier} once the backfill applies.
     * The refresh job folds both into its boundary anchor, so a subsequently-retreating
     * {@code max(base_ts)} or clock cannot pull the boundary back over an accepted backfill.
     * <p>
     * This is only the entry-point gate. Per-row bucket-whole enforcement happens later
     * at write/apply time using the boundary computed at commit time -- the compile-time
     * boundary cannot be trusted because the boundary keeps moving.
     */
    public boolean isBackfillableMatView(@NotNull TableToken matViewToken) {
        if (!matViewToken.isMatView()) {
            return false;
        }
        if (configuration.isMatViewRefreshLimitWallClockEnabled()) {
            // Escape-hatch on: the whole frozen-zone feature is meant to be off.
            return false;
        }
        final MatViewState state = matViewStateStore.getViewState(matViewToken);
        if (state == null) {
            return false;
        }
        final MatViewDefinition def = syncMatViewDefinition(matViewToken, state);
        return def.getRefreshLimitHoursOrMonths() != 0;
    }

    /**
     * Tells a refusal of backfill for want of a REFRESH LIMIT that a later write of the same rows can pass from one
     * that repeats until a DDL or a config change: returns {@code true} when {@code matViewToken} is a materialized view
     * that has a REFRESH LIMIT, or gains one without user action once its WAL applies an ALTER MATERIALIZED VIEW ...
     * SET REFRESH LIMIT that a statement on this node is writing or sequenced, or that its WAL held unapplied at boot,
     * see {@link MatViewState#isBackfillOpening()}. Returns {@code false} for non-mat-views and with the wall-clock
     * escape hatch on. A caller that found no limit through {@link #isBackfillableMatView(TableToken)} calls it after
     * that read: its own read of the definition sees a limit that the WAL apply installed in between.
     */
    public boolean isMatViewBackfillOpening(@NotNull TableToken matViewToken) {
        if (!matViewToken.isMatView() || configuration.isMatViewRefreshLimitWallClockEnabled()) {
            return false;
        }
        final MatViewState state = matViewStateStore.getViewState(matViewToken);
        if (state == null) {
            return false;
        }
        syncMatViewDefinition(matViewToken, state);
        return state.isBackfillOpening();
    }

    public boolean isClosing() {
        return closing;
    }

    public boolean isCompleteInitDone() {
        return isCompleteInitDone;
    }

    public boolean isDeltaTable(TableToken tableToken) {
        return verifyTableToken(tableToken).isDelta();
    }

    public boolean isDeltaTableSwitchComplete(TableToken tableToken, long switchTxn) {
        final TableToken current = getUpdatedTableToken(tableToken);
        if (current == null || isTableDropped(current)) {
            return false;
        }
        return current.isDelta() && tableSequencerAPI.getPendingDeltaTableSwitch(current) < 0
                && (switchTxn < 0 || tableSequencerAPI.getTxnTracker(current).getWriterTxn() >= switchTxn);
    }

    /**
     * Flushes any pending Delta write buffers before a DDL barrier. Overridden by Enterprise.
     */
    public void flushDeltaWriteBuffersForDdl() {
    }

    /**
     * Signal thrown when a Delta publication or DDL barrier must wait for contention or Run
     * pressure while the caller currently holds {@link #getRoleSwitchReadLock()}. Caught by the
     * outermost {@link #runUnderRoleFence} holder so the read lock is never held across waits.
     */
    public static RuntimeException deltaPublicationRetry() {
        return DeltaPublicationRetry.INSTANCE;
    }

    public static boolean isDeltaPublicationRetry(Throwable th) {
        return th == DeltaPublicationRetry.INSTANCE;
    }

    @FunctionalInterface
    public interface RoleFenceAction<T, E extends Throwable> {
        T run() throws E;
    }

    /**
     * Executes {@code action} under {@link #getRoleSwitchReadLock()}. When this is the outermost
     * role-switch read-lock holder and {@code action} signals {@link #deltaPublicationRetry()},
     * unlocks the fence, runs {@code onRetry} outside the lock, and retries until
     * {@code cairo.writer.async.command.max.timeout}. Nested callers let the signal propagate to
     * the outermost holder so waits never run with any role-switch read lock held.
     */
    public <T, E extends Throwable> T runUnderRoleFence(
            RoleFenceAction<T, E> action,
            Runnable onRetry
    ) throws E {
        final boolean outerRoleLockHeld = io.questdb.mp.continuation.SuspensionScope.hasAnyRoleSwitchLock();
        final Lock lock = getRoleSwitchReadLock();
        final long deadline = System.nanoTime() + configuration.getWriterAsyncCommandMaxTimeout() * 1_000_000L;
        while (true) {
            lock.lock();
            boolean retry = false;
            try {
                return action.run();
            } catch (Throwable th) {
                if (!outerRoleLockHeld && isDeltaPublicationRetry(th)) {
                    retry = true;
                } else {
                    throw th;
                }
            } finally {
                lock.unlock();
            }
            if (retry) {
                if (System.nanoTime() - deadline >= 0) {
                    throw EntryUnavailableException.instance("Delta publication");
                }
                onRetry.run();
            }
        }
    }

    /**
     * True only when a direct Delta writer provider is installed.
     */
    public boolean isDeltaTableSupported() {
        return false;
    }

    private static final class DeltaPublicationRetry extends RuntimeException {
        private static final DeltaPublicationRetry INSTANCE = new DeltaPublicationRetry();

        private DeltaPublicationRetry() {
            super(null, null, false, false);
        }
    }

    /**
     * Reports whether the node still permits a force/WAL-bypass break-glass alter (e.g. FORCE DROP
     * PARTITION on a hard-suspended table) while it otherwise refuses ordinary writes via
     * {@link #isReadOnlyMode()}. Such an alter applies directly through the exclusive writer and
     * mints no replicated sequencer txn, so it carries none of the demote/replica acked-loss risk
     * the read-only fence guards against. Only consulted while {@link #isReadOnlyMode()} is true; on
     * a writable node the fence never engages.
     * <p>
     * The base engine never permits it: the sole read-only state OSS knows is the instance-level
     * {@code cairo.read.only} lockdown ({@link #isReadOnlyMode()} answers purely from
     * {@code isReadOnlyInstance()}), a hard operator refusal of every write. Enterprise overrides
     * this to permit it while the node is a read-only replica (the authorized maintenance path for a
     * frozen replica table), still refusing under the {@code cairo.read.only} lockdown -- the exact
     * mirror of how the enterprise engine widens {@link #isReadOnlyMode()} with the replica leg.
     */
    public boolean isForceAlterAllowed() {
        return false;
    }

    /**
     * Whether materialized-view refresh task execution is temporarily suspended (e.g. a role promote
     * has built and hydrated the real store but has not yet opened writes). Default: never suspended.
     * Enterprise overrides this for the promote window so a hydrate-enqueued task is not consumed and
     * dropped while the engine is still read-only.
     */
    public boolean isMatViewRefreshSuspended() {
        return false;
    }

    /**
     * Whether the partition purge job may remove a table's superseded partition versions under SYNC or ADAPTIVE.
     * After a failed flush and a restart, the page cache may hold a {@code _txn} (SYNC) or a save point header
     * (ADAPTIVE) the device never got, so a version it no longer names may be the one the device still names. A
     * writer open makes that state durable before it removes such versions. A writer surviving promotion can
     * also establish that state by reconciling its durable baseline. The job waits for either boundary in this
     * process, and stops after a failed data sync.
     */
    public boolean isPartitionPurgeSafe(TableToken tableToken) {
        return !isDurabilityFailed() && partitionPurgeSafeTables.containsKey(tableToken.getDirName());
    }

    /**
     * Reports whether this engine currently refuses writes. Reads the LIVE state on every
     * call so callers can re-check it per write batch rather than trusting a value captured
     * earlier (for example, a SecurityContext cached at connection time). The base engine
     * answers from the static isReadOnlyInstance() flag; enterprise subclasses override this
     * to also report true while the node is acting as a read-only replica, a state an
     * in-place role switch can toggle dynamically.
     */
    public boolean isReadOnlyMode() {
        return configuration.isReadOnlyInstance();
    }

    /**
     * Returns true when the calling execution holds the role-switch read lock while a role switch, such as a demote,
     * waits for the write lock. The role switch cannot proceed until that read hold goes away, and every fenced commit
     * that starts meanwhile waits behind it, so a statement that waits under the read lock for something another thread
     * produces stops waiting then: the other thread may itself wait for the role switch at the commit fence.
     */
    public boolean isRoleSwitchWaitingForCurrentReadHold() {
        return roleSwitchLock.isWriterWaitingForCurrentReadHold();
    }

    public final boolean isSqlExecutionCooperativePollingEnabled() {
        return isSqlExecutionCooperativePollingEnabled;
    }

    public boolean isTableDropped(TableToken tableToken) {
        return tableNameRegistry.isTableDropped(tableToken);
    }

    /**
     * Whether the table is hard-suspended from WAL apply, either by the reloadable
     * {@code cairo.wal.apply.suspended.tables} config list or by a runtime
     * {@code ALTER TABLE ... SUSPEND WAL}. The ApplyWal2Table job skips such tables. Resuming
     * requires removing the table from the config list (and reloading) and running
     * {@code ALTER TABLE ... RESUME WAL}.
     */
    public boolean isWalApplySuspended(TableToken tableToken) {
        return isWalApplySuspended(tableToken, tableSequencerAPI.getTxnTracker(tableToken));
    }

    /**
     * Same as {@link #isWalApplySuspended(TableToken)}, but takes an already-resolved tracker so a
     * caller that has one in hand (e.g. from {@link TableSequencerAPI#getTxnTrackerIfExists}) does
     * not pay for a second lookup. A {@code null} tracker means none has been installed yet, which
     * cannot be hard-suspended (hard-suspension is tracked on the tracker itself), so only the
     * config-list leg still applies.
     */
    public boolean isWalApplySuspended(TableToken tableToken, @Nullable SeqTxnTracker tracker) {
        if (tracker != null && tracker.isHardSuspended()) {
            return true;
        }
        final ObjHashSet<String> configured = configuration.getWalApplySuspendedTables();
        return configured != null && configured.contains(tableToken.getDirName());
    }

    @TestOnly
    public boolean isWalPurgeJobLocked() {
        return walPurgeJobLock.isLocked();
    }

    public boolean isWalTable(TableToken tableToken) {
        return tableToken.isWal();
    }

    public boolean isWalTableDropped(CharSequence tableDir) {
        return tableNameRegistry.isWalTableDropped(tableDir);
    }

    public void load() {
        // Convert tables to WAL/non-WAL, if necessary.
        final ObjList<TableToken> convertedTables = TableConverter.convertTables(this, tableSequencerAPI, tableFlagResolver, tableNameRegistry);
        tableNameRegistry.reload(convertedTables);
        liveViewStateStore = createLiveViewStateStore();
        matViewStateStore = createMatViewStateStore();
        viewStateStore = new ViewStateStoreImpl(this);
    }

    public String lockAll(TableToken tableToken, String lockReason, boolean ignoreInProgressCheckpoint) {
        assert lockReason != null;
        if (!ignoreInProgressCheckpoint && checkpointAgent.isInProgress()) {
            // prevent reader locking before checkpoint is released
            return REASON_CHECKPOINT_IN_PROGRESS;
        }
        // busy metadata is same as busy reader from user perspective
        String lockedReason;
        if (tableMetadataPool.lock(tableToken)) {
            if (sequencerMetadataPool.lock(tableToken)) {
                try {
                    lockedReason = writerPool.lock(tableToken, lockReason);
                } catch (Throwable th) {
                    // A writer close inside lock() can throw: release the metadata locks taken above.
                    sequencerMetadataPool.unlock(tableToken);
                    tableMetadataPool.unlock(tableToken);
                    throw th;
                }
                if (lockedReason == null) {
                    // not locked
                    if (readerPool.lock(tableToken)) {
                        LOG.info().$("locked [table=").$(tableToken)
                                .$(", thread=").$(Thread.currentThread().threadId())
                                .I$();
                        return null;
                    }
                    writerPool.unlock(tableToken);
                    lockedReason = REASON_BUSY_READER;
                }
                sequencerMetadataPool.unlock(tableToken);
            } else {
                lockedReason = REASON_BUSY_SEQUENCER_METADATA_POOL;
            }
            tableMetadataPool.unlock(tableToken);
        } else {
            lockedReason = REASON_BUSY_TABLE_READER_METADATA_POOL;
        }
        return lockedReason;
    }

    /**
     * Locks the readers of a non-WAL table for TRUNCATE. When the lock fails while only view
     * compile runs hold the table's readers, it waits until those runs have ended and tries again,
     * see {@link #awaitViewCompiles}. The caller holds the table's writer, so no other session can
     * drop or rename the table while the lock waits, and the token stays current.
     */
    public boolean lockReaders(TableToken tableToken) {
        verifyTableToken(tableToken);
        long timeoutStartMs = Numbers.LONG_NULL;
        while (true) {
            if (checkpointAgent.isInProgress()) {
                // prevent reader locking before checkpoint is released
                return false;
            }
            final long compileRunActivity = viewStateStore.getCompileRunActivity();
            if (readerPool.lock(tableToken)) {
                return true;
            }
            timeoutStartMs = awaitViewCompiles(tableToken, readerPool, null, compileRunActivity, timeoutStartMs);
            if (timeoutStartMs == Numbers.LONG_NULL) {
                return false;
            }
        }
    }

    public boolean lockReadersAndMetadata(TableToken tableToken) {
        if (checkpointAgent.isInProgress()) {
            // prevent reader locking before checkpoint is released
            return false;
        }
        if (readerPool.lock(tableToken)) {
            if (tableMetadataPool.lock(tableToken)) {
                return true;
            } else {
                readerPool.unlock(tableToken);
            }
        }
        return false;
    }

    public boolean lockReadersByTableToken(TableToken tableToken) {
        if (checkpointAgent.isInProgress()) {
            // prevent reader locking before checkpoint is released
            return false;
        }
        return readerPool.lock(tableToken);
    }

    public boolean lockTableCreate(TableToken tableToken) {
        return createTableLock.putIfAbsent(tableToken.getTableName(), tableToken) == null;
    }

    public TableToken lockTableName(CharSequence tableName) {
        final int tableId = getNextTableId();
        return lockTableName(tableName, tableId, false, false, false);
    }

    @Nullable
    public TableToken lockTableName(CharSequence tableName, int tableId, boolean isView, boolean isMatView, boolean isWal) {
        return lockTableName(tableName, tableId, isView, isMatView, false, isWal);
    }

    @Nullable
    public TableToken lockTableName(CharSequence tableName, int tableId, boolean isView, boolean isMatView, boolean isLiveView, boolean isWal) {
        validNameOrThrow(tableName);
        final String tableNameStr = Chars.toString(tableName);
        final String dirName = TableUtils.getTableDir(configuration.mangleTableDirNames(), tableNameStr, tableId, isWal);
        return tableNameRegistry.lockTableName(tableNameStr, dirName, tableId, isView, isMatView, isLiveView, isWal);
    }

    @Nullable
    public TableToken lockTableName(CharSequence tableName, String dirName, int tableId, boolean isView, boolean isMatView, boolean isWal) {
        return lockTableName(tableName, dirName, tableId, isView, isMatView, false, isWal);
    }

    @Nullable
    public TableToken lockTableName(CharSequence tableName, String dirName, int tableId, boolean isView, boolean isMatView, boolean isLiveView, boolean isWal) {
        validNameOrThrow(tableName);
        final String tableNameStr = Chars.toString(tableName);
        return tableNameRegistry.lockTableName(tableNameStr, dirName, tableId, isView, isMatView, isLiveView, isWal);
    }

    /**
     * Locks the table's writer pool entry, closing a pooled writer, so that no writer opens until
     * {@link #unlockTableWriter(TableToken)}. See {@link WriterPool#lock(TableToken, String)}.
     *
     * @return null when locked, otherwise the reason it could not lock: the reason of the thread that owns the
     * entry, or {@link WriterPool#OWNERSHIP_REASON_MISSING} when the table lock file cannot be locked
     * @throws io.questdb.cairo.pool.ex.PoolClosedException when the pool has closed
     */
    public String lockTableWriter(TableToken tableToken, String lockReason) {
        return writerPool.lock(tableToken, lockReason);
    }

    public boolean lockWalWriters(TableToken tableToken) {
        return walWriterPool.lock(tableToken);
    }

    /**
     * Called by a writer open once the table's partition versions agree with a durable {@code _txn} or save point;
     * see {@link #isPartitionPurgeSafe(TableToken)}.
     */
    public void markPartitionPurgeSafe(TableToken tableToken) {
        partitionPurgeSafeTables.putIfAbsent(tableToken.getDirName(), tableToken);
    }

    /**
     * Mounts a retained protocol-owned execution for another executable segment.
     */
    public void mountSqlExecution(long ownerId, SqlExecutionContext executionContext) {
    }

    /**
     * Issues the next process-local live view lifecycle identity. Every registration of a
     * {@link LiveViewInstance}, a replica's included, must draw its identity from here, so that
     * {@link LiveViewCheckpointPurgeState} never binds two views to one slot.
     */
    public long nextLiveViewLifecycleIdentity() {
        final long identity = nextLiveViewLifecycleIdentity.getAndIncrement();
        if (identity <= 0) {
            throw CairoException.critical(0).put("live view lifecycle identity space exhausted");
        }
        return identity;
    }

    public boolean notifyDropped(TableToken tableToken) {
        return notifyDropped(tableToken, -1);
    }

    public boolean notifyDropped(TableToken tableToken, long lastSeqTxn) {
        if (tableNameRegistry.dropTable(tableToken)) {
            notifyPoolsTableDropped(tableToken, false);
            final MatViewRefreshTask matViewRefreshTask = tlMatViewRefreshTask.get();
            matViewRefreshTask.clear();
            matViewRefreshTask.baseTableToken = tableToken;
            matViewRefreshTask.operation = MatViewRefreshTask.INVALIDATE;
            matViewRefreshTask.invalidationReason = "table drop operation";
            notifyMatViewBaseTableCommit(matViewRefreshTask, lastSeqTxn >= 0 ? lastSeqTxn : tableSequencerAPI.lastTxn(tableToken));
            notifyViewStoresAboutDrop(tableToken);
            return true;
        }
        return false;
    }

    /**
     * Runs before a dropped WAL table's files are deleted, while its readers and writer are locked out.
     * Returns false when background work must drain before a later purge attempt.
     */
    public boolean notifyDroppedTablePurge(TableToken tableToken) {
        return true;
    }

    public void notifyLiveViewBaseTableCommit(TableToken baseTableToken, long seqTxn) {
        liveViewStateStore.notifyBaseTableCommit(baseTableToken, seqTxn);
    }

    public void notifyMatViewBaseTableCommit(MatViewRefreshTask task, long seqTxn) {
        matViewStateStore.notifyBaseTableCommit(task, seqTxn);
    }

    /**
     * Publishes notification of table transaction to the queue. The intent is to notify Apply2WalJob that
     * there are WAL files to be merged into the table. Notification can fail if the queue is full, in
     * which case it will have to be republished from a persisted storage. However, this method does not
     * care about that.
     *
     * @param tableToken table token of the table that has to be processed by the Apply2WalJob
     * @return true if the message was successfully put on the queue and false otherwise.
     */
    public boolean notifyWalTxnCommitted(@NotNull TableToken tableToken) {
        final Sequence pubSeq = messageBus.getWalTxnNotificationPubSequence();
        while (true) {
            long cursor = pubSeq.next();
            if (cursor > -1L) {
                WalTxnNotificationTask task = messageBus.getWalTxnNotificationQueue().get(cursor);
                task.of(tableToken);
                pubSeq.done(cursor);
                return true;
            } else if (cursor == -1L) {
                LOG.info().$("cannot publish WAL notifications, queue is full [current=").$(pubSeq.current())
                        .$(", table=").$(tableToken)
                        .I$();
                // queue overflow, throw away notification and notify a job to rescan all tables
                notifyWalTxnRepublisher(tableToken);
                return false;
            }
        }
    }

    /**
     * Asks CheckWalTransactionsJob to rescan the WAL tables at its paced interval, leaving every transaction
     * tracker as it is. A table whose initialised tracker lags its sequencer is notified again from that scan.
     */
    public void notifyWalTxnRepublisher() {
        unpublishedWalTxnCount.incrementAndGet();
    }

    /**
     * This is a workaround for notification queue full and other off-piste events. It includes a hack to
     * prevent repeated notifications by uninitializing the writer's transaction tracker.
     *
     * @param tableToken the destination table for the notification.
     */
    public void notifyWalTxnRepublisher(TableToken tableToken) {
        tableSequencerAPI.updateWriterTxns(tableToken, SeqTxnTracker.UNINITIALIZED_TXN, SeqTxnTracker.UNINITIALIZED_TXN);
        notifyWalTxnRepublisher();
    }

    /**
     * Extension point invoked only by the explicitly suspendable SQL circuit-breaker poll.
     * The base engine has no cooperative scheduling policy. Derived engines may use this
     * boundary to consult execution state owned by the currently mounted Fiber segment.
     */
    public void onSqlExecutionCooperativePoll() {
    }

    /**
     * Extension point invoked after a SQL execution has been published in the query registry and
     * its cancellation signal has been bound. The returned lease, when non-null, is owned by the
     * matching registry entry and is closed exactly once before that entry is recycled.
     * <p>
     * The base engine deliberately has no execution-admission or scheduling policy.
     */
    public @Nullable SqlExecutionLease onSqlExecutionRegistered(
            long queryId,
            SqlExecutionContext executionContext,
            FiberCancellationSignal cancellationSignal,
            long cancellationGeneration
    ) {
        return null;
    }

    public void print(CharSequence sql, MutableCharSink<?> sink) throws SqlException {
        print(sql, sink, rootExecutionContext);
    }

    public void print(CharSequence sql, MutableCharSink<?> sink, SqlExecutionContext executionContext) throws SqlException {
        sink.clear();
        try (
                RecordCursorFactory factory = select(sql, executionContext);
                RecordCursor cursor = factory.getCursor(executionContext)
        ) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
    }

    /**
     * Publishes the query text of a protocol-owned execution after compilation has classified
     * whether the statement contains secrets. The OSS engine has no protocol owner to update.
     */
    public void publishSqlExecutionQuery(
            long ownerId,
            CharSequence query,
            boolean containsSecret,
            SqlExecutionContext executionContext
    ) {
    }

    /**
     * Reads the in-band {@code maxBaseSeqTxn} of the last {@code LIVE_VIEW_DATA} block
     * <em>committed</em> to the view's own table, from its sequencer log and WAL-e
     * events. Used at restart to reconcile a {@code _lv.s} floor left stale by a crash
     * between the inline apply and the trailing persist. Returns {@code -1} when there
     * is no such block or the WAL-e is unreadable, so the caller safely leaves the
     * floor untouched.
     * <p>
     * Committed is not applied: the sequencer log names blocks the apply job may not
     * have materialised yet. A caller that moves a purge floor on this value must first
     * establish that the view's table has no committed-but-unapplied WAL - see
     * {@code LiveViewRefreshJob.reconcileAppliedFloorAfterRestart} - or it will release
     * the base WAL for rows that are not on disk.
     */
    public long readLiveViewAppliedMaxBaseSeqTxn(TableToken liveViewToken) {
        try (
                Path path = new Path();
                MemoryCMR txnLogMem = Vm.getCMRInstance(configuration.getBypassWalFdCache());
                WalEventReader walEventReader = new WalEventReader(configuration)
        ) {
            path.of(configuration.getDbRoot()).concat(liveViewToken);
            return WalUtils.readLiveViewMaxBaseSeqTxn(path, configuration, txnLogMem, walEventReader);
        }
    }

    /**
     * Rebases a hard-suspended WAL table ({@code ALTER TABLE ... REBASE WAL}): clones the applied data
     * into a new dir with a new tableId and a brand-new sequencer (seqTxn reset to 0), discarding all
     * non-applied WAL (including pending structural changes), marks the new table rebased and seeds two
     * empty transactions (so real data starts at seqTxn 3), then repoints the logical name to the
     * new dir and drops the old one. On the replica, the rebased new table is recorded in the replication
     * index so it stalls (keeps no empty data) until a physical copy of the table arrives.
     * <p>
     * Preconditions: WAL table (not a view) and hard-suspended (ALTER TABLE ... SUSPEND WAL).
     * <p>
     * Note: crash-recovery startup reconcile of {@code _rebase.state} markers and mat-view dependent
     * migration are tracked as follow-ups; the happy path leaves no marker behind.
     *
     * @return the new table token
     */
    public TableToken rebaseWalTable(TableToken oldToken) {
        return rebaseWalTable0(oldToken, null, false);
    }

    /**
     * Replica-side variant of {@link #rebaseWalTable(TableToken)}
     * ({@code ALTER TABLE ... REBASE WAL INTO '<dirName>'}). Instead of minting a fresh tableId/dir it
     * reconstructs the table into {@code targetDirName} - the dir the primary already chose for its rebase
     * - so the replica follows the primary's rebase (e.g. past a poison-pill WAL transaction that stalls
     * apply at the same seqTxn on both nodes) without a full physical copy. It does NOT mark the new table
     * rebased, so the replica keeps following replication into this dir; the empty seeds it commits are
     * local-only (never uploaded) and only advance the new sequencer to seqTxn 2 so the downloader
     * resumes from the primary's seqTxn 3 instead of stalling. Valid only on a read-only replica
     * (enforced by {@link #assertRebaseRole(boolean)}).
     *
     * @return the new table token
     */
    public TableToken rebaseWalTableInto(TableToken oldToken, String targetDirName) {
        return rebaseWalTable0(oldToken, targetDirName, true);
    }

    public void reconcileTableNameRegistryState() {
        tableNameRegistry.reconcile();
    }

    public void registerTableToken(TableToken tableToken) {
        tableNameRegistry.registerName(tableToken);
    }

    /**
     * Evicts pooled {@link TableMetadata} for a table whose {@code _meta} adaptive recovery replaced. Recovery
     * reads metadata itself, so the pool can hold entries of the schema before recovery, which WAL replay must
     * not see.
     * <p>
     * Leaves {@link #metadataCache} alone: it serves SQL metadata queries only, and at startup this runs from
     * {@link #completeInit()} before that cache exists, so the cache loads the restored {@code _meta}.
     */
    void resetTableMetadataForRecovery(TableToken tableToken) {
        if (!tableMetadataPool.lock(tableToken)) {
            throw CairoException.critical(0)
                    .put("could not evict stale metadata during adaptive recovery [table=")
                    .put(tableToken.getTableName()).put(']');
        }
        tableMetadataPool.unlock(tableToken);
    }

    @TestOnly
    public boolean releaseAllReaders() {
        boolean b1 = sequencerMetadataPool.releaseAll();
        boolean b2 = tableMetadataPool.releaseAll();
        return readerPool.releaseAll() & b1 & b2;
    }

    @TestOnly
    public void releaseAllWalWriters() {
        walWriterPool.releaseAll();
    }

    @TestOnly
    public void releaseAllViewWalWriters() {
        viewWalWriterPool.releaseAll();
    }

    @TestOnly
    public void releaseAllWriters() {
        writerPool.releaseAll();
    }

    /**
     * Force-reclaims writers the calling thread left checked out or locked. No-op on a healthy engine.
     */
    @TestOnly
    public int releaseCrashOrphanedWriters() {
        return writerPool.releaseCrashOrphanedWriters();
    }

    /**
     * Force-reclaims WAL writers the calling thread left checked out, in the view WAL pool too. No-op on a
     * healthy engine.
     */
    @TestOnly
    public int releaseCrashOrphanedWalWriters() {
        return walWriterPool.releaseCrashOrphanedTenants() + viewWalWriterPool.releaseCrashOrphanedTenants();
    }

    public boolean releaseIdleUnpoolableWalWriters() {
        boolean isRemoved = false;
        Throwable failure = null;
        try {
            isRemoved = walWriterPool.releaseIdleUnpoolable();
        } catch (Throwable th) {
            failure = th;
        }
        try {
            isRemoved |= viewWalWriterPool.releaseIdleUnpoolable();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailurePreferringError(failure, th);
        }
        CairoException.rethrowCleanupFailure(failure);
        return isRemoved;
    }

    /**
     * Closes the WAL writers, view WAL writers included, that sit idle in their pools, and leaves the writers
     * in use alone. A pooled WAL writer holds the lock of its WAL until it closes.
     */
    public void releaseIdleWalWriters() {
        try {
            walWriterPool.releaseIdle();
        } finally {
            viewWalWriterPool.releaseIdle();
        }
    }

    public boolean releaseInactive() {
        boolean useful = writerPool.releaseInactive();
        useful |= readerPool.releaseInactive();
        useful |= tableSequencerAPI.releaseInactive();
        useful |= sequencerMetadataPool.releaseInactive();
        useful |= tableMetadataPool.releaseInactive();
        useful |= walWriterPool.releaseInactive();
        useful |= viewWalWriterPool.releaseInactive();
        useful |= scoreboardPool.releaseInactive();
        return useful;
    }

    @TestOnly
    public void releaseInactiveTableSequencers() {
        walWriterPool.releaseInactive();
        tableSequencerAPI.releaseInactive();
    }

    @TestOnly
    public boolean reloadTableNames() {
        return reloadTableNames(null);
    }

    @TestOnly
    public boolean reloadTableNames(@Nullable ObjList<TableToken> convertedTables) {
        return tableNameRegistry.reload(convertedTables);
    }

    public void removeTableToken(TableToken tableToken) {
        tableNameRegistry.purgeToken(tableToken);
        tableSequencerAPI.purgeTxnTracker(tableToken.getDirName());
        notifyPoolsTableDropped(tableToken, true);
        PoolListener listener = getPoolListener();
        if (listener != null) {
            listener.onEvent(
                    PoolListener.SRC_TABLE_REGISTRY,
                    Thread.currentThread().threadId(),
                    tableToken,
                    PoolListener.EV_REMOVE_TOKEN,
                    (short) 0,
                    (short) 0
            );
        }
        walLocker.clearTable(tableToken);
    }

    /**
     * Removes a table from the runtime hard-suspend set. Called by
     * {@code ALTER TABLE ... RESUME WAL}. A table configured via
     * {@code cairo.wal.apply.suspended.tables} stays suspended until also removed from the config.
     */
    public void removeWalApplySuspended(TableToken tableToken) {
        tableSequencerAPI.setHardSuspended(tableToken, false);
    }

    public TableToken rename(
            SecurityContext securityContext,
            Path fromPath,
            MemoryMARW memory,
            CharSequence fromTableName,
            Path toPath,
            CharSequence toTableName
    ) {
        validNameOrThrow(fromTableName);
        validNameOrThrow(toTableName);

        final TableToken fromTableToken = verifyTableName(fromTableName);
        // a table the principal may not see fails exactly like a missing one does in verifyTableName()
        if (!securityContext.isTableVisible(fromTableToken)) {
            throw CairoException.tableDoesNotExist(fromTableName);
        }
        if (Chars.equalsIgnoreCaseNc(fromTableName, toTableName)) {
            return fromTableToken;
        }

        securityContext.authorizeTableRename(fromTableToken);
        TableToken toTableToken;
        if (fromTableToken != null) {
            if (fromTableToken.isWal()) {
                String toTableNameStr = Chars.toString(toTableName);
                toTableToken = tableNameRegistry.addTableAlias(toTableNameStr, fromTableToken);
                if (toTableToken != null) {
                    boolean renamed = false;
                    try {
                        if (isDeltaTable(fromTableToken)) {
                            final long seqTxn = renameDeltaTable(fromTableToken, toTableNameStr, securityContext);
                            LOG.info().$("renaming Delta table [from='").$safe(fromTableName)
                                    .$("', to='").$safe(toTableName)
                                    .$("', seqTxn=").$(seqTxn)
                                    .I$();
                            renamed = true;
                        } else {
                            try (WalWriter walWriter = getWalWriter(fromTableToken)) {
                                long seqTxn = walWriter.renameTable(fromTableName, toTableNameStr, securityContext);
                                LOG.info().$("renaming table [from='").$safe(fromTableName)
                                        .$("', to='").$safe(toTableName)
                                        .$("', wal=").$(walWriter.getWalId())
                                        .$("', seqTxn=").$(seqTxn)
                                        .I$();
                                renamed = true;
                            }
                        }
                        TableUtils.overwriteTableNameFile(
                                fromPath.of(configuration.getDbRoot()).concat(toTableToken),
                                memory,
                                configuration.getFilesFacade(),
                                toTableToken.getTableName()
                        );
                    } finally {
                        if (renamed) {
                            tableNameRegistry.rename(fromTableToken, toTableToken);
                            final TableToken refreshed = tableNameRegistry.getTableToken(toTableNameStr);
                            if (refreshed != null && refreshed.equals(toTableToken)) {
                                toTableToken = refreshed;
                            }
                            if (fromTableToken.isWal()) {
                                matViewStateStore.enqueueInvalidateDependentViews(fromTableToken, "table rename operation");
                            }
                            invalidateLiveViewsForBaseTable(fromTableToken, "base table rename");
                        } else {
                            LOG.info()
                                    .$("failed to rename table [from=").$safe(fromTableName)
                                    .$(", to=").$safe(toTableName)
                                    .I$();
                            tableNameRegistry.removeAlias(toTableToken);
                        }
                    }
                } else {
                    throw CairoException.nonCritical()
                            .put("cannot rename table, new name is already in use [table=").put(fromTableName)
                            .put(", toTableName=").put(toTableName)
                            .put(']');
                }
            } else {
                String lockedReason = lockAllAfterViewCompiles(fromTableToken, "renameTable");
                if (lockedReason == null) {
                    try {
                        // No readers exist for the table, no checkpoint
                        // it is ok to remove the scoreboard in case it's in memory implementation
                        scoreboardPool.remove(fromTableToken);
                        toTableToken = rename0(fromPath, fromTableToken, toPath, toTableName);
                        TableUtils.overwriteTableNameFile(
                                fromPath.of(configuration.getDbRoot()).concat(toTableToken),
                                memory,
                                configuration.getFilesFacade(),
                                toTableToken.getTableName()
                        );
                    } finally {
                        unlock(securityContext, fromTableToken, null, false);
                    }
                    tableNameRegistry.dropTable(fromTableToken);
                } else {
                    LOG.error()
                            .$("could not lock and rename [from=").$safe(fromTableName)
                            .$("', to=").$safe(toTableName)
                            .$("', reason=").$(lockedReason)
                            .I$();
                    throw EntryUnavailableException.instance(lockedReason);
                }
            }

            enqueueCompileView(fromTableToken);
            enqueueCompileView(toTableToken);
            getDdlListener(fromTableToken).onTableRenamed(fromTableToken, toTableToken);

            return toTableToken;
        } else {
            LOG.error().$("cannot rename, table does not exist [table=").$safe(fromTableName).I$();
            throw CairoException.nonCritical().put("cannot rename, table does not exist [table=").put(fromTableName).put(']');
        }
    }

    // Records the definition in the format version this build records, which the view WAL event carries, so a replica
    // records it in the same version, see ApplyWal2TableJob.
    public void replaceViewDefinition(
            TableToken viewToken,
            @NotNull String viewSql,
            @NotNull LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies,
            BlockFileWriter blockFileWriter,
            Path path
    ) {
        final long seqTxn;
        try (ViewWalWriter walWriter = getViewWalWriter(viewToken)) {
            seqTxn = walWriter.replaceViewDefinition(viewSql, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            updateViewDefinition(viewToken, viewSql, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION, seqTxn, blockFileWriter, path);
        }
    }

    /**
     * Un-poisons the engine after a test injected a durability failure, and restores the default handler,
     * which only fences the engine. Production never un-poisons: ServerMain halts on the first failure. The test
     * stands for a restart, so no table is purge-safe until a writer opens it again.
     */
    @TestOnly
    public void resetDurabilityFailure() {
        partitionPurgeSafeTables.clear();
        durabilityFailure.set(null);
        durabilityFailureHandler = failure -> {
        };
    }

    @TestOnly
    public void resetFrameFactory() {
        frameFactory.close();
        frameFactory = new FrameFactory(configuration, messageBus);
    }

    @TestOnly
    public void resetNameRegistryMemory() {
        tableNameRegistry.resetMemory();
    }

    public RecordCursorFactory select(CharSequence selectSql, SqlExecutionContext sqlExecutionContext) throws SqlException {
        try (SqlCompiler compiler = getSqlCompiler()) {
            return select(compiler, selectSql, sqlExecutionContext);
        }
    }

    @TestOnly
    public void setClosing(boolean closing) {
        this.closing = closing;
    }

    public void setConfigReloader(@NotNull ConfigReloader configReloader) {
        this.configReloader = configReloader;
    }

    public void setDdlListener(@NotNull DdlListener ddlListener) {
        this.ddlListener = ddlListener;
    }

    public void setDurabilityFailureHandler(@NotNull DurabilityFailureHandler durabilityFailureHandler) {
        this.durabilityFailureHandler = durabilityFailureHandler;
    }

    public void setDurableAckRegistry(@NotNull DurableAckRegistry durableAckRegistry) {
        this.durableAckRegistry = durableAckRegistry;
    }

    public void setLocalDurabilityPolicy(@NotNull LocalDurabilityPolicy localDurabilityPolicy) {
        this.localDurabilityPolicy = localDurabilityPolicy;
        localDurabilityPolicyVersion.incrementAndGet();
    }

    @TestOnly
    public void setPoolListener(PoolListener poolListener) {
        this.tableMetadataPool.setPoolListener(poolListener);
        this.sequencerMetadataPool.setPoolListener(poolListener);
        this.writerPool.setPoolListener(poolListener);
        this.readerPool.setPoolListener(poolListener);
        this.walWriterPool.setPoolListener(poolListener);
        this.viewWalWriterPool.setPoolListener(poolListener);
    }

    @TestOnly
    public void setReaderListener(ReaderPool.ReaderListener readerListener) {
        readerPool.setTableReaderListener(readerListener);
    }

    /**
     * Sets a callback to be invoked after {@link #hydrateRecentWriteTracker()} completes.
     * This is primarily for testing to avoid sleep-based synchronization.
     *
     * @param callback the callback to invoke, or null to clear
     */
    @TestOnly
    public void setRecentWriteTrackerHydrationCallback(Runnable callback) {
        this.recentWriteTrackerHydrationCallback = callback;
    }

    @TestOnly
    public void setUp() {
    }

    /**
     * Sets a callback that a DROP, RENAME or TRUNCATE of a non-WAL table runs each time after it
     * scanned the pools for the threads that hold its table, see {@link #awaitViewCompiles}, and
     * before it looks these threads up among the threads that run view compile runs.
     *
     * @param callback the callback to invoke, or null to clear
     */
    @TestOnly
    public void setViewCompileHolderLookupCallback(Runnable callback) {
        this.viewCompileHolderLookupCallback = callback;
    }

    /**
     * Sets a callback that a DROP, RENAME or TRUNCATE of a non-WAL table runs after a failed lock
     * attempt that a view compile run overlapped, each time before it scans the pools for the
     * threads that hold its table, see {@link #awaitViewCompiles}.
     *
     * @param callback the callback to invoke, or null to clear
     */
    @TestOnly
    public void setViewCompileHolderScanCallback(Runnable callback) {
        this.viewCompileHolderScanCallback = callback;
    }

    /**
     * Sets a callback that a DROP or RENAME of a non-WAL table runs after it waited for view
     * compile runs, or found that nothing holds its table any more, and found its table under the
     * same name, right before it tries the lock again.
     *
     * @param callback the callback to invoke, or null to clear
     */
    @TestOnly
    public void setViewCompileRetryCallback(Runnable callback) {
        this.viewCompileRetryCallback = callback;
    }

    public void setWalDirectoryPolicy(@NotNull WalDirectoryPolicy walDirectoryPolicy) {
        this.walDirectoryPolicy = walDirectoryPolicy;
    }

    public void setWalListener(@NotNull WalListener walListener) {
        this.walListener = walListener;
    }

    @TestOnly
    public void setWalLocker(@NotNull WalLocker walLocker) {
        this.walLocker = walLocker;
    }

    public boolean shouldPoolWalWriter(TableToken tableToken) {
        return true;
    }

    public void signalClose() {
        closing = true;

        // Drain parked SQL waiters before worker pools halt: each waiter's continuation
        // gets its shutdown flag set and a scheduleResume, so workers (still RUNNING at
        // this point) remount them, the bodies observe isShuttingDown(), and unwind.
        // Without this, WorkerPool.halt() blocks on conts that nothing else will fire,
        // for at least getQueryContinuationWakeIntervalMillis() and potentially forever.
        // Order matters: timerShards.shutdown() MUST run before any worker pool halts.
        timerShards.shutdown();
    }

    public boolean signalClose(long deadlineNanos) {
        closing = true;
        return timerShards.shutdown(deadlineNanos);
    }

    public void snapshotCreate(SqlExecutionCircuitBreaker circuitBreaker) throws SqlException {
        checkpointAgent.checkpointCreate(circuitBreaker, true, false);
    }

    /**
     * Reconciles {@code state}'s cached {@link MatViewDefinition} against {@code dependentViewGraph}
     * when they differ. After a role-promote Window P2 race where {@code ApplyWal2TableJob} applies
     * an {@code ALTER MATERIALIZED VIEW} ({@code WalTxnType.SQL} or {@code WalTxnType.MAT_VIEW_DEFINITION})
     * against {@code NoOpMatViewStateStore} before {@code ForwardingMatViewStateStore.swapDelegate(target)},
     * {@code dependentViewGraph} holds the applied definition while {@code state.viewDefinition} remains
     * stale even when {@code pendingRefreshWalSeqTxn == -1} (for example, {@code MAT_VIEW_DEFINITION} on
     * promote or a transaction that replicates after {@code loadMatViewUnappliedWal()} returns early).
     * <p>
     * In steady state ({@code graphDef == stateDef}), this method performs one lock-free map lookup and a
     * reference-equality check with zero allocation and zero calls to
     * {@link MatViewStateStore#syncViewDefinition}. When they differ, updating {@code state.viewDefinition}
     * via CAS publishes the newer definition before the caller uses it (preserving
     * {@code MatViewRefreshJob.readFullRefreshDefinition()} and {@code findRefreshIntervals()} Dekker
     * ordering) while leaving {@code pendingRefreshWalSeqTxn} intact so the next refresh still overlays
     * {@code _mv.s}.
     */
    public @NotNull MatViewDefinition syncMatViewDefinition(@NotNull TableToken viewToken, @NotNull MatViewState state) {
        return syncMatViewDefinition(viewToken, state, matViewStateStore);
    }

    public @NotNull MatViewDefinition syncMatViewDefinition(
            @NotNull TableToken viewToken,
            @NotNull MatViewState state,
            @NotNull MatViewStateStore targetStore
    ) {
        final MatViewDefinition stateDef = state.getViewDefinition();
        final MatViewDefinition graphDef = dependentViewGraph.getViewDefinition(viewToken);
        if (graphDef != null && graphDef != stateDef) {
            targetStore.syncViewDefinition(viewToken, state, stateDef, graphDef);
            return state.getViewDefinition();
        }
        return stateDef;
    }

    public boolean tryLockWalPurgeJob(long timeout, TimeUnit timeUnit) {
        boolean isLocked = tryLockWalPurgeJob0(timeout, timeUnit);
        if (isLocked) {
            backupSeqPartLock.onLocked();
        }
        return isLocked;
    }

    public void unlock(
            @SuppressWarnings("unused") SecurityContext securityContext,
            TableToken tableToken,
            @Nullable TableWriter writer,
            boolean newTable
    ) {
        verifyTableToken(tableToken);
        unlockTableUnsafe(tableToken, writer, newTable);
        LOG.info().$("unlocked [table=").$(tableToken).$("]").$();
    }

    public void unlockReaders(TableToken tableToken) {
        verifyTableToken(tableToken);
        readerPool.unlock(tableToken);
    }

    public void unlockReadersAndMetadata(TableToken tableToken) {
        readerPool.unlock(tableToken);
        tableMetadataPool.unlock(tableToken);
    }

    public void unlockTableCreate(TableToken tableToken) {
        createTableLock.remove(tableToken.getTableName(), tableToken);
    }

    public void unlockTableName(TableToken tableToken) {
        tableNameRegistry.unlockTableName(tableToken);
    }

    public void unlockTableWriter(TableToken tableToken) {
        writerPool.unlock(tableToken);
    }

    public void unlockWalPurgeJob() {
        walPurgeJobLock.unlock();
    }

    /**
     * True when a failed flush must stop this engine: the failure carries the data-sync flag and the commit mode
     * resolved for this engine's role promises power-loss durability (SYNC, ADAPTIVE; a replica resolves ADAPTIVE
     * to NOSYNC, the object store holding the durable copy). NOSYNC and ASYNC promise nothing on a power loss:
     * there a failed flush fails only the operation that ran it, as before adaptive commit. This is the one rule;
     * the failure is decided here when it is created ({@link CairoException#dataSyncFailure}) and again by any
     * handler it reaches. A caller that does more than stop the engine, such as distressing its writer, keys it on
     * this.
     */
    public boolean isDataSyncFailureFatal(Throwable failure) {
        return CommitMode.isPowerLossDurable(getResolvedCommitMode())
                && CairoException.isDataSyncFailure(failure);
    }

    public boolean isDurabilityFailed() {
        return durabilityFailure.get() != null;
    }

    /**
     * Permanently poisons this engine after a failed flush when {@link #isDataSyncFailureFatal(Throwable)} says the
     * commit mode requires it; otherwise returns, and the caller fails the operation as before adaptive commit.
     * The commit-mode rule lives here, not at the call sites. The first failure wins. The callback is invoked only
     * by the first failing thread. It must hard-stop production; standalone and test callbacks may return, in which
     * case this method throws a CairoError and every later write acquire is rejected by
     * {@link #throwIfDurabilityFailed()}.
     */
    public void handleDataSyncFailure(Throwable failure) {
        if (isDataSyncFailureFatal(failure)) {
            throw poisonEngine(failure);
        }
    }

    /**
     * {@link #handleDataSyncFailure(Throwable)} in every commit mode. Only for a stop decided for every mode: the
     * flush after the WAL replay before a conversion to non-WAL, and the Enterprise promote flush.
     */
    public void handleDataSyncFailureInEveryMode(Throwable failure) {
        throw poisonEngine(failure);
    }

    /**
     * {@link #handleDataSyncFailure(Throwable)} for a cleanup path. When the failure is fatal it poisons the engine
     * and invokes the callback exactly as that method does, but returns the CairoError instead of throwing it, so
     * the caller can finish releasing resources and throw it last. Fail-stop is in force from this call on: every
     * later write acquire is rejected whether or not the caller has thrown yet. Returns null when the failure is
     * not fatal under the commit mode.
     */
    public @Nullable CairoError poisonOnDataSyncFailure(Throwable failure) {
        return isDataSyncFailureFatal(failure) ? poisonEngine(failure) : null;
    }

    public void throwIfDurabilityFailed() {
        final DurabilityFailure failure = durabilityFailure.get();
        if (failure != null) {
            throw new CairoError("engine is poisoned by a failed durability barrier [" + failure + "]");
        }
    }

    public void unlockWalWriters(TableToken tableToken) {
        walWriterPool.unlock(tableToken, true);
    }

    /**
     * Unmounts a retained protocol-owned execution while preserving its lifetime owner.
     */
    public void unmountSqlExecution(long ownerId, SqlExecutionContext executionContext) {
    }

    public long update(CharSequence updateSql, SqlExecutionContext sqlExecutionContext) throws SqlException {
        return update(updateSql, sqlExecutionContext, null);
    }

    public long update(CharSequence updateSql, SqlExecutionContext sqlExecutionContext, @Nullable SCSequence eventSubSeq) throws SqlException {
        try (SqlCompiler compiler = getSqlCompiler()) {
            while (true) {
                try {
                    CompiledQuery cc = compiler.compile(updateSql, sqlExecutionContext);
                    switch (cc.getType()) {
                        case UPDATE:
                            try (
                                    // update operation is stashed in the compiled query,
                                    // and it has to be released to avoid memory leak
                                    UpdateOperation ignore = cc.getUpdateOperation();
                                    OperationFuture future = cc.execute(eventSubSeq)
                            ) {
                                future.await();
                                return future.getAffectedRowsCount();
                            }
                        case INSERT:
                            throw SqlException.$(0, "use insert()");
                        case DROP:
                            throw SqlException.$(0, "use drop()");
                        case SELECT:
                            throw SqlException.$(0, "use select()");
                    }
                } catch (TableReferenceOutOfDateException ex) {
                    // retry, e.g. continue
                } catch (SqlException ex) {
                    if (Chars.contains(ex.getFlyweightMessage(), "cached query plan cannot be used because table schema has changed")) {
                        continue;
                    }
                    throw ex;
                }
            }
        }
    }

    public void updateViewDefinition(
            TableToken viewToken,
            @NotNull String viewSql,
            @NotNull LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies,
            int formatVersion,
            long seqTxn,
            BlockFileWriter blockFileWriter,
            Path path
    ) {
        path.of(configuration.getDbRoot());
        if (viewGraph.updateView(viewToken, viewSql, dependencies, formatVersion, seqTxn, blockFileWriter, path)) {
            viewStateStore.enqueueCompile(viewToken);
        }
    }

    /**
     * Returns the applied structure version, which the sequencer matches when no schema change is pending.
     */
    public long validateDeltaTableSwitch(TableToken tableToken) {
        return validateDeltaTableSwitch(tableToken, null);
    }

    /**
     * Returns the applied structure version, and writes the applied seqTxn into {@code outSeqTxn[0]} when provided.
     */
    public long validateDeltaTableSwitch(TableToken tableToken, @Nullable long[] outSeqTxn) {
        TableToken current = verifyTableToken(tableToken);
        if (isReadOnlyMode()) {
            throw CairoException.readOnlyAccess();
        }
        if (!current.isWal() || current.isView() || current.isMatView() || current.isLiveView()
                || current.isSystem() || current.isProtected()) {
            throw CairoException.nonCritical().put("Delta conversion requires an ordinary WAL table");
        }
        if (!isDeltaTableSupported()) {
            throw CairoException.nonCritical().put("Delta table writer is not available");
        }
        validateDeltaTableSwitchDependencies(current);
        try (TableReader reader = getReader(current); Path path = new Path()) {
            TableReaderMetadata metadata = reader.getMetadata();
            if (!PartitionBy.isPartitioned(metadata.getPartitionBy()) || metadata.getTimestampIndex() < 0) {
                throw CairoException.nonCritical().put("Delta tables require partitioning and a designated timestamp");
            }
            if (metadata.getTtlHoursOrMonths() != 0) {
                throw CairoException.nonCritical().put("TTL is not supported for Delta tables");
            }
            TxReader tx = reader.getTxFile();
            for (int i = 0, n = tx.getPartitionCount(); i < n; i++) {
                final long timestamp = tx.getPartitionTimestampByIndex(i);
                path.of(configuration.getDbRoot()).concat(current);
                TableUtils.setPathForNativePartition(path, metadata.getTimestampType(), metadata.getPartitionBy(),
                        timestamp, tx.getPartitionNameTxn(i));
                if (tx.isPartitionRemotelyServed(i) || configuration.getFilesFacade().isSoftLink(path.$())) {
                    throw CairoException.nonCritical().put("Delta conversion requires local partition sources");
                }
                if (!tx.canNormalizePartitionForDelta(i)) {
                    throw CairoException.nonCritical().put("Delta conversion cannot normalize this partition layout");
                }
            }
            if (configuration.getFilesFacade().exists(path.of(configuration.getDbRoot()).concat(current).concat(io.questdb.cairo.wal.WalUtils.CONVERT_FILE_NAME).$())) {
                throw CairoException.nonCritical().put("table already has a pending type conversion");
            }
            if (outSeqTxn != null) {
                outSeqTxn[0] = tx.getSeqTxn();
            }
            return tx.getColumnStructureVersion();
        }
    }

    public void validateDeltaTableSwitchDependencies(TableToken tableToken) {
        final ObjList<TableToken> dependents = new ObjList<>();
        dependentViewGraph.getDependentViews(tableToken, dependents);
        if (dependents.size() > 0 || dependentViewGraph.hasPendingDependentView(tableToken)) {
            throw CairoException.nonCritical().put("Delta conversion of a view base table is not supported");
        }
    }

    public TableToken verifyTableName(final CharSequence tableName) {
        TableToken tableToken = tableNameRegistry.getTableToken(tableName);
        if (tableToken == null) {
            throw CairoException.tableDoesNotExist(tableName);
        }
        if (tableToken == TableNameRegistry.LOCKED_TOKEN) {
            throw CairoException.nonCritical().put("table name is reserved [table=").put(tableName).put("]");
        }
        if (tableToken == TableNameRegistry.LOCKED_DROP_TOKEN) {
            throw CairoException.tableDoesNotExist(tableName);
        }
        return tableToken;
    }

    public TableToken verifyTableName(final CharSequence tableName, int lo, int hi) {
        StringSink sink = Misc.getThreadLocalSink();
        sink.put(tableName, lo, hi);
        return verifyTableName(sink);
    }

    /**
     * Returns the registry's token for the table, which can carry a newer write mode than {@code tableToken}.
     */
    @NotNull
    public TableToken verifyTableToken(TableToken tableToken) {
        TableToken currentToken = tableNameRegistry.getTableToken(tableToken.getTableName());
        if (!isTableTokenCurrent(tableToken, currentToken)) {
            throw TableReferenceOutOfDateException.of(tableToken, tableToken.getTableId(), currentToken.getTableId(), currentToken.getTableId(), -1);
        }
        return currentToken;
    }

    public void verifyViewToken(TableToken tableToken, long expectedTxn) {
        TableToken tt = tableNameRegistry.getTableToken(tableToken.getTableName());
        if (tt == null || TableNameRegistry.isLocked(tt)) {
            throw CairoException.tableDoesNotExist(tableToken.getTableName());
        }
        if (!tt.equals(tableToken)) {
            throw TableReferenceOutOfDateException.of(tableToken, tableToken.getTableId(), tt.getTableId(), tt.getTableId(), -1);
        }
        ViewDefinition vd = viewGraph.getViewDefinition(tableToken);
        if (vd == null) {
            // there is a race: tt.equals() passed but view definition got removed meanwhile
            throw TableReferenceOutOfDateException.of(tableToken, tableToken.getTableId(), tt.getTableId(), tt.getTableId(), -1);
        }
        if (vd.getSeqTxn() != expectedTxn) {
            throw TableReferenceOutOfDateException.ofOutdatedView(tableToken, expectedTxn, vd.getSeqTxn());
        }
    }

    private static TableWriter checkLegacyWriterMode(TableWriter writer) {
        // Conversion can finish between the admission check and acquiring this writer.
        if (writer != null && writer.getMetadata().getWriteMode() == TableWriteMode.DELTA_RUNS) {
            writer.close();
            throw CairoException.nonCritical().put("legacy writer commands are not supported for Delta tables");
        }
        return writer;
    }

    /**
     * The non-timestamp dedup key of a live view's own table, or
     * {@link LiveViewCheckpointOutputUniqueness#NO_KEY_COLUMN} when it carries none or more than
     * one. A restart reads it from {@code _meta} because a view keeps the identity however the
     * configuration moves. More than one flag yields no key: an upsert on a pair that is not the
     * table's whole key would collapse rows the repair never checked.
     */
    private static int dedupKeyColumnIndexOf(RecordMetadata metadata) {
        int keyColumnIndex = LiveViewCheckpointOutputUniqueness.NO_KEY_COLUMN;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (i == metadata.getTimestampIndex() || !metadata.isDedupKey(i)) {
                continue;
            }
            if (keyColumnIndex != LiveViewCheckpointOutputUniqueness.NO_KEY_COLUMN) {
                return LiveViewCheckpointOutputUniqueness.NO_KEY_COLUMN;
            }
            keyColumnIndex = i;
        }
        return keyColumnIndex;
    }

    private static TableReader checkReaderVersion(TableToken tableToken, long metadataVersion, TableReader reader) {
        final int tableId = tableToken.getTableId();
        if ((metadataVersion > -1 && reader.getMetadataVersion() != metadataVersion)
                || (tableId > -1 && reader.getMetadata().getTableId() != tableId)) {
            TableReferenceOutOfDateException ex = TableReferenceOutOfDateException.of(
                    tableToken,
                    tableId,
                    reader.getMetadata().getTableId(),
                    metadataVersion,
                    reader.getMetadataVersion()
            );
            reader.close();
            throw ex;
        }
        return reader;
    }

    private static void insert(
            CompiledQuery cq,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        switch (cq.getType()) {
            case INSERT:
            case INSERT_AS_SELECT:
                try (
                        InsertOperation insertOperation = cq.popInsertOperation();
                        InsertMethod insertMethod = insertOperation.createMethod(sqlExecutionContext)
                ) {
                    insertMethod.execute(sqlExecutionContext);
                    insertMethod.commit();
                }
                break;
            case SELECT:
                throw SqlException.$(0, "use select()");
            case DROP:
                throw SqlException.$(0, "use drop()");
            default:
                throw SqlException.$(0, "use ddl()");
        }
    }

    // Tells whether an open of a table failed in a way that opening the table's writer may repair,
    // such as a crash during a _meta swap. A locked pool means that another thread holds the table,
    // as DROP, RENAME and the purge of a dropped table do, and a missing table directory means that
    // a DROP or RENAME moved it away. A repair fixes neither: it would fail and log a critical
    // error, or take the writer that the lock holder or a later INSERT needs.
    private static boolean isRepairable(CairoException e) {
        return !(e instanceof EntryLockedException) && !e.isTableDoesNotExist();
    }

    // Tells whether the token's name still maps to the token in the name registry. Throws when the
    // name maps to no table, or to a name that a DROP or a CREATE in progress has reserved.
    private static boolean isTableTokenCurrent(TableToken tableToken, @Nullable TableToken registeredToken) {
        if (registeredToken == null || TableNameRegistry.isLocked(registeredToken)) {
            throw CairoException.tableDoesNotExist(tableToken.getTableName());
        }
        return registeredToken.equals(tableToken);
    }

    private static boolean isUnderRoot(CharSequence path, @Nullable CharSequence root) {
        if (root == null || root.isEmpty()) {
            return false;
        }
        // The OS names a file by its real path; the configured root may go through a link.
        String dir;
        try {
            dir = java.nio.file.Path.of(root.toString()).toRealPath().toString();
        } catch (Throwable th) {
            dir = root.toString();
        }
        final int len = dir.length() > 1 && dir.charAt(dir.length() - 1) == Files.SEPARATOR ? dir.length() - 1 : dir.length();
        return Chars.startsWith(path, dir.substring(0, len))
                && (path.length() == len || path.charAt(len) == Files.SEPARATOR);
    }

    private static void logMatViewLoadFailure(TableToken tableToken, Throwable th) {
        // errorW: a full log ring must not drop the only record of why the view is missing
        final LogRecord rec = LOG.errorW().$("could not load materialized view [view=").$(tableToken);
        if (th instanceof CairoException ce) {
            rec.$(", msg=").$safe(ce.getFlyweightMessage())
                    .$(", errno=").$(ce.getErrno());
        } else {
            rec.$(", msg=").$safe(th.getMessage());
        }
        rec.I$();
    }

    /**
     * Pass 2 of the ANCHOR EXPRESSION validator — the function-property half applied to
     * the post-constant-fold
     * Function tree. Rejects fold-to-constant top-level expressions, runtime-state
     * functions ({@code now()}, {@code current_timestamp}, ...), random functions,
     * non-deterministic functions, and aggregations. Pass 1 (AST-level rejects of
     * subqueries, bind variables, and well-known runtime/random function names by
     * token) lives in {@code SqlParser.walkAnchorExpressionForPurity}.
     * <p>
     * Walks the Function tree in pre-order: checks fire on the parent before
     * recursing into args. {@code BinaryFunction} / {@code UnaryFunction} et al.
     * propagate {@code isRandom} / {@code isNonDeterministic} from children, so the
     * recursion descends to surface the offending leaf's name in the error message.
     * <p>
     * The {@code isConstant()} check is gated by {@code isTopLevel} since constant
     * subexpressions are routine (e.g. the {@code '1d'} stride in
     * {@code timestamp_floor('1d', ts)}). The semantic guarantee is "the top-level
     * value depends on row data," which equals "the top-level expression is not
     * constant" post-fold.
     */
    private static void validateAnchorPurity(Function fn, int rootPosition, boolean isTopLevel) throws SqlException {
        if (fn == null) {
            return;
        }
        if (isTopLevel) {
            if (fn.isConstant()) {
                throw SqlException.$(rootPosition, "ANCHOR EXPRESSION must not be a constant");
            }
            validateAnchorReturnType(fn, rootPosition);
        }
        if (fn.isRandom() || fn.isRuntimeConstant() || fn.isNonDeterministic()) {
            throw SqlException.$(rootPosition, "ANCHOR EXPRESSION must be deterministic; ")
                    .put(fn.getName()).put("() is not allowed");
        }
        if (fn instanceof GroupByFunction) {
            throw SqlException.$(rootPosition, "ANCHOR EXPRESSION must not contain aggregation; ")
                    .put(fn.getName()).put("() is not allowed");
        }
        if (fn instanceof UnaryFunction u) {
            validateAnchorPurity(u.getArg(), rootPosition, false);
        } else if (fn instanceof BinaryFunction b) {
            validateAnchorPurity(b.getLeft(), rootPosition, false);
            validateAnchorPurity(b.getRight(), rootPosition, false);
        } else if (fn instanceof TernaryFunction t) {
            validateAnchorPurity(t.getLeft(), rootPosition, false);
            validateAnchorPurity(t.getCenter(), rootPosition, false);
            validateAnchorPurity(t.getRight(), rootPosition, false);
        } else if (fn instanceof MultiArgFunction m) {
            ObjList<Function> args = m.args();
            if (args != null) {
                for (int i = 0, n = args.size(); i < n; i++) {
                    validateAnchorPurity(args.getQuick(i), rootPosition, false);
                }
            }
        }
    }

    /**
     * Rejects anchor expressions whose top-level return type is not TIMESTAMP,
     * LONG, or INT. Other scalar primitives (BOOLEAN, DOUBLE, STRING, SYMBOL)
     * and composite types (ARRAY, GEOHASH, BINARY, INTERVAL, ...) cannot flow
     * through the anchor map's LONG slot. Catching the type mismatch at
     * CREATE keeps the failure visible to the operator instead of waiting for
     * the first refresh cycle to surface it.
     */
    private static void validateAnchorReturnType(Function fn, int position) throws SqlException {
        final int tag = ColumnType.tagOf(fn.getType());
        if (tag != ColumnType.TIMESTAMP && tag != ColumnType.LONG && tag != ColumnType.INT) {
            throw SqlException.$(position, "ANCHOR EXPRESSION must return TIMESTAMP, LONG, or INT; got ")
                    .put(ColumnType.nameOf(fn.getType()));
        }
    }

    /**
     * Rejects an output column whose type no table can store. The view's table takes the
     * SELECT's metadata as is, and its WAL writer refuses such a column
     * (WalWriter.configureNullSetters), so every refresh would fault until the view
     * invalidates itself. The message advises a replacement only where one keeps the value:
     * a cast to any type for an untyped NULL (CREATE TABLE AS SELECT's wording), and the two
     * bounds for an INTERVAL, which keep its precision where a cast to a string keeps
     * milliseconds only. Nothing takes the place of a text[].
     */
    private static void validateLiveViewColumnTypes(RecordMetadata metadata, IntList columnPositions) throws SqlException {
        // one top-level projection item per output column: the parser rejects wildcards, and
        // validateLiveViewFactory every shape but a projection over the window over the base scan
        assert columnPositions.size() == metadata.getColumnCount();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final int columnType = metadata.getColumnType(i);
            // isPersisted() takes a tag: an INTERVAL carries its timestamp kind above the tag
            final short columnTag = ColumnType.tagOf(columnType);
            if (!ColumnType.isPersisted(columnTag)) {
                final CharSequence columnName = metadata.getColumnName(i);
                final SqlException e = SqlException.$(columnPositions.getQuick(i), "cannot create ")
                        .put(ColumnType.nameOf(columnType)).put("-type column");
                switch (columnTag) {
                    case ColumnType.NULL -> e.put(", please use type cast, e.g. ").put(columnName).put("::type");
                    case ColumnType.INTERVAL -> e.put(", please use interval_start(").put(columnName)
                            .put("), interval_end(").put(columnName).put(')');
                    default -> e.put(" [column=").put(columnName).put(']');
                }
                throw e;
            }
        }
    }

    /**
     * Validates the compiled SELECT shape against the live-view contract and returns the
     * decomposed plan, so the caller can resolve the base scan's column dependencies and
     * the refresh path can rebuild the same chain over WAL segment rows.
     * <p>
     * The shape grammar itself lives in {@link LiveViewCompiledPlan}, which both this
     * validator and {@code LiveViewRefreshJob} walk; what stays here is everything that
     * needs more than the tree's shape - the per-window-function contract, and the leaf
     * scan's own properties.
     */
    private static LiveViewCompiledPlan validateLiveViewFactory(
            RecordCursorFactory factory,
            TableToken baseTableToken,
            int position
    ) throws SqlException {
        final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, position);

        // incremental refresh only handles window functions that emit a value per input row
        // without looking ahead or buffering state across multiple passes
        ObjList<WindowFunction> fns = plan.getWindowFactory().getWindowFunctions();
        for (int i = 0, n = fns.size(); i < n; i++) {
            validateLiveViewWindowFunction(fns.getQuick(i), position);
        }

        final PageFrameRecordCursorFactory pfrcf = plan.getPageFrameFactory();
        if (pfrcf.hasFilter() || pfrcf.usesIndex()) {
            // Defensive: WhereClauseParser is supposed to have suppressed indexed-symbol key
            // extraction for live view compiles, so the planner shouldn't produce an indexed
            // row cursor factory here. If it ever does, the intrinsic predicate lives in the
            // row cursor, invisible to the incremental refresh path (which applies only the
            // residual filter Function), and rows would slip through unfiltered.
            throw SqlException.$(position, "live view select produced an indexed row cursor factory unexpectedly");
        }
        if (pfrcf.isIntervalScan()) {
            // A WHERE on the designated timestamp compiles into an interval scan whose
            // predicate lives in the frame cursor rather than a residual filter Function.
            // The incremental refresh path never sees it, so every base row would slip
            // through. There is no residual-filter analogue to fall back on, so reject.
            throw SqlException.$(position, "live view select cannot filter on the designated timestamp yet");
        }
        if (pfrcf.getScanDirection() != RecordCursorFactory.SCAN_DIRECTION_FORWARD) {
            // ORDER BY <designated ts> DESC elides its Sort into a backward page frame scan, so
            // the tree keeps the shape the generic ORDER BY reject above looks for. Incremental
            // refresh drives rows in ascending WAL arrival order, so an order-sensitive window
            // would compute in the opposite order and silently persist.
            throw SqlException.$(position, "live view select cannot ORDER BY the designated timestamp in descending order");
        }
        TableToken scannedToken = pfrcf.getTableToken();
        // unreachable in practice: the SELECT is compiled against the declared base
        // table, so the scanned token always matches it. Kept as a defensive backstop.
        if (scannedToken == null || !scannedToken.equals(baseTableToken)) {
            throw SqlException.$(position, "live view select must read from the declared base table");
        }
        return plan;
    }

    /**
     * Rejects a view whose output designated timestamp is not the base table's designated
     * timestamp. A SELECT can name its own with a {@code TIMESTAMP(col)} clause on the FROM
     * ({@code SELECT ts2, ... FROM base TIMESTAMP(ts2)}), and nothing else turns that shape
     * away: it keeps the plain pass-through projection every shape check above looks for.
     * <p>
     * The refresh job compares two timestamps that only such a view can put in different
     * column spaces. Its O3 detection tests a base commit's minimum timestamp - which
     * {@code WalTxnDetails} reports in the BASE's designated-timestamp space - against
     * {@code latestSeenTs}, which the row loop stamps from the OUTPUT row's designated
     * timestamp ({@code outRecord.getTimestamp(cursorTimestampIndex)}). Across two different
     * columns the compare is meaningless: a commit that arrives late in the output space
     * still reads as forward progress, so nothing diverts it to the O3 replay and its rows
     * append straight into the un-flushed lead.
     * <p>
     * That lands the in-memory tier's rows out of ascending timestamp order, which the tier
     * relies on outright - {@code seamTs} takes the slot's first row as its minimum, and
     * eviction binary-searches the timestamp column. A descending output timestamp makes
     * {@code seamTs} report the slot's MAXIMUM, and the reader's seam split then serves every
     * disk row below it from both tiers. Reject at CREATE: the alternative is a view that
     * silently corrupts its own reads.
     * <p>
     * Comparing names is exact here. An alias or an expression in the projection fronts the
     * scan with a {@code SelectedRecordCursorFactory} / {@code VirtualRecordCursorFactory},
     * which {@link #validateLiveViewFactory} already rejects, so every projected column is a
     * plain base column carrying its base name.
     */
    private static void validateLiveViewTimestamp(
            RecordMetadata metadata,
            String baseTimestampName,
            int position
    ) throws SqlException {
        final int timestampIndex = metadata.getTimestampIndex();
        // A view whose output carries no designated timestamp cannot refresh at all: every
        // drain path needs one to stamp its rows with, and each throws "live view requires
        // a designated timestamp" when it finds none. Those throws used to be the only
        // gate, so CREATE accepted the view and the operator got a table that faulted its
        // way to INVALID instead of an error. Reject it here, where the SELECT that caused
        // it is still in hand.
        //
        // Two spellings reach this. Dropping the timestamp from the projection is the older
        // one - the window factory simply does not carry it out - and computing a new
        // column over it is the one the projections admit, including when the result is
        // aliased back to the base's own timestamp name. Neither leaves a column the view
        // can be ordered by, so the message asks for the plain column rather than naming
        // what was found.
        if (timestampIndex < 0) {
            throw SqlException.$(position, "live view select must project the base table's designated timestamp '")
                    .put(baseTimestampName).put("' as a plain column");
        }
        final CharSequence timestampName = metadata.getColumnName(timestampIndex);
        if (!Chars.equalsIgnoreCase(timestampName, baseTimestampName)) {
            throw SqlException.$(position, "live view select cannot override the designated timestamp; expected '")
                    .put(baseTimestampName).put("', got '").put(timestampName).put('\'');
        }
    }

    private TableWriterAPI getSequencedWriter(TableToken token, String lockReason, boolean waitOnDeltaSwitch) {
        while (true) {
            token = WalTxnFiberWait.awaitDeltaWriterAdmission(this, token, waitOnDeltaSwitch);
            if (configuration.isWalApplySuspendedWriteDenied() && isWalApplySuspended(token)) {
                throw CairoException.tableSuspended(token);
            }
            if (token.isDelta()) {
                return createDeltaTableWriter(token, lockReason);
            }
            try {
                // Unlike a direct pool lookup, this applies the engine's WAL writer checks.
                return getWalWriter(token);
            } catch (CairoException refusal) {
                final TableToken current = verifyTableToken(token);
                if (!current.isDelta() && tableSequencerAPI.getPendingDeltaTableSwitch(current) <= 0) {
                    throw refusal;
                }
                token = current;
            }
        }
    }

    /**
     * Called after a lock attempt of a non-WAL table failed on a busy reader or busy metadata. A
     * view compile run borrows both, on behalf of the statement that queued it, on the thread that
     * runs the run. When a run overlapped the attempt, this tells the runs that hold the table from
     * its other holders by the thread that holds each slot of the table in the pools that the
     * caller locks:
     * <ul>
     *     <li>when anything but a run holds the table, such as a query, it gives up at once, as
     *     without views;</li>
     *     <li>when only runs hold the table, it waits until each of these runs has ended, so the
     *     DDL never locks the table in the middle of such a run;</li>
     *     <li>when nothing holds the table any more, the caller tries the lock again at once.</li>
     * </ul>
     * All of it, over all lock attempts of the DDL, stays within
     * {@link CairoConfiguration#getWriterAsyncCommandBusyWaitTimeout()} counted from the first time
     * the DDL tells the holders apart.
     *
     * @param pool      a pool that the caller locks
     * @param otherPool another pool that the caller locks, or null
     * @return the start of the timeout, when the caller should try the lock again, or
     * {@link Numbers#LONG_NULL} when it should give up
     */
    private long awaitViewCompiles(
            TableToken tableToken,
            AbstractMultiTenantPool<?> pool,
            @Nullable AbstractMultiTenantPool<?> otherPool,
            long compileRunActivityBeforeAttempt,
            long timeoutStartMs
    ) {
        long compileRunActivity = viewStateStore.getCompileRunActivity();
        if (!ViewStateStore.hasCompileRunOverlapped(compileRunActivityBeforeAttempt, compileRunActivity)) {
            return Numbers.LONG_NULL;
        }
        final long timeoutMs = configuration.getWriterAsyncCommandBusyWaitTimeout();
        if (timeoutMs <= 0) {
            return Numbers.LONG_NULL;
        }
        final MillisecondClock clock = configuration.getMillisecondClock();
        // an earlier call of the DDL returned the start of the timeout once it logged its wait
        final boolean isWaitLogged = timeoutStartMs != Numbers.LONG_NULL;
        if (!isWaitLogged) {
            timeoutStartMs = clock.getTicks();
        }
        // the threads that hold a slot of the table, then the runs among them, each as its thread
        // followed by the number of its run
        final LongList holderThreads = new LongList();
        final LongList holderRuns = new LongList();
        while (true) {
            final Runnable scanCallback = viewCompileHolderScanCallback;
            if (scanCallback != null) {
                scanCallback.run();
            }
            holderThreads.clear();
            pool.getOwnerThreads(tableToken, holderThreads);
            if (otherPool != null) {
                otherPool.getOwnerThreads(tableToken, holderThreads);
            }
            final Runnable lookupCallback = viewCompileHolderLookupCallback;
            if (lookupCallback != null) {
                lookupCallback.run();
            }
            holderRuns.clear();
            boolean isHeldOutsideRuns = false;
            for (int i = 0, n = holderThreads.size(); i < n; i++) {
                final long thread = holderThreads.getQuick(i);
                final long run = viewStateStore.getCompileRunOfThread(thread);
                if (run == 0) {
                    isHeldOutsideRuns = true;
                    break;
                }
                holderRuns.add(thread, run);
            }
            final long activityAfterScan = viewStateStore.getCompileRunActivity();
            if (activityAfterScan == compileRunActivity) {
                if (isHeldOutsideRuns) {
                    // waiting for the runs cannot make the lock succeed
                    return Numbers.LONG_NULL;
                }
                break;
            }
            // A run started or ended during the scan, so the threads of the runs may not match the
            // slots that the scan saw: the slot of a run that ended looks like a query's.
            compileRunActivity = activityAfterScan;
            if (clock.getTicks() - timeoutStartMs >= timeoutMs) {
                return Numbers.LONG_NULL;
            }
        }
        if (!isWaitLogged) {
            LOG.info().$("waiting for view compilation to release table [table=").$safe(tableToken.getTableName()).I$();
        }
        // Waits for the end of the runs, not for the release of the table: a view compile borrows
        // a table more than once, and a drain can compile more views over the table.
        while (clock.getTicks() - timeoutStartMs < timeoutMs) {
            if (!isAnyCompileRunRunning(holderRuns)) {
                return timeoutStartMs;
            }
            Os.pause();
        }
        return Numbers.LONG_NULL;
    }

    // Commits the registry name for a table created via the deferred-register
    // path (createTableOrViewOrMatViewUnsecure with deferRegisterName=true) and
    // releases the per-token name and create locks the deferred helper handed
    // off to the caller. The registry commit is the atomic visibility cut:
    // before this returns, concurrent name lookups fail with
    // "table does not exist"; after it returns the table is queryable.
    private void commitDeferredTableNameAndRelease(TableToken tableToken) {
        try {
            tableNameRegistry.registerName(tableToken);
        } finally {
            tableNameRegistry.unlockTableName(tableToken);
            unlockTableCreate(tableToken);
        }
        enqueueCompileView(tableToken);
    }

    // caller has to acquire the lock before this method is called and release the lock after the call
    private void createTableOrMatViewInVolumeUnsafe(MemoryMARW mem, @Nullable BlockFileWriter blockFileWriter, Path path, TableStructure struct, TableToken tableToken) {
        if (TableUtils.TABLE_DOES_NOT_EXIST != TableUtils.existsInVolume(configuration.getFilesFacade(), path, tableToken.getDirName())) {
            throw CairoException.nonCritical().put("name is reserved [table=").put(tableToken.getTableName()).put(']');
        }

        // only create the table after it has been registered
        TableUtils.createTableOrMatViewInVolume(
                configuration.getFilesFacade(),
                configuration.getDbRoot(),
                getTelemetry(),
                configuration.getMkDirMode(),
                mem,
                blockFileWriter,
                path,
                tableToken.getDirName(),
                struct,
                ColumnType.VERSION,
                tableToken.getTableId(),
                configuration.getCommitMode()
        );
    }

    // caller has to acquire the lock before this method is called and release the lock after the call
    private void createTableOrViewOrMatViewUnsafe(MemoryMARW mem, @Nullable BlockFileWriter blockFileWriter, Path path, TableStructure struct, TableToken tableToken) {
        if (TableUtils.exists(configuration.getFilesFacade(), path, configuration.getDbRoot(), tableToken.getDirName()) != TableUtils.TABLE_DOES_NOT_EXIST) {
            throw CairoException.nonCritical().put("name is reserved [table=").put(tableToken.getTableName()).put(']');
        }

        // only create the table after it has been registered
        TableUtils.createTableOrViewOrMatView(
                configuration.getFilesFacade(),
                configuration.getDbRoot(),
                configuration.getMkDirMode(),
                getTelemetry(),
                mem,
                blockFileWriter,
                path,
                tableToken.getDirName(),
                struct,
                ColumnType.VERSION,
                tableToken.getTableId(),
                configuration.getCommitMode()
        );
    }

    /**
     * Creates the on-disk filesystem skeleton for a table / view / mat view /
     * live view and reserves the registry name. When deferRegisterName is
     * false (the default for CREATE TABLE / VIEW / MAT VIEW), the registry
     * commit is the last step before return.
     * <p>
     * When deferRegisterName is true (CREATE LIVE VIEW), the registry commit
     * is held back: the caller now owns the name + create locks and must
     * invoke {@link #commitDeferredTableNameAndRelease} after fsyncing any
     * follow-up artifacts (e.g. {@code _lv.s} / {@code _lv}), or
     * {@link #rollbackDeferredLiveViewCreate} on failure.
     * <p>
     * With ifNotExists, a name that is taken creates nothing: the result is
     * not created, and carries the token of what holds the name, which the
     * struct is not initialised with. The caller then owns no lock, and has
     * nothing to follow up, even when it asked to keep the lock.
     * <p>
     * When the pools of the new table's directory stay busy through the wait
     * of {@link #lockAllOfNewTable}, it fails with a non-critical
     * {@link CairoException} that carries the busy reason. Not with an
     * {@link EntryUnavailableException}: that tells callers to retry a busy
     * table, and the wait for the pools was the retry.
     */
    private CreateTableResult createTableOrViewOrMatViewUnsecure(
            SecurityContext securityContext,
            MemoryMARW mem,
            @Nullable BlockFileWriter blockFileWriter,
            Path path,
            boolean ifNotExists,
            TableStructure struct,
            boolean keepLock,
            boolean inVolume,
            int tableKind,
            boolean deferRegisterName
    ) {
        try {
            return createTableOrViewOrMatViewUnsecure0(securityContext, mem, blockFileWriter, path, ifNotExists, struct, keepLock, inVolume, tableKind, deferRegisterName);
        } catch (Throwable th) {
            // The statement wraps the error without its cause: a failed data sync stops the engine here
            handleDataSyncFailure(th);
            throw th;
        }
    }

    private CreateTableResult createTableOrViewOrMatViewUnsecure0(
            SecurityContext securityContext,
            MemoryMARW mem,
            @Nullable BlockFileWriter blockFileWriter,
            Path path,
            boolean ifNotExists,
            TableStructure struct,
            boolean keepLock,
            boolean inVolume,
            int tableKind,
            boolean deferRegisterName
    ) {
        assert !struct.isWalEnabled() || PartitionBy.isPartitioned(struct.getPartitionBy()) : "WAL is only supported for partitioned tables";
        final CharSequence tableName = struct.getTableName();
        validNameOrThrow(tableName);
        if (struct.getWriteMode() != TableWriteMode.WAL_SEGMENTS) {
            // Preserve the normal IF NOT EXISTS no-op before checking provider availability.
            TableToken existing = ifNotExists ? getTableTokenIfExists(tableName) : null;
            if (existing != null) {
                struct.init(existing);
                return deferRegisterName ? null : new CreateTableResult(existing, false);
            }
            validateDeltaTableStructure(struct);
        }

        final int tableId = (int) tableIdGenerator.getNextId();

        while (true) {
            TableToken tableToken = lockTableName(tableName, tableId, struct.isView(), struct.isMatView(), struct.isLiveView(), struct.isWalEnabled());
            if (tableToken == null) {
                if (ifNotExists) {
                    final TableToken existingToken = getTableTokenIfExists(tableName);
                    if (existingToken != null) {
                        return new CreateTableResult(existingToken, false);
                    }
                    Os.pause();
                    continue;
                }
                throw EntryUnavailableException.instance(REASON_TABLE_EXISTS);
            }
            if (struct.getWriteMode() == TableWriteMode.DELTA_RUNS) {
                tableToken = tableToken.withDelta();
            }
            struct.init(tableToken);
            while (!lockTableCreate(tableToken)) {
                Os.pause();
            }
            boolean filesystemCreated = false;
            // Tracks whether the deferred caller now owns the name lock and the
            // per-token create lock. Stays false on every error path so the
            // outer finally unwinds the locks the same way as a non-deferred
            // create.
            boolean deferredHandoff = false;
            try {
                final String lockedReason = lockAllOfNewTable(tableToken);
                boolean locked = true;
                if (lockedReason == null) {
                    try {
                        if (inVolume) {
                            createTableOrMatViewInVolumeUnsafe(mem, blockFileWriter, path, struct, tableToken);
                        } else {
                            createTableOrViewOrMatViewUnsafe(mem, blockFileWriter, path, struct, tableToken);
                        }
                        filesystemCreated = true;
                        // The new table's entry in the database root: the modes that promise power-loss durability
                        // acknowledge its commits, and nothing else flushes the root.
                        if (CommitMode.isPowerLossDurable(configuration.getCommitMode())) {
                            TableUtils.fsyncDirDurable(configuration.getFilesFacade(), path.of(configuration.getDbRoot()).$());
                        }

                        if (struct.isWalEnabled() && !struct.isView()) {
                            // A replica keeps no save point: it would go stale behind WAL its purge does not keep.
                            if (configuration.getCommitMode() == CommitMode.ADAPTIVE && localDurabilityPolicy.isLocalDurabilityEnabled()) {
                                try {
                                    final int timestampIndex = struct.getTimestampIndex();
                                    final int timestampType = timestampIndex < 0 ? ColumnType.TIMESTAMP : struct.getColumnType(timestampIndex);
                                    DurableEpochManifest.publishInitial(
                                            configuration,
                                            tableToken,
                                            timestampType,
                                            struct.getPartitionBy()
                                    );
                                } catch (Throwable e) {
                                    handleDataSyncFailure(e);
                                    CairoException.rethrowCleanupFailure(e);
                                }
                            }
                        }

                        if (struct.isWalEnabled()) {
                            tableSequencerAPI.registerTable(tableToken.getTableId(), struct, tableToken);
                        }

                        if (!keepLock) {
                            // Unlock pools before registering the name
                            // to avoid `table busy` errors when trying to use the table immediately after registration
                            // in concurrent threads
                            unlockTableUnsafe(tableToken, null, true);
                            locked = false;
                            LOG.info().$("unlocked [table=").$(tableToken).$("]").$();
                        }
                        onTableOrViewOrMatViewCreated(securityContext, struct, tableToken, tableKind);
                        if (deferRegisterName) {
                            deferredHandoff = true;
                        } else {
                            tableNameRegistry.registerName(tableToken);
                        }
                    } catch (Throwable e) {
                        keepLock = false;
                        throw e;
                    } finally {
                        if (!keepLock && locked) {
                            unlockTableUnsafe(tableToken, null, false);
                            LOG.info().$("unlocked [table=").$(tableToken).$("]").$();
                        }
                    }
                } else {
                    throw CairoException.nonCritical().put("table busy [reason=").put(lockedReason).put(']');
                }
            } catch (Throwable th) {
                if (struct.isWalEnabled()) {
                    // tableToken.getLoggingName() === tableName, table cannot be renamed while creation hasn't finished
                    try {
                        tableSequencerAPI.dropTable(tableToken, true);
                    } catch (Throwable cleanupEx) {
                        // A failed flush of the log stops the engine; its error carries the create's own.
                        cleanupEx.addSuppressed(th);
                        throw cleanupEx;
                    }
                } else if (filesystemCreated) {
                    final FilesFacade ff = configuration.getFilesFacade();
                    try {
                        path.of(configuration.getDbRoot()).concat(tableToken).$();
                        Path volumeTarget = null;
                        if (ff.isSoftLink(path.$())) {
                            volumeTarget = Path.getThreadLocal2("");
                            if (!ff.readLink(path, volumeTarget)) {
                                volumeTarget = null;
                            }
                        }
                        if (!ff.unlinkOrRemove(path, LOG)) {
                            LOG.error().$("could not clean up partial table after failed create [table=").$(tableToken)
                                    .$(", errno=").$(ff.errno()).I$();
                        }
                        if (volumeTarget != null && !ff.unlinkOrRemove(volumeTarget, LOG)) {
                            LOG.error().$("could not clean up partial table in volume [table=").$(tableToken)
                                    .$(", errno=").$(ff.errno()).I$();
                        }
                    } catch (Throwable cleanupEx) {
                        LOG.error().$("cleanup after failed create threw [table=").$(tableToken)
                                .$(", err=").$(cleanupEx).I$();
                    }
                }
                throw th;
            } finally {
                if (!deferredHandoff) {
                    tableNameRegistry.unlockTableName(tableToken);
                    unlockTableCreate(tableToken);
                }
            }

            if (!deferredHandoff) {
                enqueueCompileView(tableToken);
            }
            return new CreateTableResult(tableToken, true);
        }
    }

    private @NotNull ViewMetadata getViewMetadata(TableToken tableToken) {
        final ViewState state = viewStateStore.getViewState(tableToken);
        if (state == null) {
            throw CairoException.viewDoesNotExist(tableToken.getTableName());
        }
        return state.getViewMetadata();
    }

    private boolean holdsPath(CharSequence path) {
        return isUnderRoot(path, configuration.getDbRoot())
                || isUnderRoot(path, configuration.getCheckpointRoot())
                || isUnderRoot(path, configuration.getLegacyCheckpointRoot())
                || isUnderRoot(path, configuration.getSqlCopyInputWorkRoot())
                || holdsVolumePath(path);
    }

    // A table created IN VOLUME is a soft link into the volume, so the OS names its files by the volume's path.
    private boolean holdsVolumePath(CharSequence path) {
        final boolean[] held = {false};
        configuration.getVolumeDefinitions().forEach((alias, volumeRoot) -> held[0] |= isUnderRoot(path, volumeRoot));
        return held[0];
    }

    private void invalidateLiveViewsForBaseTable0(
            TableToken baseTableToken,
            String reason,
            @Nullable io.questdb.cairo.sql.RecordMetadata postChangeMetadata
    ) {
        final long invalidationTimestampUs = configuration.getMicrosecondClock().getTicks();
        // Persist each affected view's _lv.s before flipping its in-memory invalid
        // bit (see the per-view block below) so the invalidation survives restart.
        // The registry-only helper exists for tests that don't need durability.
        ObjList<LiveViewInstance> sink = tlInvalidateSink.get();
        sink.clear();
        liveViewRegistry.getViewsForBaseTable(baseTableToken.getTableName(), sink);
        if (sink.size() == 0) {
            // No dependent live views: skip the BlockFileWriter + Path alloc. Runs on
            // every base-table drop / rename / schema change.
            return;
        }
        final StringSink reasonSink = tlInvalidationReasonSink.get();
        try (
                BlockFileWriter blockFileWriter = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode());
                Path path = new Path()
        ) {
            for (int i = 0, n = sink.size(); i < n; i++) {
                LiveViewInstance instance = sink.getQuick(i);
                CharSequence viewReason = reason;
                if (postChangeMetadata != null) {
                    final String brokenColumn = instance.findFirstMissingOrRetypedColumn(postChangeMetadata);
                    if (brokenColumn == null) {
                        // Schema change touches columns the LV doesn't read — leave it valid.
                        continue;
                    }
                    // Name the offending column so live_views().invalidation_reason
                    // points at the exact dependency that broke, not just the
                    // operation. markInvalid / LiveViewState.append copy the reason
                    // out, so the per-view sink is safe to reuse across iterations.
                    reasonSink.clear();
                    reasonSink.put(reason).put(" [column=").put(brokenColumn).put(']');
                    viewReason = reasonSink;
                }
                synchronized (instance) {
                    // Queue invalidation behind any in-progress checkpoint
                    // freeze so the snapshot reflects the pre-invalidation
                    // state and the agent's _lv.s copy is not raced by this
                    // rewrite.
                    instance.waitForUnfrozen();
                    // As in invalidateLiveView: DROP LIVE VIEW and the rollback of a failed CREATE
                    // LIVE VIEW mark the view dropped under this monitor before they tear its files
                    // down, so write nothing over the teardown of a view found dropped here; and the
                    // first invalidation's reason and time stand, in memory and in _lv.s, which is
                    // still rewritten.
                    if (instance.isDropped()) {
                        continue;
                    }
                    final LiveViewStateReader reader = instance.getStateReader();
                    final boolean isInvalid = reader.isInvalid();
                    final CharSequence persistedReason = isInvalid ? reader.getInvalidationReason() : viewReason;
                    final long persistedTimestampUs = isInvalid ? reader.getInvalidationTimestampUs() : invalidationTimestampUs;
                    // Persist _lv.s before flipping the in-memory invalid bit, matching
                    // invalidateLiveView: WalPurgeJob releases the floor on the in-memory bit, so
                    // writing the durable state first keeps a concurrent purge from releasing the
                    // floor while _lv.s still records the view as valid. On persist failure the view
                    // still flips invalid in-memory (best-effort, terminal), but a restart loads it
                    // valid, unless a later invalidation rewrites _lv.s with its reason. Only a
                    // cause the restart can see again re-derives the invalidation: buildViewGraphs
                    // synthesizes one for a dropped or renamed base, and drainBaseWal for a mat
                    // view TRUNCATE the base already applied. A one-shot cause that the apply job
                    // never revisits, such as an UPDATE, is lost, and the view resumes.
                    path.of(configuration.getDbRoot()).concat(instance.getLiveViewToken()).concat(LiveViewState.LIVE_VIEW_STATE_FILE_NAME);
                    try {
                        blockFileWriter.of(path.$());
                        LiveViewState.append(
                                true,
                                persistedReason,
                                persistedTimestampUs,
                                reader.getSubscribeFromSeqTxn(),
                                reader.getLastProcessedSeqTxn(),
                                reader.getAppliedWatermark(),
                                reader.getLvConsumedSeqTxn(),
                                reader.getSeedState(),
                                reader.getSeedTargetSeqTxn(),
                                blockFileWriter
                        );
                    } catch (Throwable t) {
                        LiveViewEvent.INVALIDATION_PERSIST_FAILED.error(LOG).$("could not persist live view invalidation [view=").$(instance.getLiveViewToken())
                                .$(", reason=").$safe(persistedReason)
                                .$(", error=").$(t).I$();
                    } finally {
                        // Let _lv.s go before this monitor does, as invalidateLiveView's try-with-resources
                        // does: a failed CREATE LIVE VIEW's rollback marks the view dropped under this monitor
                        // and then deletes its directory, which Windows refuses while a file in it is open.
                        blockFileWriter.close();
                    }
                    if (!isInvalid) {
                        instance.markInvalid(viewReason, invalidationTimestampUs);
                    }
                }
                // Free refresh-worker-internal runtime state now that the view
                // is INVALID. Best-effort: a refresh cycle in flight defers the
                // free to the worker's finally hook (latch CAS fails here).
                instance.tryFreeRuntimeStateIfInvalid();
            }
        } finally {
            // The sink is fiber-local and outlives the call, so instances left in
            // it stay reachable - including views a concurrent DROP retires - until
            // the next invalidation overwrites the list. Release them here instead.
            sink.clear();
        }
    }

    // tells whether any of the view compile runs, each as its thread followed by its number, still runs
    private boolean isAnyCompileRunRunning(LongList threadsAndRuns) {
        for (int i = 0, n = threadsAndRuns.size(); i < n; i += 2) {
            if (viewStateStore.getCompileRunOfThread(threadsAndRuns.getQuick(i)) == threadsAndRuns.getQuick(i + 1)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Loads one mat-view's definition and persisted state into {@code target}.
     * Shared by {@link #buildViewGraphs()} (boot, {@code forceCreateState=false}) and
     * {@link #hydrateMatViewStateStore(MatViewStateStore)} (role promote, {@code forceCreateState=true}).
     * When {@code forceCreateState} is true, a view already present in the graph still has its state
     * created so a freshly built store on promote is populated; when false, only a brand-new graph
     * entry gets its state created (the boot semantics). Between the two, it walks the view's unapplied
     * WAL, see {@code loadMatViewUnappliedWal()}.
     */
    private void loadMatViewIntoStore(
            MatViewStateStore target,
            TableToken tableToken,
            Path path,
            int pathLen,
            BlockFileReader reader,
            WalEventReader walEventReader,
            MemoryCMR txnMem,
            MatViewStateReader matViewStateReader,
            boolean forceCreateState
    ) {
        final MatViewState state;
        try {
            MatViewDefinition definition = dependentViewGraph.getViewDefinition(tableToken);
            if (definition == null) {
                definition = new MatViewDefinition();
                MatViewDefinition.readFrom(
                        this,
                        definition,
                        reader,
                        path,
                        pathLen,
                        tableToken
                );
                // A view on a dependency loop, which two concurrent base changes of ALTER MATERIALIZED VIEW ...
                // WITH BASE can leave, still loads with its edge and state, and goes invalid below.
                if (dependentViewGraph.addView(definition, true)) {
                    target.createViewState(definition);
                }
            } else if (forceCreateState && target.getViewState(tableToken) == null) {
                // The graph already knows this view but the (freshly built) store has no state for
                // it yet -- the role-promote rehydration case. Create the state from the graph
                // definition so the store is populated rather than empty.
                target.createViewState(definition);
            }
            state = target.getViewState(tableToken);
        } catch (Throwable th) {
            logMatViewLoadFailure(tableToken, th);
            return;
        }
        // Always scan unapplied WAL (even when mat views are disabled / state == null) so queued
        // ALTER MATERIALIZED VIEW ... WITH BASE events restore DependentViewGraph pending-base claims.
        loadMatViewUnappliedWal(target, state, tableToken, path, pathLen, walEventReader, !forceCreateState);
        // Can be null if the state store implementation is no-op.
        // The no-op state store does nothing on view creation and other operations
        // and is used when mat views are disabled.
        if (state == null) {
            return;
        }
        try {
            // Read persisted state before checking base-table existence or WAL mode so a missing/non-WAL base
            // preserves _mv.s fields (lastRefreshBaseTxn, baseTableId, lastPeriodHi, lastRefreshFrozenBoundaryFloor,
            // backlogLostReason) instead of leaving defaults and overwriting _mv.s with -1 on invalidation.
            // The view's base table id comes from a view state event that the view's WAL has not applied yet,
            // or else from the state file, so the scan stops at the applied transactions.
            final long appliedSeqTxn = readMatViewAppliedSeqTxn(tableToken, path, pathLen);
            path.trimTo(pathLen).concat(tableToken);
            final boolean isStateLoaded = WalUtils.readMatViewState(
                    path,
                    tableToken,
                    configuration,
                    txnMem,
                    walEventReader,
                    reader,
                    matViewStateReader,
                    appliedSeqTxn
            );
            if (isStateLoaded) {
                state.initFromReader(matViewStateReader);
            }
            // Re-sync viewDefinition after reading persisted state so a Window P2 MAT_VIEW_DEFINITION applied
            // concurrently on promote is observed before checking base existence or baseTableLastTxn.
            final MatViewDefinition viewDefinition = syncMatViewDefinition(tableToken, state, target);
            final boolean hasPendingDefinition = state.isDefinitionPending()
                    || state.getPendingPromoteDefinitionSeqTxn() >= 0;
            final TableToken baseTableToken = tableNameRegistry.getTableToken(viewDefinition.getBaseTableName());
            final boolean baseTableExists = baseTableToken != null && !tableNameRegistry.isTableDropped(baseTableToken);
            final int stateBaseTableId = state.getBaseTableId();
            final boolean isBaseTableMismatch = baseTableToken != null
                    && stateBaseTableId != MatViewState.BASE_TABLE_ID_UNKNOWN
                    && stateBaseTableId != baseTableToken.getTableId();
            if (!baseTableExists) {
                if (hasPendingDefinition || isBaseTableMismatch) {
                    if (!state.isInvalid() && viewDefinition.getRefreshType() == MatViewDefinition.REFRESH_TYPE_IMMEDIATE) {
                        target.enqueueIncrementalRefresh(tableToken);
                    }
                    return;
                }
                // Print a warning, but let the mat view load in invalid state.
                LOG.info().$("base table for materialized view does not exist [table=").$safe(viewDefinition.getBaseTableName())
                        .$(", view=").$(tableToken)
                        .I$();
                if (!state.isInvalid()) {
                    target.enqueueInvalidate(tableToken, "base table does not exist");
                }
                return;
            }

            if (!baseTableToken.isWal() || baseTableToken.isDelta()) {
                if (hasPendingDefinition || isBaseTableMismatch) {
                    if (!state.isInvalid() && viewDefinition.getRefreshType() == MatViewDefinition.REFRESH_TYPE_IMMEDIATE) {
                        target.enqueueIncrementalRefresh(tableToken);
                    }
                    return;
                }
                // Print a warning, but let the mat view load in invalid state.
                LOG.info().$("base table for materialized view is not WAL table [table=").$safe(viewDefinition.getBaseTableName())
                        .$(", view=").$(tableToken)
                        .I$();
                if (!state.isInvalid()) {
                    target.enqueueInvalidate(tableToken, baseTableToken.isDelta() ? "materialized views are not supported on Delta tables" : "base table is not WAL table");
                }
                return;
            }

            if (!isStateLoaded) {
                LOG.info().$("could not find materialized view state, default values will be used [table=")
                        .$safe(viewDefinition.getBaseTableName())
                        .$(", view=").$(tableToken)
                        .I$();
                // No persisted state means the view has never refreshed (default watermark -1). On a
                // role-promote rehydrate the freshly built store must still schedule the initial
                // incremental refresh, otherwise a view that was created but never refreshed before a
                // demote is rebuilt as a valid, empty, watermark -1 view that nothing ever kickstarts
                // -- it never converges to the base table (#310). Mirror the REFRESH_TYPE_IMMEDIATE
                // kickstart on the persisted-state path below; timer/period views are driven by the
                // timer job and need no incremental kickstart here.
                if (viewDefinition.getRefreshType() == MatViewDefinition.REFRESH_TYPE_IMMEDIATE) {
                    target.enqueueIncrementalRefresh(tableToken);
                }
                return;
            }

            if (dependentViewGraph.isOnDependencyLoop(viewDefinition)) {
                if (hasPendingDefinition) {
                    if (!state.isInvalid() && viewDefinition.getRefreshType() == MatViewDefinition.REFRESH_TYPE_IMMEDIATE) {
                        target.enqueueIncrementalRefresh(tableToken);
                    }
                    return;
                }
                // No refresh can follow a loop; RESUME and REFRESH ... FULL refuse the view until ALTER
                // MATERIALIZED VIEW ... WITH BASE moves it off the loop.
                LOG.info().$("materialized view is on a dependency loop [view=").$(tableToken)
                        .$(", baseTable=").$safe(viewDefinition.getBaseTableName())
                        .I$();
                if (!state.isInvalid()) {
                    target.enqueueInvalidate(tableToken, "circular dependency");
                }
                return;
            }
            if (state.isInvalid()) {
                return;
            }
            if (hasPendingDefinition || isBaseTableMismatch) {
                if (viewDefinition.getRefreshType() == MatViewDefinition.REFRESH_TYPE_IMMEDIATE) {
                    target.enqueueIncrementalRefresh(tableToken);
                }
                return;
            }
            long baseTableLastTxn = getTableSequencerAPI().lastTxn(baseTableToken);
            if (state.getLastRefreshBaseTxn() > baseTableLastTxn) {
                LOG.info().$("materialized view is ahead of base table and cannot be synchronized [table=")
                        .$safe(viewDefinition.getBaseTableName())
                        .$(", view=").$(tableToken)
                        .$(", matViewBaseTxn=").$(state.getLastRefreshBaseTxn())
                        .$(", baseTableTxn=").$(baseTableLastTxn)
                        .I$();
                target.enqueueInvalidate(tableToken, "materialized view is ahead of base table and cannot be synchronized");
            } else if (viewDefinition.getRefreshType() == MatViewDefinition.REFRESH_TYPE_IMMEDIATE) {
                // Kickstart immediate refresh. A base TRUNCATE in the gap the refresh scans keeps the view
                // valid: the scan's TRUNCATE cut drops the intervals queued before it.
                target.enqueueIncrementalRefresh(tableToken);
            }
        } catch (Throwable th) {
            logMatViewLoadFailure(tableToken, th);
        }
    }

    // Reads the transactions that the view's WAL holds committed and not applied, newest first, down to the view's
    // applied seqTxn, and records in the view's state:
    // - at boot, the newest MAT_VIEW_DEFINITION event, where the walk stops, see
    //   MatViewState#getPendingDefinitionSeqTxn();
    // - the user backfills above it, in the accepted-backfill frontier and its bucket end, see
    //   MatViewState#getAcceptedBackfillFrontier() and MatViewState#getAcceptedBackfillBucketEnd():
    //   the commit-time check recorded them in memory, which the restart lost, and the persisted backfill frontier
    //   covers them only once they apply. A backfill below the definition applies before any refresh runs, since every
    //   refresh waits for the definition, so the persisted frontier covers it in time. A promote records no pending
    //   definition, so no refresh waits for it, and the walk goes on past it: on a replica, and on a demoted
    //   primary, nothing recorded the old primary's accepted backfills. The frontier is seeded under the loaded
    //   definition's REFRESH LIMIT, which the WAL apply job uses for the persisted frontier, and only when the
    //   view has a frozen zone: without REFRESH LIMIT, or with the wall-clock escape hatch on, no refresh folds it.
    // - at boot, the newest SQL transaction or MAT_VIEW_DEFINITION event, as a pending REFRESH LIMIT, see
    //   MatViewState#isBackfillOpening(): every SQL transaction of a view's WAL is an ALTER, which may set a REFRESH
    //   LIMIT, and the event stands for the ALTERs below it, which the walk does not read. A promote claims none.
    // - a pending refresh WAL barrier, see MatViewState#getPendingRefreshWalSeqTxn():
    //   on promote, an unapplied MAT_VIEW_DEFINITION event sets the barrier so refreshes wait until it applies
    //   (and reconcilePendingRefreshWal() syncs state.viewDefinition even if it applied in Window P2), even when
    //   wall-clock mode is on. When wall-clock mode is off, an unapplied SQL transaction may add or change REFRESH
    //   LIMIT, so it sets the barrier to cover itself and any user backfill or unreadable record above it, and an
    //   unapplied MAT_VIEW_DEFINITION on promote covers any backfill or unreadable record above it as well. An
    //   unreadable record (WalTxnType.NONE) clears candidate seeding and sets the barrier on promote (where
    //   concurrent WAL apply updates dependentViewGraph against a no-op store, so reconcilePendingRefreshWal()
    //   must re-sync state.viewDefinition after install) and at boot whenever a REFRESH LIMIT is active, a user
    //   backfill sits above it, or a second unreadable record appears. At boot on a REFRESH LIMIT == 0 view, a
    //   single unreadable record with no SQL, user backfill, or second unreadable record leaves the barrier unset
    //   so refreshes can still commit into a suspended WAL.
    // It reads the sequencer's log, whose open drops a torn tail whose seqTxns later commits take, and opens the event
    // files of each segment once, for its newest transaction that the walk reads. A record whose log entry or event
    // cannot be read, or whose event is not its own, claims no pending definition: the consumers of the pending
    // definition release it only when the WAL apply applies or skips a definition event there. At boot the newest such
    // record counts as a pending REFRESH LIMIT, since it may be one, and the apply run that passes it ends the claim. An
    // unknown applied seqTxn or log records nothing.
    private void loadMatViewUnappliedWal(
            MatViewStateStore target,
            @Nullable MatViewState state,
            TableToken viewToken,
            Path path,
            int pathLen,
            WalEventReader walEventReader,
            boolean isRecordingPendingDefinition
    ) {
        final boolean isWallClockEnabled = configuration.isMatViewRefreshLimitWallClockEnabled();
        // built on the first backfill the walk seeds; null when the stored sampler params are unreadable
        TimestampSampler backfillSampler = null;
        // a cursor that missed its record, asserted past the catch below, which would swallow the assertion
        boolean isCursorMisstepped = false;
        // a user backfill that the walk could not seed, asserted past the catch below as well
        boolean isBackfillUnseeded = false;
        // the newest SQL transaction or definition event is claimed as a pending REFRESH LIMIT, the older ones are below it
        boolean isRefreshLimitClaimed = false;
        boolean scanPendingBaseOnly = (state == null);
        try {
            MatViewDefinition bootDefinition = state != null ? state.getViewDefinition() : null;
            long appliedSeqTxn = -1;
            if (!isRecordingPendingDefinition && state != null) {
                // On promote, ApplyWal2TableJob runs concurrently and updates dependentViewGraph before committing _txn.
                // Sandwich readMatViewAppliedSeqTxn between dependentViewGraph reads so bootDefinition matches appliedSeqTxn.
                boolean isDefinitionConsistent = false;
                for (int attempt = 0; attempt < 4; attempt++) {
                    final MatViewDefinition defBefore = dependentViewGraph.getViewDefinition(viewToken);
                    if (defBefore != null && defBefore != bootDefinition) {
                        target.syncViewDefinition(viewToken, state, bootDefinition, defBefore);
                        bootDefinition = state.getViewDefinition();
                    }
                    appliedSeqTxn = readMatViewAppliedSeqTxn(viewToken, path, pathLen);
                    if (appliedSeqTxn < 0) {
                        return;
                    }
                    final MatViewDefinition defAfter = dependentViewGraph.getViewDefinition(viewToken);
                    if (defAfter == null || defAfter == bootDefinition) {
                        isDefinitionConsistent = true;
                        break;
                    }
                    target.syncViewDefinition(viewToken, state, bootDefinition, defAfter);
                    bootDefinition = state.getViewDefinition();
                }
                if (!isDefinitionConsistent) {
                    final long lastTxn = tableSequencerAPI.lastTxn(viewToken);
                    if (lastTxn > -1) {
                        state.recordPendingRefreshWalSeqTxn(lastTxn);
                        state.recordPendingPromoteDefinitionSeqTxn(lastTxn);
                    }
                    scanPendingBaseOnly = true;
                }
            } else {
                appliedSeqTxn = readMatViewAppliedSeqTxn(viewToken, path, pathLen);
                if (appliedSeqTxn < 0) {
                    return;
                }
            }
            final int refreshLimitHoursOrMonths = bootDefinition != null ? bootDefinition.getRefreshLimitHoursOrMonths() : 0;
            final boolean isSeedingAcceptedBackfill = !scanPendingBaseOnly && refreshLimitHoursOrMonths != 0 && !isWallClockEnabled;
            // The header counts at least every committed record, so a view with nothing above its applied seqTxn opens
            // no sequencer. A short read gives -1.
            final FilesFacade ff = configuration.getFilesFacade();
            path.trimTo(pathLen).concat(viewToken).concat(WalUtils.SEQ_DIR).concat(WalUtils.TXNLOG_FILE_NAME);
            final long fd = TableUtils.openRO(ff, path.$(), LOG);
            final long publishedTxn;
            try {
                publishedTxn = ff.readNonNegativeLong(fd, TableTransactionLogFile.MAX_TXN_OFFSET_64);
            } finally {
                ff.close(fd);
            }
            if (publishedTxn <= appliedSeqTxn) {
                return;
            }
            final long lastTxn = tableSequencerAPI.lastTxn(viewToken);
            if (lastTxn <= appliedSeqTxn) {
                return;
            }
            long unreadSeqTxn = -1;
            long candidateMaxBucketEnd = Long.MIN_VALUE;
            long newestBackfillSeqTxn = -1;
            long pendingRefreshWalSeqTxn = -1;
            long pendingPromoteDefinitionSeqTxn = -1;
            boolean hasPendingDefinition = false;
            try (TransactionLogCursor cursor = tableSequencerAPI.getCursor(viewToken, appliedSeqTxn)) {
                for (long seqTxn = Math.min(lastTxn, cursor.getMaxTxn()); seqTxn > appliedSeqTxn; seqTxn--) {
                    cursor.setPosition(seqTxn - 1);
                    boolean isUnreadable = false;
                    boolean hasRecord = false;
                    try {
                        // moves the cursor onto record seqTxn; on a log in parts, it maps the record's part and checks
                        // the record's checksum
                        hasRecord = cursor.hasNext();
                    } catch (CairoException e) {
                        isUnreadable = true;
                    }
                    byte type = WalTxnType.NONE;
                    WalEventCursor eventCursor = null;
                    if (!isUnreadable) {
                        if (!hasRecord || cursor.getTxn() != seqTxn) {
                            // Within the cursor's count, hasNext() lands on record seqTxn or throws. A cursor anywhere else
                            // would pin this seqTxn on another record's event, so nothing is recorded.
                            isCursorMisstepped = true;
                            LOG.error().$("materialized view WAL cursor is not on the expected transaction, recording no pending definition [view=")
                                    .$(viewToken)
                                    .$(", seqTxn=").$(seqTxn)
                                    .$(", cursorTxn=").$(cursor.getTxn())
                                    .I$();
                            break;
                        }
                        final int walId = cursor.getWalId();
                        if (walId <= 0) {
                            // a structural change or a drop carries no event
                            continue;
                        }
                        final int segmentId = cursor.getSegmentId();
                        final int segmentTxn = cursor.getSegmentTxn();
                        path.trimTo(pathLen).concat(viewToken).concat(WalUtils.WAL_NAME_BASE).put(walId).slash().put(segmentId);
                        try {
                            // The reader keeps the segment's files mapped for the segment's older transactions, which the
                            // walk reads next, so it opens each segment once.
                            eventCursor = walEventReader.of(path, walId, segmentId, segmentTxn);
                            // An event stores the segment txn it was written at, so another value is another record's
                            // event, which a damaged event index can point at.
                            type = eventCursor.getTxn() == segmentTxn ? eventCursor.getType() : WalTxnType.NONE;
                        } catch (CairoException e) {
                            type = WalTxnType.NONE;
                        }
                    }
                    if (type == WalTxnType.MAT_VIEW_DEFINITION) {
                        recordUnappliedPendingBaseTable(
                                viewToken,
                                seqTxn,
                                appliedSeqTxn,
                                eventCursor.getMatViewDefinitionInfo(),
                                isRecordingPendingDefinition
                        );
                    }
                    if (scanPendingBaseOnly) {
                        continue;
                    }
                    if (type == WalTxnType.NONE) {
                        final boolean hasPriorUnread = unreadSeqTxn > -1;
                        unreadSeqTxn = Math.max(unreadSeqTxn, seqTxn);
                        candidateMaxBucketEnd = Long.MIN_VALUE;
                        if (!isWallClockEnabled
                                && (!isRecordingPendingDefinition || refreshLimitHoursOrMonths != 0 || newestBackfillSeqTxn > -1 || hasPriorUnread)) {
                            pendingRefreshWalSeqTxn = Math.max(pendingRefreshWalSeqTxn, Math.max(unreadSeqTxn, newestBackfillSeqTxn));
                        }
                        if (hasPendingDefinition) {
                            scanPendingBaseOnly = true;
                        }
                        continue;
                    }
                    if (isRecordingPendingDefinition && !isRefreshLimitClaimed
                            && (type == WalTxnType.SQL || type == WalTxnType.MAT_VIEW_DEFINITION)) {
                        state.recordPendingRefreshLimitSeqTxn(seqTxn);
                        isRefreshLimitClaimed = true;
                    }
                    if (type == WalTxnType.SQL) {
                        candidateMaxBucketEnd = Long.MIN_VALUE;
                        if (!isWallClockEnabled) {
                            pendingRefreshWalSeqTxn = Math.max(
                                    pendingRefreshWalSeqTxn,
                                    Math.max(seqTxn, Math.max(newestBackfillSeqTxn, unreadSeqTxn))
                            );
                        }
                        if (hasPendingDefinition) {
                            scanPendingBaseOnly = true;
                        }
                        continue;
                    }
                    if (type == WalTxnType.DATA) {
                        // A user backfill carries the default dedup mode; the refresh's range replace commits carry
                        // REPLACE_RANGE, and its last commit MAT_VIEW_DATA.
                        final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                        if (dataInfo.getDedupMode() == WalUtils.WAL_DEDUP_MODE_DEFAULT) {
                            newestBackfillSeqTxn = Math.max(newestBackfillSeqTxn, seqTxn);
                            if (isSeedingAcceptedBackfill && !hasPendingDefinition) {
                                if (backfillSampler == null) {
                                    backfillSampler = MatViewBackfillValidator.createBucketSampler(bootDefinition);
                                }
                                final long maxTimestamp = dataInfo.getMaxTimestamp();
                                // The check mirrors ApplyWal2TableJob.reconstructBackfillFrontier(), and neither side
                                // fails: MatViewDefinition.initDefinition() refuses the sampler params that
                                // createBucketSampler() cannot read, and a user commit writes its record only with rows,
                                // whose timestamps are never before 1970.
                                if (backfillSampler != null && maxTimestamp >= 0) {
                                    final long bucketEnd = backfillSampler.nextTimestamp(backfillSampler.round(maxTimestamp));
                                    candidateMaxBucketEnd = Math.max(candidateMaxBucketEnd, bucketEnd);
                                } else {
                                    isBackfillUnseeded = true;
                                }
                            }
                        }
                        continue;
                    }
                    if (type == WalTxnType.MAT_VIEW_DEFINITION) {
                        if (isRecordingPendingDefinition) {
                            if (!hasPendingDefinition) {
                                state.recordPendingDefinitionSeqTxn(seqTxn);
                                hasPendingDefinition = true;
                                LOG.info().$("materialized view definition waits in its WAL, refreshes and view ALTERs wait for it [view=")
                                        .$(viewToken)
                                        .$(", definitionSeqTxn=").$(seqTxn)
                                        .$(", appliedSeqTxn=").$(appliedSeqTxn)
                                        .I$();
                                if (newestBackfillSeqTxn < 0 && unreadSeqTxn < 0) {
                                    // every refresh waits for this definition, and no backfill or unreadable record sits above it
                                    scanPendingBaseOnly = true;
                                }
                            }
                        } else {
                            // Promote records no pendingDefinitionSeqTxn (Window P2 apply would never clear it).
                            // Record pendingPromoteDefinitionSeqTxn (checked via isMatViewWalApplied) so post-promote
                            // REFRESH ... RANGE and view ALTERs wait or refuse until WAL apply passes this event, and
                            // pendingRefreshWalSeqTxn so FULL/INCREMENTAL/PERIOD/IMMEDIATE refreshes defer and reconcile.
                            pendingPromoteDefinitionSeqTxn = Math.max(pendingPromoteDefinitionSeqTxn, seqTxn);
                            final long barrier = isWallClockEnabled
                                    ? seqTxn
                                    : Math.max(seqTxn, Math.max(newestBackfillSeqTxn, unreadSeqTxn));
                            pendingRefreshWalSeqTxn = Math.max(pendingRefreshWalSeqTxn, barrier);
                            if (isWallClockEnabled) {
                                scanPendingBaseOnly = true;
                            }
                        }
                    }
                }
                if (!isCursorMisstepped && state != null) {
                    if (candidateMaxBucketEnd != Long.MIN_VALUE) {
                        state.advanceAcceptedBackfillFrontier(MatViewBackfillValidator.safeBackfillAnchor(
                                bootDefinition.getBaseTableTimestampDriver(),
                                candidateMaxBucketEnd,
                                refreshLimitHoursOrMonths
                        ));
                        state.advanceAcceptedBackfillBucketEnd(candidateMaxBucketEnd);
                    }
                    if (pendingRefreshWalSeqTxn > -1) {
                        state.recordPendingRefreshWalSeqTxn(pendingRefreshWalSeqTxn);
                    }
                    if (pendingPromoteDefinitionSeqTxn > -1) {
                        state.recordPendingPromoteDefinitionSeqTxn(pendingPromoteDefinitionSeqTxn);
                    }
                }
            } finally {
                if (unreadSeqTxn > -1) {
                    if (isRecordingPendingDefinition && state != null) {
                        state.recordPendingRefreshLimitSeqTxn(unreadSeqTxn);
                    }
                    LOG.info().$("could not read materialized view WAL transaction, it counts as no pending definition, and at boot as a pending REFRESH LIMIT [view=")
                            .$(viewToken)
                            .$(", seqTxn=").$(unreadSeqTxn)
                            .I$();
                }
            }
        } catch (Throwable th) {
            LOG.error().$("could not read pending definition of materialized view, recording none [view=")
                    .$(viewToken)
                    .$(", ex=").$(th)
                    .I$();
        } finally {
            walEventReader.close();
            path.trimTo(pathLen);
        }
        assert !isCursorMisstepped : viewToken;
        assert !isBackfillUnseeded : viewToken;
    }

    private void recordUnappliedPendingBaseTable(
            TableToken viewToken,
            long seqTxn,
            long appliedSeqTxn,
            WalEventCursor.MatViewDefinitionInfo defInfo,
            boolean isBootLoad
    ) {
        if (!defInfo.isBaseTableChange()) {
            return;
        }
        final String pendingBase = Chars.toString(defInfo.getBaseTableName());
        synchronized (dependentViewGraph) {
            final long currentApplied = isBootLoad
                    ? appliedSeqTxn
                    : Math.max(appliedSeqTxn, tableSequencerAPI.getTxnTracker(viewToken).getWriterTxn());
            if (seqTxn > currentApplied) {
                final TableToken targetBase = getTableTokenIfExists(pendingBase);
                if (targetBase == null
                        || (!targetBase.isDelta() && tableSequencerAPI.getPendingDeltaTableSwitch(targetBase) <= 0)) {
                    dependentViewGraph.recordPendingBaseTable(viewToken, seqTxn, pendingBase);
                }
            }
        }
    }

    /**
     * Locks a non-WAL table for DROP or RENAME, see {@link #lockAll}. When the lock fails while only
     * view compile runs hold the table, it waits for those runs and tries again, see
     * {@link #awaitViewCompiles}, but only on the table the statement resolved: after each wait it
     * checks that the name still maps to that table, and checks again under the lock of a retry.
     * The DDL then never acts on a table that another session created under the same name.
     *
     * @return null when the table is locked, or the reason of a failed lock attempt
     * @throws CairoException when the name maps to no table after a wait
     */
    private String lockAllAfterViewCompiles(TableToken tableToken, String lockReason) {
        long timeoutStartMs = Numbers.LONG_NULL;
        // the reason of the last attempt that a wait followed
        String waitedReason = null;
        while (true) {
            final long compileRunActivity = viewStateStore.getCompileRunActivity();
            final String reason = lockAll(tableToken, lockReason, false);
            if (reason == null) {
                // While this thread holds the locks, no session can drop or rename the table that
                // owns the directory, so the name cannot change before the DDL is done.
                if (waitedReason != null && !tableToken.equals(tableNameRegistry.getTableToken(tableToken.getTableName()))) {
                    // another session changed the name after the check that followed the wait,
                    // and this lock took the pools of whatever owns the directory name now
                    unlockTableUnsafe(tableToken, null, false);
                    return waitedReason;
                }
                return null;
            }
            // a view compile borrows readers and, for table_partitions(), table metadata
            //noinspection StringEquality
            if (reason != REASON_BUSY_READER && reason != REASON_BUSY_TABLE_READER_METADATA_POOL) {
                return reason;
            }
            timeoutStartMs = awaitViewCompiles(tableToken, readerPool, tableMetadataPool, compileRunActivity, timeoutStartMs);
            if (timeoutStartMs == Numbers.LONG_NULL) {
                return reason;
            }
            if (!isTableTokenCurrent(tableToken, tableNameRegistry.getTableToken(tableToken.getTableName()))) {
                // another session replaced the table during the wait
                return reason;
            }
            waitedReason = reason;
            final Runnable callback = viewCompileRetryCallback;
            if (callback != null) {
                callback.run();
            }
        }
    }

    /**
     * Locks the pools of the directory of a table that CREATE makes, under the name it reserved. A dropped non-WAL
     * table of the same name had the same directory, and its pools may still be busy: the DROP gives the name back
     * before it lets go of them, and a borrow that resolved the table before the DROP can take a pool slot after it,
     * until opening the table fails. Retries a busy lock with a growing sleep, because every failed pool lock logs,
     * for at most the spin lock timeout. The caller keeps the name throughout, so that no other session makes a table
     * of that name in the meantime.
     * <p>
     * Stops retrying as soon as a role switch, such as a demote, waits for the role-switch read lock that the calling
     * execution holds, as pg-wire and HTTP run DDL, see {@link #isRoleSwitchWaitingForCurrentReadHold()}: the switch,
     * and every fenced commit queued behind it, would otherwise wait for the pools too.
     *
     * @return null when the pools are locked, or the reason of the last failed attempt
     */
    private String lockAllOfNewTable(TableToken tableToken) {
        final MillisecondClock clock = configuration.getMillisecondClock();
        final long deadline = clock.getTicks() + configuration.getSpinLockTimeout();
        long sleepMillis = 1;
        while (true) {
            final String lockedReason = lockAll(tableToken, "createTable", true);
            if (lockedReason == null || clock.getTicks() > deadline || isRoleSwitchWaitingForCurrentReadHold()) {
                return lockedReason;
            }
            Os.sleep(sleepMillis);
            sleepMillis = Math.min(sleepMillis * 2, LOCK_ALL_RETRY_MAX_SLEEP_MILLIS);
        }
    }

    // Returns the seqTxn that the view's table has applied up to, or -1 when its _txn file cannot be read. Then the load
    // scans every transaction of the view's WAL for its base table id, and the boot load records no pending definition,
    // since it cannot tell an applied definition event from one that waits.
    private long readMatViewAppliedSeqTxn(TableToken viewToken, Path path, int pathLen) {
        try (TableMetadata metadata = getTableMetadata(viewToken); TxReader txReader = new TxReader(configuration.getFilesFacade())) {
            path.trimTo(pathLen).concat(viewToken).concat(TableUtils.TXN_FILE_NAME);
            txReader.ofRO(path.$(), metadata.getTimestampType(), metadata.getPartitionBy());
            TableUtils.safeReadTxn(txReader, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
            return txReader.getSeqTxn();
        } catch (Throwable th) {
            LOG.info().$("could not read applied seqTxn of materialized view [view=")
                    .$(viewToken)
                    .$(", ex=").$(th)
                    .I$();
            return -1;
        } finally {
            path.trimTo(pathLen);
        }
    }

    private void notifyPoolsTableDropped(TableToken tableToken, boolean fullDropped) {
        partitionPurgeSafeTables.remove(tableToken.getDirName());
        readerPool.notifyDropped(tableToken, fullDropped);
        walWriterPool.notifyDropped(tableToken, fullDropped);
        viewWalWriterPool.notifyDropped(tableToken, fullDropped);
        tableMetadataPool.notifyDropped(tableToken, fullDropped);
        sequencerMetadataPool.notifyDropped(tableToken, fullDropped);
    }

    private void notifyViewStoresAboutDrop(TableToken droppedToken) {
        viewGraph.removeView(droppedToken);
        viewStateStore.removeViewState(droppedToken);

        // this event will result in recompiling of dependent views, and updating their state
        enqueueCompileView(droppedToken);
    }

    private void onTableOrViewOrMatViewCreated(
            SecurityContext securityContext,
            TableStructure struct,
            TableToken tableToken,
            int tableKind
    ) {
        final DdlListener ddlListener = getDdlListener(tableToken);
        ddlListener.onTableOrViewOrMatViewCreated(securityContext, tableToken, tableKind);
        try {
            struct.onCreated(this, tableToken);
        } catch (Throwable th) {
            try {
                ddlListener.onTableOrViewOrMatViewDropped(tableToken);
            } catch (Throwable rollbackEx) {
                th.addSuppressed(rollbackEx);
            }
            throw th;
        }
    }

    /**
     * Rewrites {@code _lv.s} from {@code state}, replacing a torn / corrupt file with a
     * freshly reconstructed CORE_STATE block so a later restart reads it via the normal
     * load path. Used by {@link #buildViewGraphs()} after it recovers the durable
     * watermarks of a view whose state file was unreadable.
     */
    private void persistLiveViewState(TableToken liveViewToken, LiveViewStateReader state) {
        final FilesFacade ff = configuration.getFilesFacade();
        try (
                BlockFileWriter writer = new BlockFileWriter(ff, configuration.getCommitMode());
                Path p = new Path()
        ) {
            p.of(configuration.getDbRoot()).concat(liveViewToken).concat(LiveViewState.LIVE_VIEW_STATE_FILE_NAME);
            // Remove the torn file first so the writer creates a fresh, well-formed
            // BlockFile (mapping the truncated file would leave the region header
            // uninitialised) - the same fresh-write path CREATE takes.
            ff.removeQuiet(p.$());
            writer.of(p.$());
            LiveViewState.append(state, writer);
        }
    }

    private CairoError poisonEngine(Throwable failure) {
        CairoException syncFailure = null;
        Throwable cursor = failure;
        while (cursor != null) {
            if (cursor instanceof CairoException cairoException && cairoException.isDataSyncFailure()) {
                syncFailure = cairoException;
                break;
            }
            cursor = cursor.getCause();
        }
        if (syncFailure == null) {
            return new CairoError(failure);
        }

        final DurabilityFailure detail = new DurabilityFailure(
                syncFailure.getErrno(),
                syncFailure.getDataSyncOperation(),
                syncFailure.getFlyweightMessage().toString()
        );
        if (durabilityFailure.compareAndSet(null, detail)) {
            // the message names the failed file: built before the LOG chain
            final String detailText = detail.toString();
            LOG.critical().$("fatal durability barrier failure [").$(detailText).$(']').$();
            durabilityFailureHandler.onFailure(detail);
        }
        // A handler further up gets the stop error a handler below threw: keep it, with what it carries
        return failure instanceof CairoError stopError ? stopError : new CairoError(syncFailure);
    }

    private TableToken rebaseWalTable0(TableToken oldToken, String suppliedDir, boolean replicaVariant) {
        assertRebaseRole(replicaVariant);
        // Live views are refused alongside plain views. A live view is a WAL table, so
        // isView() - which is Type.VIEW exactly - let one through to a rebase that mints
        // a new dir and table id while its registry entry, refresh state and _lv files
        // still describe the old one; only the SQL layer stood in the way. Mat views
        // stay allowed: ALTER MATERIALIZED VIEW ... REBASE WAL is supported and carries
        // its own dependent-invalidation path (MatViewTest#testRebaseWalMaterializedView).
        if (!oldToken.isWal() || oldToken.isView() || oldToken.isLiveView()) {
            throw CairoException.nonCritical().put("REBASE WAL is supported only for WAL tables [table=").put(oldToken.getTableName()).put(']');
        }
        if (!tableSequencerAPI.getTxnTracker(oldToken).isHardSuspended()) {
            throw CairoException.nonCritical().put("REBASE WAL requires the table to be suspended first [table=").put(oldToken.getTableName()).put(']');
        }
        // Require suspension to actually stop writes, so the table is quiescent without extra locking:
        // with write-denial on, getWalWriter rejects ingestion for a hard-suspended table.
        if (!configuration.isWalApplySuspendedWriteDenied()) {
            throw CairoException.nonCritical().put("REBASE WAL requires cairo.wal.apply.suspended.write.denied=true so that suspension blocks writes [table=").put(oldToken.getTableName()).put(']');
        }
        // The rebase repoints the name registry (dropTable/registerName), which a read-only instance
        // (cairo.read.only=true) refuses. Fail early with a clear message instead of deep in the registry.
        if (configuration.isReadOnlyInstance()) {
            throw CairoException.nonCritical().put("REBASE WAL is not supported on a read-only instance [table=").put(oldToken.getTableName()).put(']');
        }

        final FilesFacade ff = configuration.getFilesFacade();
        final int mkDirMode = configuration.getMkDirMode();
        final CharSequence root = configuration.getDbRoot();
        final String tableName = oldToken.getTableName();
        final int newTableId;
        final String newDirName;
        if (suppliedDir != null) {
            // Replica variant: adopt the primary's dir (and the tableId encoded in it) verbatim so both
            // nodes converge on the same identity; the local table-id generator is floored to at least
            // newTableId once validation and rename succeed below.
            try {
                newTableId = TableUtils.getTableIdFromTableDir(suppliedDir);
            } catch (NumericException e) {
                throw CairoException.nonCritical().put("invalid rebase target directory [dir=").put(suppliedDir).put(']');
            }
            newDirName = suppliedDir;
            // The supplied dir must be free. The swap below registers newDirName as the live table
            // (registerName unconditionally repoints the reverse-map entry), and ff.rename only refuses a
            // NON-empty destination - so an empty victim dir (a freshly-created, partition-less table) could
            // be hijacked and its registry entry clobbered. Reject if the dir is already present on disk.
            try (Path p = new Path()) {
                if (ff.exists(p.of(root).concat(newDirName).$())) {
                    throw CairoException.nonCritical().put("rebase target directory already exists [dir=").put(newDirName).put(']');
                }
            }
        } else {
            newTableId = (int) tableIdGenerator.getNextId();
            newDirName = TableUtils.getTableDir(configuration.mangleTableDirNames(), tableName, newTableId, true);
        }
        // Carry the kind across verbatim. The boolean form this used to take could not
        // spell LIVE_VIEW, so it would have handed a rebased live view back as a plain
        // table; a mat view, which the guard above does admit, keeps its kind either way.
        TableToken newToken = new TableToken(
                tableName, newDirName, configuration.getDbLogName(), newTableId,
                oldToken.getType(), true,
                oldToken.isSystem(), oldToken.isProtected(), oldToken.isPublic()
        );

        // Serialize against concurrent create/drop/rename/rebase of this name. No write-quiescence lock is
        // needed: the gate above guarantees the table is hard-suspended with write-denial on, so getWalWriter
        // already rejects ingestion and the apply job skips it.
        while (!lockTableCreate(oldToken)) {
            Os.pause();
        }
        boolean staged = false;
        boolean renamed = false;
        boolean oldTableDropped = false;
        TableWriter oldWriter = null;
        try {
            // Fence any in-flight apply and snapshot a consistent applied state (the table is suspended,
            // so the writer is free). The replica REBASE WAL INTO variant is the read-only replica's own
            // follow-the-primary reconstruction (gated to a read-only replica by assertRebaseRole), so it
            // acquires through getWriterUnsafe -- the enterprise getWriter override would otherwise refuse
            // it on isReadOnlyMode(). The plain variant keeps the read-only-refusing getWriter acquire so a
            // client REBASE WAL on a demoting primary is refused (the demote write-fence).
            oldWriter = replicaVariant ? getWriterUnsafe(oldToken, "rebase") : getWriter(oldToken, "rebase");

            // Delta catalogs retain transaction numbers that a WAL rebase resets to zero.
            if (oldWriter.getMetadata().getWriteMode() == TableWriteMode.DELTA_RUNS) {
                throw CairoException.nonCritical().put("cannot rebase WAL for a Delta table [table=").put(tableName).put(']');
            }
            if (oldWriter.getTxWriter().hasDeltaState()) {
                throw CairoException.nonCritical()
                        .put("cannot rebase WAL, table has a delta-active partition or delta data [table=")
                        .put(tableName).put(']');
            }

            // Trim and close cached merge-append partition frames before hard-linking directories into the rebased
            // table so newToken inherits no preallocated tail slack and oldWriter retains no open partition FDs.
            oldWriter.releaseCompositeFramesBeforeRebase();

            try (Path src = new Path(); Path dst = new Path()) {
                // Build the clone in a hidden ".rebase/" staging dir (mirrors ".download"/".checkpoint").
                // Startup table-dir scans only consider immediate db-root children that are complete tables
                // and never recurse into dot-prefixed dirs, so the in-progress clone is invisible; a crash
                // mid-build leaves only an ignored ".rebase/<dir>" orphan. The sequencer is created only
                // AFTER the rename, in the final dir, so the sequencer registry never binds the staging path.
                dst.of(root).concat(TableUtils.REBASE_TMP_DIR).concat(newToken);
                if (ff.mkdirs(dst.slash(), mkDirMode) != 0) {
                    throw CairoException.critical(ff.errno()).put("could not create rebase staging dir [path=").put(dst).put(']');
                }
                staged = true;

                // Build the rebased table in the staging dir: clone data (hard-link partitions, copy
                // table-root files, exclude txn_seq/wal*), reset _txn/_meta for a fresh table, create the
                // sequencer files, and (primary only) write the _rebase_new marker. The atomic rename below
                // then carries the complete table into place.
                final long baselineTxn = WalUtils.cloneTableDirForRebase(
                        configuration,
                        getWalDirectoryPolicy(),
                        src.of(root).concat(oldToken),
                        dst.of(root).concat(TableUtils.REBASE_TMP_DIR).concat(newDirName),
                        newToken, newTableId,
                        !replicaVariant,
                        localDurabilityPolicy.isLocalDurabilityEnabled(),
                        Misc.getThreadLocalSink()
                );
                if (baselineTxn > -1) {
                    RecoveryCoordinator.pinPublishedBaseline(this, newToken, baselineTxn);
                }

                // Atomically move the completed clone into its final location.
                // renameDurable: the fsyncDirDurable below is the covering barrier on POSIX, but it is a
                // no-op on a restricted (Windows) file system, where a durable move is the only barrier
                // available for this publish.
                if (ff.renameDurable(src.of(root).concat(TableUtils.REBASE_TMP_DIR).concat(newToken).$(), dst.of(root).concat(newToken).$()) != Files.FILES_RENAME_OK) {
                    throw CairoException.critical(ff.errno()).put("could not move rebased table into place [from=").put(src).put(", to=").put(dst).put(']');
                }
                renamed = true;

                // Data before pointer. The rename publishes the table's directory entry in the db root, and on
                // POSIX a new entry is durable only once its parent directory is fsynced. The registry swap below
                // is durable in every commit mode (GrowOnlyTableNameRegistryStore.logSwapTable syncs tables.d), so
                // without this fsync a power loss between the two leaves a durable registry entry naming a lost
                // directory: the table disappears, and an ADAPTIVE start refuses because
                // RecoveryCoordinator.recover() reads _meta of every registered WAL table. The fsync is
                // unconditional because the swap's durability is. A crash before it leaves the old table live,
                // with the new directory as a duplicate-name orphan.
                TableUtils.fsyncDirDurable(ff, dst.of(root).$());
                if (suppliedDir != null) {
                    tableIdGenerator.ensureAtLeast(newTableId);
                }

                // Drop the old table and register the rebuilt directory in one durable step (one tables.d sync in
                // logSwapTable), so a power loss cannot leave the old table dropped and the new one unregistered.
                // A crash after the swap publishes the new table, unseeded until commitRebaseSeed below. swapTable
                // drops the old directory, evicts its metadata-cache entry, repoints the name to the new directory
                // and hydrates its cache.
                final TableToken swapped = tableNameRegistry.swapTable(
                        oldToken,
                        tableName,
                        newDirName,
                        newTableId,
                        oldToken.getType(),
                        true
                );
                if (swapped == null) {
                    throw CairoException.nonCritical()
                            .put("rebase target name was taken concurrently [table=").put(tableName).put(']');
                }
                // The swap is the point of no return: from here the new directory is the table (its hard links
                // are the only surviving copy of the data), so the catch below must leave it on disk.
                oldTableDropped = true;
                newToken = swapped;

                // Seed two empty transactions so real data starts at seqTxn 3 (the uploader skips seqTxn 1
                // and records seqTxn 2 as first_txn=2). The second seed is what stops an idle rebased table
                // busy-spinning the uploader: it ensures max_txn >= 2 so the uploader has a seqTxn 2 to
                // settle on even when no data follows (see WalWriter.commitRebaseSeed). On a replica these
                // seeds are local-only (never uploaded): they advance the new sequencer to seqTxn 2 so the
                // downloader resumes from the primary's seqTxn 3 rather than stalling on the missing
                // baseline below first_txn.
                // The replica variant seeds on a read-only replica, so it acquires through
                // getWalWriterUnsafe (the enterprise getWalWriter override refuses on isReadOnlyMode());
                // the plain variant keeps the gated getWalWriter, consistent with the old-table acquire above.
                try (WalWriter walWriter = replicaVariant ? getWalWriterUnsafe(newToken) : getWalWriter(newToken)) {
                    walWriter.commitRebaseSeed();
                }

                final TableMetadata sourceMetadata = oldWriter.getMetadata();
                getWalListener().tableCreated(
                        newToken,
                        configuration.getMicrosecondClock().getTicks(),
                        sourceMetadata.getPartitionBy(),
                        sourceMetadata.getTimestampIndex() < 0 ? ColumnType.UNDEFINED : sourceMetadata.getTimestampType()
                );
            } catch (Throwable th) {
                try {
                    // Discard the half-built new dir ONLY while the old table is still intact. Once the swap
                    // has oldTableDropped (old dropped), the new dir IS the table - its hard links are the only
                    // surviving copy of the data - so leave it on disk for startup to adopt; deleting it here
                    // would destroy the table.
                    if (!oldTableDropped) {
                        try (Path p = new Path()) {
                            if (renamed) {
                                p.of(root).concat(newToken).$();
                            } else if (staged) {
                                p.of(root).concat(TableUtils.REBASE_TMP_DIR).concat(newToken).$();
                            }
                            if (renamed || staged) {
                                ff.rmdir(p, true);
                            }
                        }
                        // The clone's baseline pin and its txn tracker belong to a directory that is gone and was
                        // never registered, so nothing else would ever release them.
                        RecoveryCoordinator.unpinEpoch(this, newToken);
                        tableSequencerAPI.purgeTxnTracker(newToken.getDirName());
                    }
                } catch (Throwable cleanupEx) {
                    th.addSuppressed(cleanupEx);
                }
                throw th;
            }

            // If the rebased object is a materialized view, register the new dir as a fresh mat view
            // (its _mv/_mv.s files were cloned). The refresh watermark is intentionally NOT carried over
            // (see plan): createViewState installs default state, so the view does one full refresh.
            // Best-effort: a registration failure must not undo the already-oldTableDropped rebase.
            if (newToken.isMatView()) {
                try (
                        Path p = new Path();
                        BlockFileReader blockReader = new BlockFileReader(configuration)
                ) {
                    final int mvRootLen = p.of(root).size();
                    final MatViewDefinition def = new MatViewDefinition();
                    MatViewDefinition.readFrom(this, def, blockReader, p, mvRootLen, newToken);
                    // the rebased view keeps its edge also on a dependency loop
                    if (dependentViewGraph.addView(def, true)) {
                        matViewStateStore.createViewState(def);
                    }
                } catch (Throwable mvEx) {
                    LOG.error().$("could not register rebased materialized view, it may need manual recreation [view=")
                            .$(newToken).$(", e=").$(mvEx).I$();
                }
            }

            // Dependent mat views were refreshed against the old base sequencer; the rebase reset it to 0,
            // so their watermarks no longer map onto the new base. Force a full refresh of any dependents
            // (covers a rebased base table, and a rebased mat view that is itself a base of another).
            matViewStateStore.enqueueInvalidateDependentViews(newToken, "base table rebase");
            // Dependent live views hold the same kind of stale watermark, but they cannot recover by
            // refreshing: refreshViewsForBaseTable only advances a view when seqTxn exceeds its
            // lastProcessedSeqTxn, so a sequencer restarted near zero drops every post-rebase commit
            // below that gate. Without this the view serves indefinitely stale data while live_views()
            // still reports it healthy. invalidateLiveViewsForBaseTable resolves dependents by base
            // table name, which the rebase preserves, so either token finds the same set.
            // Best-effort for the same reason as the mat view registration above: this call sits past
            // the registry commit, so a throw would skip the rebase-source marker, the _txn/_meta
            // tombstone, the sequencer drop and the pool eviction below, stranding the old directory
            // where WalPurgeJob can never reclaim it. Unlike the queue publish on the line before,
            // this one can throw: invalidateLiveViewsForBaseTable0's per-view catch covers only the
            // _lv.s write, leaving the BlockFileWriter/Path try-with-resources and
            // tryFreeRuntimeStateIfInvalid unguarded.
            //
            // A view left valid because this failed does NOT self-heal. buildViewGraphs only
            // synthesizes an invalidation when the base is missing or non-WAL, and a rebase keeps
            // both; scanForLaggingViews' ahead-of-base guard catches the view only while its stale
            // watermark still exceeds the rebased sequencer's lastTxn, and goes quiet for good once
            // new commits climb past it - resuming mid-stream and skipping everything in between.
            // This log line is the operator's only signal.
            try {
                invalidateLiveViewsForBaseTable(newToken, "base table rebase");
            } catch (Throwable lvEx) {
                LiveViewEvent.REBASE_INVALIDATION_FAILED.error(LOG).$("could not invalidate live views after base table rebase, they may need manual recreation [base=")
                        .$(newToken).$(", e=").$(lvEx).I$();
            }

            // Committed. Tear down the old table (data survives via new dir hard links). Mark the dir as
            // the rebase SOURCE first: the uploader stats this marker as the dir winds down and records
            // the table in the replication index with the rebase-source flag (the high bit of last_txn)
            // instead of a drop, so the object-store baseline is kept for the rebased table and replicas
            // keep the dir they already have. Remove _txn/_meta to tombstone the dir for WalPurgeJob, but
            // do NOT rmdir here and do NOT remove the upload.pending marker: that raced the uploader's
            // in-flight read of txn_seq and lost the record. The purge job reclaims the dir later, once
            // the uploader has recorded the flag and cleared the sequencer upload.pending marker itself.
            oldWriter.close();
            oldWriter = null;
            try (Path p = new Path()) {
                p.of(root).concat(oldToken);
                WalUtils.writeRebaseSourceMarker(ff, p);
                final int len = p.size();
                ff.removeQuiet(p.concat(TableUtils.TXN_FILE_NAME).$());
                ff.removeQuiet(p.trimTo(len).concat(TableUtils.META_FILE_NAME).$());
            }
            tableSequencerAPI.dropTable(oldToken, false);
            // Keep the old dir's reverse-map entry in the dropped state dropTable already set, and only
            // evict its pooled resources (exactly what a normal WAL drop does). Calling removeTableToken
            // here would purgeToken the entry, but WalPurgeJob enumerates tables solely via the reverse
            // map (forAllWalTables); with the entry gone it would never visit the dir and never reclaim
            // it, leaking the dir - txn_seq, _rebase_source marker, symbol maps - forever. Leaving the
            // dropped entry lets WalPurgeJob sweep the dir like any dropped table (and it is WalPurgeJob
            // that calls removeTableToken once the dir is actually deleted).
            notifyPoolsTableDropped(oldToken, false);
            // Drop the entries the mat view state store keys by the old dir name: a mat view's state, and the TRUNCATE
            // record of a table some view uses as its base, as a drop does.
            matViewStateStore.removeViewState(oldToken);
            if (oldToken.isMatView()) {
                // Drop the old mat view's graph entries (keyed by the old dir name).
                dependentViewGraph.removeView(oldToken);
            }
        } finally {
            try {
                if (oldWriter != null) {
                    oldWriter.close();
                }
            } finally {
                unlockTableCreate(oldToken);
            }
        }
        enqueueCompileView(newToken);
        return newToken;
    }

    /**
     * Registers a definition-less load-failure stub for {@code liveViewToken} so a view
     * the load path could not read stays visible in {@code live_views()} and droppable,
     * instead of being silently skipped (which strands the directory as an invisible,
     * undroppable zombie). No-op when the view is already registered, so a failure that
     * fires after {@link #buildViewGraphs()} has already registered the real instance
     * (e.g. a later checkpoint sweep throwing) never clobbers it with a stub.
     */
    private void registerLiveViewStubIfAbsent(TableToken liveViewToken, LiveViewLifecycleState stubState) {
        if (liveViewRegistry.getViewInstance(liveViewToken.getTableName()) == null) {
            liveViewRegistry.registerStubView(new LiveViewInstance(liveViewToken, stubState, nextLiveViewLifecycleIdentity()));
        }
    }

    private TableToken rename0(Path fromPath, TableToken fromTableToken, Path toPath, CharSequence toTableName) {

        // !!! we do not care what is inside the path1 & path2, we will reset them anyway
        final FilesFacade ff = configuration.getFilesFacade();
        final CharSequence root = configuration.getDbRoot();

        fromPath.of(root).concat(fromTableToken).$();

        final TableToken toTableToken = lockTableName(toTableName, fromTableToken.getTableId(), fromTableToken.isView(), fromTableToken.isMatView(), fromTableToken.isWal());
        if (toTableToken == null) {
            LOG.error()
                    .$("rename target exists [from='").$(fromTableToken)
                    .$("', to='").$safe(toTableName)
                    .I$();
            throw CairoException.nonCritical().put("Rename target exists");
        }
        while (!lockTableCreate(toTableToken)) {
            Os.pause();
        }

        if (ff.exists(toPath.of(root).concat(toTableToken).$())) {
            tableNameRegistry.unlockTableName(toTableToken);
        }

        try {
            if (ff.rename(fromPath.$(), toPath.$()) != Files.FILES_RENAME_OK) {
                final int error = ff.errno();
                LOG.error()
                        .$("could not rename [from='").$(fromPath)
                        .$("', to='").$(toPath)
                        .$("', error=").$(error)
                        .I$();
                throw CairoException.critical(error)
                        .put("could not rename [from='").put(fromPath)
                        .put("', to='").put(toPath)
                        .put(']');
            }
            tableNameRegistry.registerName(toTableToken);
            return toTableToken;
        } finally {
            tableNameRegistry.unlockTableName(toTableToken);
            unlockTableCreate(toTableToken);
        }
    }

    // A Delta table sequences its rename through its own writer, like any other structural change.
    private long renameDeltaTable(TableToken fromTableToken, String toTableName, SecurityContext securityContext) {
        try (
                TableWriterAPI writer = getTableWriterAPI(fromTableToken, "rename");
                AlterOperation operation = new AlterOperation()
        ) {
            operation.ofRenameTable(fromTableToken, toTableName);
            operation.withSecurityContext(securityContext);
            return writer.apply(operation, true);
        }
    }

    /**
     * Rethrows {@code e} unless it reports a torn file that the table writer repairs on open by continuing from
     * the intact previous transaction: a torn {@code _txn} of a non-WAL table, or a {@code _cv} that cannot serve
     * the column version {@code _txn} names. Nothing else opens a non-WAL table's writer before its next write,
     * so this opens it to repair the table, as {@link #getTableMetadata} does on failure, and rethrows {@code e}
     * when that fails too.
     * <p>
     * WAL apply opens a WAL table's writer only when the table lags its sequencer. A torn {@code _txn} reads as
     * that lag, but a torn {@code _cv} does not, so the read repairs the table too. It then notifies WAL apply,
     * which replays the transaction the repair rolled back or, when the writer refused to open, opens it again
     * and suspends the table with the writer's error. A suspended table is not repaired on read.
     */
    private void repairTornFilesOrRethrow(TableToken tableToken, CairoException e) {
        if (e.isCvTorn()) {
            if (!tableToken.isWal()) {
                tryRepairTable(tableToken, e);
                return;
            }
            if (tableSequencerAPI.isSuspended(tableToken)) {
                throw e;
            }
            try {
                tryRepairTable(tableToken, e);
            } finally {
                notifyWalTxnCommitted(tableToken);
            }
            return;
        }
        if (tableToken.isWal() || !e.isTxnLiveAreaTorn()) {
            throw e;
        }
        tryRepairTable(tableToken, e);
    }

    // Scoreboard pool hook: an ADAPTIVE table's epoch pin keeps the files its durable epoch names until the
    // next epoch supersedes it, however long the table sits idle. Idle eviction frees the pooled scoreboard
    // that carried the pin, so every replacement is seeded from the table's SeqTxnTracker, which is not
    // evicted. Without the seed, the next O3 rewrite, UPDATE, squash, DROP PARTITION or TTL would delete
    // files a restart rewinds to.
    private void restoreEpochPin(CharSequence tableDirName, TxnScoreboard scoreboard) {
        final SeqTxnTracker tracker = tableSequencerAPI.getTxnTrackerIfExists(tableDirName);
        if (tracker != null) {
            tracker.restoreEpochPin(scoreboard);
        }
    }

    // Best-effort cleanup for a live view CREATE that failed between
    // createTableOrViewOrMatViewUnsecure(deferRegisterName=true) and
    // commitDeferredTableNameAndRelease. dropTableOrViewOrMatView cannot run
    // yet because the token is not committed to the registry, so this method
    // drops the sequencer entry, removes the on-disk directory, and releases
    // the per-token name and create locks. All steps swallow failures and log,
    // because the caller's outer throw carries the original cause.
    private void rollbackDeferredLiveViewCreate(Path path, TableToken tableToken) {
        try {
            try {
                tableSequencerAPI.dropTable(tableToken, true);
            } catch (Throwable th) {
                LiveViewEvent.PARTIAL_CREATE_SEQUENCER_DROP_FAILED.error(LOG).$("could not drop sequencer entry for partial live view [view=").$(tableToken)
                        .$(", err=").$(th).I$();
            }
            try {
                final FilesFacade ff = configuration.getFilesFacade();
                path.of(configuration.getDbRoot()).concat(tableToken).$();
                if (ff.exists(path.$()) && !ff.unlinkOrRemove(path, LOG)) {
                    LiveViewEvent.PARTIAL_CREATE_CLEANUP_FAILED.error(LOG).$("could not clean up partial live view fs [view=").$(tableToken)
                            .$(", errno=").$(ff.errno()).I$();
                }
            } catch (Throwable th) {
                LiveViewEvent.PARTIAL_CREATE_CLEANUP_FAILED.error(LOG).$("could not clean up partial live view fs [view=").$(tableToken)
                        .$(", err=").$(th).I$();
            }
        } finally {
            // Both unlocks are safe to call after commitDeferredTableNameAndRelease
            // already released them: unlockTableName is remove(name, LOCKED_TOKEN),
            // unlockTableCreate is remove(name, token) - both no-op when absent.
            try {
                tableNameRegistry.unlockTableName(tableToken);
            } catch (Throwable ignored) {
            }
            try {
                unlockTableCreate(tableToken);
            } catch (Throwable ignored) {
            }
        }
    }

    // Records the release that starts on the database directory, before it changes anything there: see
    // LastRunVersion. A read-only instance writes nothing to the directory.
    private void saveLastRunVersion() {
        if (!configuration.isReadOnlyInstance()) {
            LastRunVersion.save(configuration, getOssVersion(), getEnterpriseVersion());
        }
    }

    private boolean tryLockWalPurgeJob0(long timeout, TimeUnit timeUnit) {
        if (timeout == 0) {
            return walPurgeJobLock.tryLock();
        }
        return walPurgeJobLock.tryLock(timeout, timeUnit);
    }

    private void tryRepairTable(TableToken tableToken, CairoException rethrow) {
        LOG.info()
                .$("starting table repair [table=").$(tableToken)
                .$(", cause=").$safe(rethrow.getFlyweightMessage())
                .I$();
        try {
            writerPool.get(tableToken, "repair").close();
            LOG.info().$("table repair succeeded [table=").$(tableToken).I$();
        } catch (EntryUnavailableException e) {
            // This is fine, writer is busy. Throw back origin error.
            LOG.info().$("writer is busy, skipping repair [table=").$(tableToken).I$();
            throw rethrow;
        } catch (Throwable th) {
            LOG.critical()
                    .$("table repair failed [table=").$(tableToken)
                    .$(", error=").$safe(th.getMessage())
                    .I$();
            throw rethrow;
        }
    }

    private void unlockTableUnsafe(TableToken tableToken, TableWriter writer, boolean newTable) {
        readerPool.unlock(tableToken);
        writerPool.unlock(tableToken, writer, newTable);
        sequencerMetadataPool.unlock(tableToken);
        tableMetadataPool.unlock(tableToken);
    }

    private void validNameOrThrow(CharSequence tableName) {
        if (!TableUtils.isValidTableName(tableName, configuration.getMaxFileNameLength())) {
            throw CairoException.nonCritical()
                    .put("invalid table name [table=").putAsPrintable(tableName)
                    .put(']');
        }
    }

    // Compiles the anchor of a live view being created against the base columns its SELECT reads, and checks the
    // compiled function. The anchor's stored text is the parser's rendering of the typed ANCHOR EXPRESSION, or the
    // call it synthesizes from ANCHOR DAILY, so the compile positions its errors in a text the CREATE statement does
    // not contain: each error it positions is reported at the anchor's token in the statement instead.
    private void validateAnchorExpression(
            SqlCompiler compiler,
            LiveViewDefinition.LvAnchorSpec anchor,
            RecordMetadata baseProjMeta,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final Function anchorFn;
        try {
            final ExpressionNode anchorNode = compiler.parseExpression(anchor.anchorExpressionSql);
            if (anchorNode == null) {
                // The text holds no token: the rendering drops a quoted name's quotes, and a name of blanks, or one
                // that opens a comment, lexes to nothing. There is nothing to compile; the refresh refuses such an
                // anchor (LiveViewRefreshJob.buildAnchorWindow).
                return;
            }
            final FunctionParser fp = new FunctionParser(configuration, getFunctionFactoryCache());
            executionContext.setLiveViewCompile(true);
            try {
                anchorFn = fp.parseFunction(anchorNode, baseProjMeta, executionContext);
            } finally {
                executionContext.setLiveViewCompile(false);
            }
        } catch (SqlException e) {
            e.setPosition(anchor.anchorExpressionPosition);
            throw e;
        } catch (ImplicitCastException e) {
            throw e.position(anchor.anchorExpressionPosition);
        } catch (CairoException e) {
            // As for the SELECT compile in createLiveView: only CairoException itself is created per throw and
            // positioned in the compiled text. A subclass carries no such position, and PoolClosedException.INSTANCE
            // and the fiber-local EntryLockedException / LimitOverflowException flyweights never reset theirs, so
            // writing one would leak into later throws.
            if (e.getClass() == CairoException.class) {
                e.position(anchor.anchorExpressionPosition);
            }
            throw e;
        }
        try {
            // A purity reject points at the ANCHOR keyword (anchorPosition), a compile error above at the anchor's
            // own token (anchorExpressionPosition).
            validateAnchorPurity(anchorFn, anchor.anchorPosition, true);
        } finally {
            Misc.free(anchorFn);
        }
    }

    private void validateDeltaTableStructure(TableStructure struct) {
        if (struct.getWriteMode() != TableWriteMode.DELTA_RUNS) {
            throw CairoException.nonCritical().put("unsupported table write mode: ").put(struct.getWriteMode());
        }
        if (!struct.isWalEnabled() || !PartitionBy.isPartitioned(struct.getPartitionBy()) || struct.getTimestampIndex() < 0) {
            throw CairoException.nonCritical().put("Delta tables require WAL sequencing, partitioning and a designated timestamp");
        }
        if (struct.isView() || struct.isMatView() || struct.isLiveView()) {
            throw CairoException.nonCritical().put("Delta mode is only supported for regular tables");
        }
        if (struct.getTtlHoursOrMonths() != 0) {
            throw CairoException.nonCritical().put("TTL is not supported for Delta tables");
        }
        if (!isDeltaTableSupported()) {
            throw CairoException.nonCritical().put("Delta table writer is not available");
        }
    }

    private void validateDesiredMetadataVersion(TableToken tableToken, TableRecordMetadata metadata, long desiredVersion) {
        if ((desiredVersion != TableUtils.ANY_TABLE_VERSION && metadata.getMetadataVersion() != desiredVersion) || tableToken.getTableId() != metadata.getTableId()) {
            final TableReferenceOutOfDateException ex = TableReferenceOutOfDateException.of(
                    tableToken,
                    tableToken.getTableId(),
                    metadata.getTableId(),
                    desiredVersion,
                    metadata.getMetadataVersion()
            );
            metadata.close();
            throw ex;
        }
    }

    @NotNull
    private TableToken verifyTableNameForRead(CharSequence tableName) {
        TableToken token = getTableTokenIfExists(tableName);
        if (token == null || TableNameRegistry.isLocked(token)) {
            throw CairoException.tableDoesNotExist(tableName);
        }
        return token;
    }

    /**
     * Role gate for REBASE WAL. OSS has no replica concept, so the {@code INTO} (replica) variant is
     * rejected here; the enterprise engine overrides this to require a read-only replica for the
     * {@code INTO} variant and a non-replica for the plain variant.
     */
    protected void assertRebaseRole(boolean replicaVariant) {
        if (replicaVariant) {
            throw CairoException.nonCritical().put("REBASE WAL INTO is only supported on a read-only replica");
        }
    }

    protected void clearDdlListener() {
        ddlListener.clear();
    }

    protected TableWriterAPI createDeltaTableWriter(TableToken tableToken, @NotNull String lockReason) {
        throw CairoException.nonCritical().put("Delta table writer is not available");
    }

    protected @NotNull DependentViewGraph createDependentViewGraph() {
        return new DependentViewGraph();
    }

    // used in ent
    protected LiveViewStateStore createLiveViewStateStore() {
        return configuration.isLiveViewEnabled() ? new LiveViewStateStoreImpl() : NoOpLiveViewStateStore.INSTANCE;
    }

    // used in ent
    protected MatViewStateStore createMatViewStateStore() {
        return configuration.isMatViewEnabled() ? new MatViewStateStoreImpl(this) : NoOpMatViewStateStore.INSTANCE;
    }

    // used in ent
    protected Queue<MatViewTimerTask> createMatViewTimerQueue() {
        return configuration.isMatViewEnabled() ? ConcurrentQueue.createConcurrentQueue(MatViewTimerTask.ITEM_FACTORY) : new NoOpQueue<>();
    }

    protected SqlExecutionContext createRootExecutionContext() {
        return new SqlExecutionContextImpl(this, 0).with(AllowAllSecurityContext.INSTANCE);
    }

    protected @NotNull TableDiskSizeCache createTableDiskSizeCache() {
        return new TableDiskSizeCache(this);
    }

    protected @NotNull TableNameRegistry createTableNameRegistry(CairoConfiguration configuration, TableFlagResolver tableFlagResolver) {
        return configuration.isReadOnlyInstance()
                ? new TableNameRegistryRO(this, tableFlagResolver)
                : new TableNameRegistryRW(this, tableFlagResolver);
    }

    protected @NotNull <T extends AbstractTelemetryTask> Telemetry<T> createTelemetry(
            Telemetry.TelemetryTypeBuilder<T> builder,
            CairoConfiguration configuration
    ) {
        return new Telemetry<>(builder, configuration);
    }

    protected @NotNull ViewGraph createViewGraph() {
        return new ViewGraph();
    }

    /**
     * Enables the cooperative SQL circuit-breaker extension for this engine. Subclasses must call
     * this only after their constructor has established the corresponding scheduling runtime.
     */
    protected final void enableSqlExecutionCooperativePolling() {
        isSqlExecutionCooperativePollingEnabled = true;
    }

    /**
     * The QuestDB Enterprise version this engine runs as, for {@link LastRunVersion}: {@code null} in OSS,
     * which has none. {@link #completeInit()} may call it from the constructor, so an override must not read
     * the fields of its own class.
     */
    protected @Nullable CharSequence getEnterpriseVersion() {
        return null;
    }

    protected Iterable<FunctionFactory> getFunctionFactories() {
        return new FunctionFactoryCacheBuilder().scan(LOG).build();
    }

    /**
     * The QuestDB (OSS) version this engine runs as, for {@link LastRunVersion}. In OSS it is the version of
     * the build; Enterprise, whose build information names the Enterprise release, overrides it.
     * {@link #completeInit()} may call it from the constructor, so an override must not read the fields of
     * its own class.
     */
    protected CharSequence getOssVersion() {
        return configuration.getBuildInformation().getSwVersion();
    }

    protected void initDataID() {
        if (!getConfiguration().isReadOnlyInstance() && !this.dataID.isInitialized()) {
            final Rnd rnd = configuration.getRandom();
            this.dataID.initialize(rnd.nextLong(), rnd.nextLong());
        }
    }

    protected TableFlagResolver newTableFlagResolver(CairoConfiguration configuration) {
        return new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString());
    }

    /**
     * For subclass signalClose overrides that wake parked work before delegating to super:
     * woken code classifies its abort as a benign shutdown only if {@link #isClosing()}
     * already reads true, and super's own publish would come too late for it.
     */
    protected final void publishClosing() {
        closing = true;
    }

    /**
     * Boot-time reap of a live view directory {@link #buildViewGraphs()} refuses to load: one
     * carrying the {@code _lv.drop} sentinel, and one whose {@code _lv} definition is gone. Exists as
     * its own seam purely so a subclass can tell these two call sites apart from a client
     * {@code DROP}: they run once, inside the boot scan, over data no client is waiting on, and they
     * reclaim a directory this node can neither load nor recreate under its own name.
     * <p>
     * A live view is node-local derived data (every node refreshes and flushes its own copy), so a
     * deployment that fences client-visible WAL drops on a read-only node - QuestDB Enterprise
     * fences them to keep a demoting primary from acking a drop it will never replicate - must still
     * let these two through, or the shapes below are never reaped on such a node and
     * {@code buildViewGraphs} logs the same failure on every start, forever.
     */
    protected void reapLiveView(@Transient Path path, TableToken tableToken) {
        dropTableOrViewOrMatView(path, tableToken);
    }

}

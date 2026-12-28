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

package io.questdb.test.cairo;

import io.questdb.cairo.read.ScanReadMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.ComparisonFailure;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Stateless, deterministic controller for test query engine ({@code -Dquestdb.test.query.engine=legacy|batch|random})
 * and batch scan read mode ({@code -Dquestdb.test.batch.read.mode=mmap|io|direct_io|random}).
 * <p>
 * When a random mode is active, choices are derived purely by SplitMix64 mixing of
 * {@code (runSeed, testIdHash, querySeq)} using atomic sequence counters so concurrent query worker threads
 * never race on shared mutable RNG state. A single seed ({@code -Dquestdb.test.random.seed}) reproduces every
 * per-test and per-query decision.
 */
public final class TestExecutionMode {
    public static final String PROP_BATCH_READ_MODE = "questdb.test.batch.read.mode";
    public static final String PROP_QUERY_ENGINE = "questdb.test.query.engine";
    public static final String PROP_RANDOM_SEED = "questdb.test.random.seed";

    public static final EngineMode SUITE_ENGINE_MODE = parseEngineMode(System.getProperty(PROP_QUERY_ENGINE, "legacy"));
    public static final ReadMode SUITE_READ_MODE = parseReadMode(System.getProperty(PROP_BATCH_READ_MODE, "mmap"));
    public static final long SUITE_RUN_SEED = parseSeed(System.getProperty(PROP_RANDOM_SEED), generateDefaultSeed());

    private static final long ENGINE_QUERY_SALT = 0x13198A2E03707344L;
    private static final long ENGINE_TEST_SALT = 0x243F6A8885A308D3L;
    private static final long FNV_OFFSET_BASIS = 0xCBF29CE484222325L;
    private static final long FNV_PRIME = 0x100000001B3L;
    private static final long GOLDEN_GAMMA = 0x9E3779B97F4A7C15L;
    private static final Log LOG = LogFactory.getLog(TestExecutionMode.class);
    private static final QuietCloseable NOOP_CLOSEABLE = () -> {
    };
    private static final long READ_QUERY_SALT = 0x082EFA98EC4E6C89L;
    private static final long READ_TEST_SALT = 0xA4093822299F31D0L;
    private static final ScanReadMode[] SCAN_READ_MODES = {ScanReadMode.MMAP, ScanReadMode.IO, ScanReadMode.DIRECT_IO};
    private static final ModeConfig SUITE_CONFIG = new ModeConfig(SUITE_ENGINE_MODE, SUITE_READ_MODE, SUITE_RUN_SEED);
    private static final ThreadLocal<ThreadContext> THREAD_CONTEXT = new ThreadLocal<>();

    private static volatile TestScope activeTest = new TestScope(SUITE_CONFIG, 0L);

    private TestExecutionMode() {
    }

    /**
     * Appends {@code [seed=..., engine=..., readMode=...]} to {@code error} when any random mode is active.
     * Preserves {@link ComparisonFailure} type, expected/actual strings, stack trace, cause, and suppressed
     * exceptions without double-annotating.
     */
    public static AssertionError annotateFailure(AssertionError error) {
        if (!isAnyRandomActive()) {
            return error;
        }
        final String message = error.getMessage();
        if (message != null && message.contains("[seed=")) {
            return error;
        }
        final String context = formatContext();
        final AssertionError annotated;
        if (error instanceof ComparisonFailure comparisonFailure) {
            final String prefix = extractComparisonFailurePrefix(comparisonFailure);
            final String annotatedPrefix = prefix.isEmpty() ? context : prefix + ' ' + context;
            annotated = new ComparisonFailure(
                    annotatedPrefix,
                    comparisonFailure.getExpected(),
                    comparisonFailure.getActual()
            );
            if (error.getCause() != null) {
                annotated.initCause(error.getCause());
            }
        } else {
            annotated = new AssertionError((message != null ? message : "") + ' ' + context, error.getCause());
        }
        annotated.setStackTrace(error.getStackTrace());
        for (Throwable suppressed : error.getSuppressed()) {
            annotated.addSuppressed(suppressed);
        }
        return annotated;
    }

    /**
     * Marks the start of a query execution on the calling thread, recording {@code engine} and clearing
     * any prior query's thread-local read mode so legacy or pre-scan failures report {@code readMode=n/a}.
     */
    public static void beginQueryContext(QueryEngine engine) {
        final TestScope scope = activeTest;
        final ThreadContext ctx = threadContextFor(scope);
        ctx.lastEngine = engine;
        ctx.lastReadMode = null;
        ctx.isReadModeUnsetForCurrentQuery = true;
        scope.lastEngine = engine;
    }

    public static void beginTest(@Nullable String testId) {
        THREAD_CONTEXT.remove();
        final ModeConfig cfg = activeTest.config;
        activeTest = new TestScope(cfg, hashTestId(testId));
    }

    public static void clearThreadLocals() {
        THREAD_CONTEXT.remove();
    }

    /**
     * Draws the query engine for the next query in the active test. Callers must check
     * {@link #isEnginePinnedOrObserved()} before calling this when they want to respect test-level pins.
     */
    public static QueryEngine drawQueryEngine() {
        final TestScope scope = activeTest;
        final ModeConfig cfg = scope.config;
        final QueryEngine engine = switch (cfg.engineMode()) {
            case LEGACY -> QueryEngine.LEGACY;
            case BATCH -> QueryEngine.BATCH;
            case RANDOM -> selectQueryEngine(cfg.seed(), scope.testIdHash, scope.engineQuerySeq.getAndIncrement());
        };
        beginQueryContext(engine);
        return engine;
    }

    /**
     * Resolves the batch scan read mode for the next batch plan generation. When {@code random} read mode is active
     * and the test has neither frozen, pinned, nor observed the read mode, draws per query deterministically from
     * {@code {MMAP, IO, DIRECT_IO}}.
     */
    public static ScanReadMode drawQueryReadMode() {
        final TestScope scope = activeTest;
        final ModeConfig cfg = scope.config;
        final ScanReadMode mode = switch (cfg.readMode()) {
            case MMAP -> ScanReadMode.MMAP;
            case IO -> ScanReadMode.IO;
            case DIRECT_IO -> ScanReadMode.DIRECT_IO;
            case RANDOM -> {
                final ScanReadMode frozen = scope.frozenReadMode;
                if (frozen != null) {
                    yield frozen;
                }
                if (scope.isReadModePinned) {
                    yield scope.testReadMode;
                }
                final ScanReadMode observed = scope.observedReadMode.get();
                if (observed != null) {
                    yield observed;
                }
                yield selectQueryReadMode(cfg.seed(), scope.testIdHash, scope.readQuerySeq.getAndIncrement());
            }
        };
        recordActiveReadMode(mode);
        return mode;
    }

    public static void endTest() {
        THREAD_CONTEXT.remove();
        final ModeConfig cfg = activeTest.config;
        activeTest = new TestScope(cfg, 0L);
    }

    public static void enterPinnedEngineScope() {
        activeTest.pinnedEngineDepth.incrementAndGet();
    }

    public static void exitPinnedEngineScope() {
        activeTest.pinnedEngineDepth.decrementAndGet();
    }

    public static String formatContext() {
        final TestScope scope = activeTest;
        final ModeConfig cfg = scope.config;
        final ThreadContext ctx = getMatchingThreadContext(scope);
        QueryEngine engine = ctx != null ? ctx.lastEngine : null;
        if (engine == null) {
            engine = scope.lastEngine != null ? scope.lastEngine : resolveTestEngine(cfg, scope);
        }
        final String readModeName;
        if (engine == QueryEngine.LEGACY) {
            readModeName = "n/a";
        } else if (ctx != null && ctx.isReadModeUnsetForCurrentQuery) {
            readModeName = "n/a";
        } else {
            ScanReadMode readMode = ctx != null ? ctx.lastReadMode : null;
            if (readMode == null) {
                readMode = scope.lastReadMode != null ? scope.lastReadMode : resolveDefaultReadMode(cfg, scope);
            }
            readModeName = readMode.getName();
        }
        return "[seed=" + cfg.seed() + ", engine=" + engine.getName() + ", readMode=" + readModeName + ']';
    }

    /**
     * Freezes batch scan read mode to a single drawn mode for the duration of the returned scope.
     * Tests that compile multiple equivalent queries to compare their plans verbatim or binary-search
     * a memory limit across repeated compilations wrap those paired compilations in this scope.
     * Nested calls reuse the outer frozen mode without permanently pinning subsequent queries, and
     * closing the returned handle more than once is idempotent.
     */
    public static QuietCloseable freezeReadMode() {
        final TestScope scope = activeTest;
        final ModeConfig cfg = scope.config;
        if (cfg.readMode() != ReadMode.RANDOM) {
            return NOOP_CLOSEABLE;
        }
        synchronized (scope.freezeLock) {
            if (scope.freezeDepth == 0) {
                final ScanReadMode mode;
                if (scope.isReadModePinned) {
                    mode = scope.testReadMode;
                } else {
                    final ScanReadMode observed = scope.observedReadMode.get();
                    mode = observed != null
                            ? observed
                            : selectQueryReadMode(cfg.seed(), scope.testIdHash, scope.readQuerySeq.getAndIncrement());
                }
                scope.frozenReadMode = mode;
                recordActiveReadMode(mode);
            }
            scope.freezeDepth++;
        }
        return new ReadModeFreezeScope(scope);
    }

    /**
     * Returns the {@code cairo.sql.batch.read.mode} property value ({@code mmap} or {@code io}) written into
     * default test properties and {@code server.conf}. Under {@code direct_io} this is {@code io} (paired with
     * {@link #isBootstrapDirectIoEnabled()}); under {@code random} this is {@code mmap} while test configurations
     * override {@code resolveBatchReadMode()} to draw per query.
     */
    public static String getBootstrapBatchReadModeName() {
        return switch (activeTest.config.readMode()) {
            case MMAP, RANDOM -> "mmap";
            case IO, DIRECT_IO -> "io";
        };
    }

    public static EngineMode getEngineMode() {
        return activeTest.config.engineMode();
    }

    public static ReadMode getReadMode() {
        return activeTest.config.readMode();
    }

    public static long getRunSeed() {
        return activeTest.config.seed();
    }

    public static QueryEngine getTestQueryEngine() {
        final TestScope scope = activeTest;
        return resolveTestEngine(scope.config, scope);
    }

    public static long hashTestId(@Nullable CharSequence testId) {
        if (testId == null) {
            return 0L;
        }
        long h = FNV_OFFSET_BASIS;
        for (int i = 0, n = testId.length(); i < n; i++) {
            h ^= testId.charAt(i);
            h *= FNV_PRIME;
        }
        return mix64(h);
    }

    public static boolean isAnyRandomActive() {
        return activeTest.config.isAnyRandom();
    }

    public static boolean isBootstrapDirectIoEnabled() {
        return activeTest.config.readMode() == ReadMode.DIRECT_IO;
    }

    public static boolean isEnginePinnedOrObserved() {
        final TestScope scope = activeTest;
        return scope.isEngineObserved || scope.isEnginePinned || scope.pinnedEngineDepth.get() > 0;
    }

    public static boolean isFixedDirectIo() {
        return activeTest.config.readMode() == ReadMode.DIRECT_IO;
    }

    public static boolean isRandomEngine() {
        return activeTest.config.engineMode() == EngineMode.RANDOM;
    }

    public static boolean isRandomReadMode() {
        return activeTest.config.readMode() == ReadMode.RANDOM;
    }

    public static boolean isReadModeObserved() {
        return activeTest.observedReadMode.get() != null;
    }

    public static boolean isReadModePinned() {
        return activeTest.isReadModePinned;
    }

    /**
     * Whether {@code QueryAssertion} relaxes legacy-only factory declarations when running on {@link QueryEngine#BATCH}
     * without a per-query random draw: true under {@code batch} mode, or under {@code random} mode when the active
     * test's default drawn engine is {@link QueryEngine#BATCH}.
     */
    public static boolean isSuiteBatchRelaxed() {
        final TestScope scope = activeTest;
        return switch (scope.config.engineMode()) {
            case LEGACY -> false;
            case BATCH -> true;
            case RANDOM -> scope.testEngine == QueryEngine.BATCH;
        };
    }

    public static void markEngineObserved() {
        final TestScope scope = activeTest;
        if (scope.config.engineMode() == EngineMode.RANDOM) {
            scope.isEngineObserved = true;
        }
    }

    /**
     * Returns the read mode visible through {@code getBatchReadMode()} / {@code isBatchReadDirectIoEnabled()}.
     * Under {@code random} read mode, observing the configuration pins the active test's subsequent
     * {@link #drawQueryReadMode()} calls to a single consistent mode: the currently frozen mode if inside
     * {@link #freezeReadMode()}, the test's pinned mode if pinned, otherwise the mode already drawn for a prior
     * query in this test (if any), or the test's deterministic default read mode.
     */
    public static ScanReadMode observeTestReadMode() {
        final TestScope scope = activeTest;
        return switch (scope.config.readMode()) {
            case MMAP -> ScanReadMode.MMAP;
            case IO -> ScanReadMode.IO;
            case DIRECT_IO -> ScanReadMode.DIRECT_IO;
            case RANDOM -> {
                final ScanReadMode frozen = scope.frozenReadMode;
                if (frozen != null) {
                    yield frozen;
                }
                if (scope.isReadModePinned) {
                    yield scope.testReadMode;
                }
                ScanReadMode observed = scope.observedReadMode.get();
                if (observed == null) {
                    final ThreadContext ctx = getMatchingThreadContext(scope);
                    ScanReadMode candidate = ctx != null ? ctx.lastReadMode : null;
                    if (candidate == null) {
                        candidate = scope.lastReadMode;
                    }
                    if (candidate == null) {
                        candidate = scope.testReadMode;
                    }
                    if (scope.observedReadMode.compareAndSet(null, candidate)) {
                        observed = candidate;
                    } else {
                        observed = scope.observedReadMode.get();
                    }
                }
                yield observed;
            }
        };
    }

    public static EngineMode parseEngineMode(@Nullable String value) {
        if (value != null) {
            for (EngineMode mode : EngineMode.VALUES) {
                if (Chars.equalsLowerCaseAscii(value, mode.name)) {
                    return mode;
                }
            }
        }
        throw new IllegalArgumentException(
                PROP_QUERY_ENGINE + " must name a query engine (legacy, batch, or random), was: " + value
        );
    }

    public static ReadMode parseReadMode(@Nullable String value) {
        if (value != null) {
            for (ReadMode mode : ReadMode.VALUES) {
                if (Chars.equalsLowerCaseAscii(value, mode.name)) {
                    return mode;
                }
            }
        }
        throw new IllegalArgumentException(
                PROP_BATCH_READ_MODE + " must name a batch read mode (mmap, io, direct_io, or random), was: " + value
        );
    }

    public static long parseSeed(@Nullable String value, long fallback) {
        if (value == null || value.isEmpty()) {
            return fallback;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(PROP_RANDOM_SEED + " must be a 64-bit integer, was: " + value, e);
        }
    }

    public static void pinEngine() {
        final TestScope scope = activeTest;
        if (scope.config.engineMode() == EngineMode.RANDOM) {
            scope.isEnginePinned = true;
        }
    }

    public static void pinReadMode() {
        final TestScope scope = activeTest;
        if (scope.config.readMode() == ReadMode.RANDOM) {
            scope.isReadModePinned = true;
        }
    }

    public static void recordActiveEngine(QueryEngine engine) {
        final TestScope scope = activeTest;
        final ThreadContext ctx = threadContextFor(scope);
        ctx.lastEngine = engine;
        scope.lastEngine = engine;
    }

    public static void recordActiveReadMode(ScanReadMode mode) {
        final TestScope scope = activeTest;
        final ThreadContext ctx = threadContextFor(scope);
        ctx.lastReadMode = mode;
        ctx.isReadModeUnsetForCurrentQuery = false;
        scope.lastReadMode = mode;
    }

    public static QueryEngine selectQueryEngine(long seed, long testIdHash, long querySeq) {
        final long h = mix64(seed ^ mix64(testIdHash + ENGINE_QUERY_SALT) ^ mix64(querySeq * GOLDEN_GAMMA));
        return (h & 1L) == 0L ? QueryEngine.LEGACY : QueryEngine.BATCH;
    }

    public static ScanReadMode selectQueryReadMode(long seed, long testIdHash, long querySeq) {
        final long h = mix64(seed ^ mix64(testIdHash + READ_QUERY_SALT) ^ mix64(querySeq * GOLDEN_GAMMA));
        return SCAN_READ_MODES[(int) Long.remainderUnsigned(h, SCAN_READ_MODES.length)];
    }

    public static QueryEngine selectTestEngine(long seed, long testIdHash) {
        final long h = mix64(seed ^ mix64(testIdHash + ENGINE_TEST_SALT));
        return (h & 1L) == 0L ? QueryEngine.LEGACY : QueryEngine.BATCH;
    }

    public static ScanReadMode selectTestReadMode(long seed, long testIdHash) {
        final long h = mix64(seed ^ mix64(testIdHash + READ_TEST_SALT));
        return SCAN_READ_MODES[(int) Long.remainderUnsigned(h, SCAN_READ_MODES.length)];
    }

    /**
     * Scoped test hook that activates specific engine/read modes and seed for unit testing without reflection
     * or JVM restarts. Restores the prior test scope (and its embedded mode config) atomically on
     * {@link OverrideScope#close()}.
     */
    public static OverrideScope withModeForTesting(
            @NotNull EngineMode engineMode,
            @NotNull ReadMode readMode,
            long seed,
            @Nullable String testId
    ) {
        final TestScope prevTest = activeTest;
        final ThreadContext prevCtx = THREAD_CONTEXT.get();
        final ThreadContextSnapshot prevSnapshot = prevCtx != null ? prevCtx.snapshot() : null;
        final ModeConfig nextConfig = new ModeConfig(engineMode, readMode, seed);
        THREAD_CONTEXT.remove();
        activeTest = new TestScope(nextConfig, hashTestId(testId));
        return new OverrideScope(prevTest, prevSnapshot);
    }

    private static String extractComparisonFailurePrefix(ComparisonFailure error) {
        final String full = error.getMessage();
        if (full == null) {
            return "";
        }
        final String bare = new ComparisonFailure("", error.getExpected(), error.getActual()).getMessage();
        if (bare != null && full.endsWith(bare)) {
            final int prefixLen = full.length() - bare.length();
            if (prefixLen > 0 && full.charAt(prefixLen - 1) == ' ') {
                return full.substring(0, prefixLen - 1);
            }
            return full.substring(0, prefixLen);
        }
        return full;
    }

    private static long generateDefaultSeed() {
        return mix64(System.nanoTime() ^ (System.currentTimeMillis() * GOLDEN_GAMMA));
    }

    private static @Nullable ThreadContext getMatchingThreadContext(TestScope scope) {
        final ThreadContext ctx = THREAD_CONTEXT.get();
        return ctx != null && ctx.scope == scope ? ctx : null;
    }

    private static long mix64(long z) {
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    private static ScanReadMode resolveDefaultReadMode(ModeConfig cfg, TestScope scope) {
        return switch (cfg.readMode()) {
            case MMAP -> ScanReadMode.MMAP;
            case IO -> ScanReadMode.IO;
            case DIRECT_IO -> ScanReadMode.DIRECT_IO;
            case RANDOM -> scope.testReadMode;
        };
    }

    private static QueryEngine resolveTestEngine(ModeConfig cfg, TestScope scope) {
        return switch (cfg.engineMode()) {
            case LEGACY -> QueryEngine.LEGACY;
            case BATCH -> QueryEngine.BATCH;
            case RANDOM -> scope.testEngine;
        };
    }

    private static ThreadContext threadContextFor(TestScope scope) {
        ThreadContext ctx = THREAD_CONTEXT.get();
        if (ctx == null) {
            ctx = new ThreadContext(scope);
            THREAD_CONTEXT.set(ctx);
        } else if (ctx.scope != scope) {
            ctx.reset(scope);
        }
        return ctx;
    }

    public enum EngineMode {
        LEGACY("legacy"),
        BATCH("batch"),
        RANDOM("random");

        private static final EngineMode[] VALUES = values();
        private final String name;

        EngineMode(String name) {
            this.name = name;
        }

        public String getName() {
            return name;
        }
    }

    public static final class OverrideScope implements QuietCloseable {
        private final @Nullable ThreadContextSnapshot prevSnapshot;
        private final TestScope prevTest;

        private OverrideScope(TestScope prevTest, @Nullable ThreadContextSnapshot prevSnapshot) {
            this.prevTest = prevTest;
            this.prevSnapshot = prevSnapshot;
        }

        @Override
        public void close() {
            activeTest = prevTest;
            if (prevSnapshot != null) {
                THREAD_CONTEXT.set(prevSnapshot.restore());
            } else {
                THREAD_CONTEXT.remove();
            }
        }
    }

    public enum ReadMode {
        MMAP("mmap"),
        IO("io"),
        DIRECT_IO("direct_io"),
        RANDOM("random");

        private static final ReadMode[] VALUES = values();
        private final String name;

        ReadMode(String name) {
            this.name = name;
        }

        public String getName() {
            return name;
        }
    }

    private record ModeConfig(EngineMode engineMode, ReadMode readMode, long seed) {
        private boolean isAnyRandom() {
            return engineMode == EngineMode.RANDOM || readMode == ReadMode.RANDOM;
        }
    }

    private static final class ReadModeFreezeScope implements QuietCloseable {
        private final TestScope scope;
        private boolean isClosed;

        private ReadModeFreezeScope(TestScope scope) {
            this.scope = scope;
        }

        @Override
        public void close() {
            synchronized (scope.freezeLock) {
                if (isClosed) {
                    return;
                }
                isClosed = true;
                if (--scope.freezeDepth == 0) {
                    scope.frozenReadMode = null;
                }
            }
        }
    }

    private static final class TestScope {
        private final ModeConfig config;
        private final AtomicLong engineQuerySeq = new AtomicLong();
        private final Object freezeLock = new Object();
        private final AtomicReference<ScanReadMode> observedReadMode = new AtomicReference<>();
        private final AtomicInteger pinnedEngineDepth = new AtomicInteger();
        private final AtomicLong readQuerySeq = new AtomicLong();
        private final QueryEngine testEngine;
        private final long testIdHash;
        private final ScanReadMode testReadMode;
        private int freezeDepth;
        private volatile @Nullable ScanReadMode frozenReadMode;
        private volatile boolean isEngineObserved;
        private volatile boolean isEnginePinned;
        private volatile boolean isReadModePinned;
        private volatile @Nullable QueryEngine lastEngine;
        private volatile @Nullable ScanReadMode lastReadMode;

        private TestScope(ModeConfig config, long testIdHash) {
            this.config = config;
            this.testIdHash = testIdHash;
            this.testEngine = config.engineMode() == EngineMode.RANDOM
                    ? selectTestEngine(config.seed(), testIdHash)
                    : (config.engineMode() == EngineMode.BATCH ? QueryEngine.BATCH : QueryEngine.LEGACY);
            this.testReadMode = config.readMode() == ReadMode.RANDOM
                    ? selectTestReadMode(config.seed(), testIdHash)
                    : switch (config.readMode()) {
                case MMAP -> ScanReadMode.MMAP;
                case IO -> ScanReadMode.IO;
                case DIRECT_IO -> ScanReadMode.DIRECT_IO;
                case RANDOM -> throw new AssertionError("unreachable");
            };
        }
    }

    private static final class ThreadContext {
        private boolean isReadModeUnsetForCurrentQuery;
        private @Nullable QueryEngine lastEngine;
        private @Nullable ScanReadMode lastReadMode;
        private TestScope scope;

        private ThreadContext(TestScope scope) {
            this.scope = scope;
        }

        private void reset(TestScope nextScope) {
            this.scope = nextScope;
            this.lastEngine = null;
            this.lastReadMode = null;
            this.isReadModeUnsetForCurrentQuery = false;
        }

        private ThreadContextSnapshot snapshot() {
            return new ThreadContextSnapshot(scope, lastEngine, lastReadMode, isReadModeUnsetForCurrentQuery);
        }
    }

    private record ThreadContextSnapshot(
            TestScope scope,
            @Nullable QueryEngine lastEngine,
            @Nullable ScanReadMode lastReadMode,
            boolean isReadModeUnsetForCurrentQuery
    ) {
        private ThreadContext restore() {
            final ThreadContext ctx = new ThreadContext(scope);
            ctx.lastEngine = lastEngine;
            ctx.lastReadMode = lastReadMode;
            ctx.isReadModeUnsetForCurrentQuery = isReadModeUnsetForCurrentQuery;
            return ctx;
        }
    }

    static {
        if (SUITE_CONFIG.isAnyRandom()) {
            LOG.advisory().$("test random execution mode [seed=").$(SUITE_RUN_SEED)
                    .$(", engine=").$(SUITE_ENGINE_MODE.getName())
                    .$(", readMode=").$(SUITE_READ_MODE.getName())
                    .$(", reproduce=-D").$(PROP_QUERY_ENGINE).$('=').$(SUITE_ENGINE_MODE.getName())
                    .$(" -D").$(PROP_BATCH_READ_MODE).$('=').$(SUITE_READ_MODE.getName())
                    .$(" -D").$(PROP_RANDOM_SEED).$('=').$(SUITE_RUN_SEED)
                    .I$();
        }
    }
}

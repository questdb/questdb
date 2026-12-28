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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.plan.RuntimeFilterSpec;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.batch.kernel.NativeJoins;
import io.questdb.griffin.batch.kernel.NativeRuntimeFilters;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.str.CharSink;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-execution dynamic runtime filter shared between one hash join build producer and its scan/operator consumers.
 * <p>
 * Lifecycle within one execution:
 * <ol>
 *   <li>{@link #open(JoinSpec, MemoryTracker)} resets state to {@link NativeRuntimeFilters#STATE_UNBUILT} and ensures a native
 *       handle exists (reusing pooled native memory via {@link ExecutionMemory.Kept}).</li>
 *   <li>{@link #attachToJoin(long, MemoryTracker)} registers the native handle on the Rust {@code EitherBuild}
 *       (must run on every open because {@code Build::renew} clears attached runtime filters).</li>
 *   <li>{@link #refreshAfterBuild(boolean)} / {@link #markEmpty()} / {@link #markBypassed(BypassReason)} caches native stats,
 *       min/max bounds, and small exact values, then publishes the terminal state with a single volatile store.</li>
 *   <li>Probe drivers read cached metadata and probe the immutable native handle lock-free.</li>
 *   <li>{@link #release(Throwable)} resets state and destroys native memory on failure or when unpooled.</li>
 * </ol>
 */
public final class RuntimeFilter implements ExecutionMemory.Kept, QuietCloseable {
    private static final long MAX_BLOOM_KEYS = 8_000_000L;
    private static final int SCRATCH_MIN_BYTES = 256;

    private final IntList actualBuildKeyTypes = new IntList();
    private final @Nullable ExecutionMemory memory;
    private final byte[] maxPrefix = new byte[NativeRuntimeFilters.MAX_TEXT_PREFIX];
    private final byte[] minPrefix = new byte[NativeRuntimeFilters.MAX_TEXT_PREFIX];
    private final KeptBlock scratch;
    private final RuntimeFilterSpec spec;

    // Cached snapshot written by the build producer BEFORE publishing `state`.
    private long bitsetBytes;
    private long bloomBytes;
    private long buildRows;
    private volatile BypassReason bypassReason = BypassReason.NONE;
    private long distinctKeys;
    private long exactDataAddr;
    private long exactOffsetsAddr;
    private int exactValueCount;
    private int exactValueWidth;
    private boolean hasMinMax;
    private boolean hasNonNull;
    private boolean hasNull;
    private BypassReason lastBypassReason = BypassReason.NONE;
    private int lastTerminalState = NativeRuntimeFilters.STATE_UNBUILT;
    private int maxPrefixLen;
    private long maxWord0;
    private long maxWord1;
    private long maxWord2;
    private long maxWord3;
    private int minMaxFlags;
    private int minMaxKind;
    private int minPrefixLen;
    private long minWord0;
    private long minWord1;
    private long minWord2;
    private long minWord3;
    private long nativeHandle;
    private long scratchAddr;
    private volatile int state = NativeRuntimeFilters.STATE_UNBUILT;

    public RuntimeFilter(RuntimeFilterSpec spec, @Nullable ExecutionMemory memory) {
        this.spec = spec;
        this.memory = memory;
        this.scratch = new KeptBlock(memory);
    }

    public static boolean contains(ObjList<RuntimeFilter> list, RuntimeFilter target) {
        for (int i = 0, n = list.size(); i < n; i++) {
            if (list.getQuick(i) == target) {
                return true;
            }
        }
        return false;
    }

    /**
     * Attaches this runtime filter to a native Rust {@code EitherBuild} handle before rows are pushed.
     */
    synchronized void attachToJoin(long joinBuildAddress, @Nullable MemoryTracker tracker) {
        if (nativeHandle == 0 || state != NativeRuntimeFilters.STATE_UNBUILT) {
            return;
        }
        final int keyCount = spec.getKeyCount();
        try {
            final long addr = ensureScratch(keyCount * Integer.BYTES, tracker);
            for (int i = 0; i < keyCount; i++) {
                Unsafe.putInt(addr + (long) i * Integer.BYTES, spec.getJoinKeyIndex(i));
            }
            NativeRuntimeFilters.attachToJoin(joinBuildAddress, nativeHandle, addr, keyCount);
        } catch (CairoException e) {
            if (e.isOutOfMemory()) {
                destroy();
                scratch.destroy();
                scratchAddr = 0;
                markBypassed(BypassReason.OOM);
                return;
            }
            throw e;
        }
    }

    @Override
    public void close() {
        destroy();
        scratch.destroy();
        scratchAddr = 0;
    }

    @Override
    public void destroy() {
        if (nativeHandle != 0) {
            NativeRuntimeFilters.free(nativeHandle);
            nativeHandle = 0;
            if (memory != null) {
                memory.remove(this);
            }
        }
    }

    public void formatBuildStats(CharSink<?> sink) {
        final int currentState = state != NativeRuntimeFilters.STATE_UNBUILT ? state : lastTerminalState;
        final BypassReason effectiveBypassReason = bypassReason != BypassReason.NONE ? bypassReason : lastBypassReason;
        sink.put(spec.getLabel()).put(": ");
        switch (currentState) {
            case NativeRuntimeFilters.STATE_EMPTY -> sink.put("empty");
            case NativeRuntimeFilters.STATE_BYPASSED -> {
                sink.put("bypassed");
                if (effectiveBypassReason != BypassReason.NONE) {
                    sink.put(": ").put(effectiveBypassReason.text);
                }
            }
            case NativeRuntimeFilters.STATE_READY, NativeRuntimeFilters.STATE_MINMAX_ONLY -> {
                sink.put(distinctKeys).put(distinctKeys == 1 ? " key (" : " keys (");
                if (bitsetBytes > 0) {
                    sink.put("exact bitset ").put(formatKiB(bitsetBytes));
                } else if (bloomBytes > 0) {
                    sink.put("bloom ").put(formatKiB(bloomBytes));
                } else {
                    sink.put("min/max only");
                }
                if (hasMinMax && !spec.isComposite()) {
                    appendMinMaxSummary(sink);
                }
                if (hasNull) {
                    sink.put(", nulls");
                }
                sink.put(')');
            }
            default -> sink.put("unbuilt");
        }
    }

    public int getActualBuildKeyType0() {
        return actualBuildKeyTypes.size() > 0 ? actualBuildKeyTypes.getQuick(0) : spec.getBuildKeyType(0);
    }

    public long getExactDataAddr() {
        return exactDataAddr;
    }

    public long getExactOffsetsAddr() {
        return exactOffsetsAddr;
    }

    public int getExactValueCount() {
        return exactValueCount;
    }

    public int getExactValueWidth() {
        return exactValueWidth;
    }

    public byte[] getMaxPrefix() {
        return maxPrefix;
    }

    public int getMaxPrefixLen() {
        return maxPrefixLen;
    }

    public long getMaxWord0() {
        return maxWord0;
    }

    public long getMaxWord1() {
        return maxWord1;
    }

    public long getMaxWord2() {
        return maxWord2;
    }

    public long getMaxWord3() {
        return maxWord3;
    }

    @Override
    public int getMemoryTag() {
        return MemoryTag.NATIVE_JOIN_MAP;
    }

    public int getMinMaxFlags() {
        return minMaxFlags;
    }

    public int getMinMaxKind() {
        return minMaxKind;
    }

    public byte[] getMinPrefix() {
        return minPrefix;
    }

    public int getMinPrefixLen() {
        return minPrefixLen;
    }

    public long getMinWord0() {
        return minWord0;
    }

    public long getMinWord1() {
        return minWord1;
    }

    public long getMinWord2() {
        return minWord2;
    }

    public long getMinWord3() {
        return minWord3;
    }

    public long getNativeHandle() {
        return nativeHandle;
    }

    RuntimeFilterSpec getSpec() {
        return spec;
    }

    public int getState() {
        return state;
    }

    public boolean hasMinMax() {
        return hasMinMax;
    }

    public boolean hasNonNull() {
        return hasNonNull;
    }

    public boolean hasNull() {
        return hasNull;
    }

    public boolean isActive() {
        final int s = state;
        return s == NativeRuntimeFilters.STATE_READY || s == NativeRuntimeFilters.STATE_MINMAX_ONLY;
    }

    public boolean isEmpty() {
        return state == NativeRuntimeFilters.STATE_EMPTY;
    }

    public boolean isUnbuilt() {
        return state == NativeRuntimeFilters.STATE_UNBUILT;
    }

    /**
     * Transitions an unbuilt runtime filter to {@link NativeRuntimeFilters#STATE_BYPASSED} to break a scheduler
     * dependency cycle. Returns {@code true} if this call transitioned the filter from unbuilt to bypassed.
     */
    public synchronized boolean bypassForCycle() {
        return markBypassedIfUnbuilt(BypassReason.CYCLE);
    }

    /**
     * Passes probe-side row bound and build-side cost hints to the native runtime filter before {@code JoinBuild}
     * executes {@code Step::RuntimeFilters}.
     */
    synchronized void setBuildHints(long probeRowBound, int flags) {
        if (nativeHandle != 0 && state == NativeRuntimeFilters.STATE_UNBUILT) {
            NativeRuntimeFilters.setBuildHints(nativeHandle, probeRowBound, flags);
        }
    }

    /**
     * Marks this runtime filter as pass-all with the given reason and publishes the state.
     */
    synchronized void markBypassed(BypassReason reason) {
        clearCachedSnapshot();
        bypassReason = reason;
        lastBypassReason = reason;
        lastTerminalState = NativeRuntimeFilters.STATE_BYPASSED;
        if (nativeHandle != 0) {
            NativeRuntimeFilters.setBypassed(nativeHandle);
        }
        state = NativeRuntimeFilters.STATE_BYPASSED;
    }

    /**
     * Marks this runtime filter as bypassed with {@code reason} only if it is still unbuilt. Returns {@code true} when
     * this call performed the transition, preventing a concurrent or later caller from overwriting a published
     * {@link NativeRuntimeFilters#STATE_READY} or {@link BypassReason#CYCLE} filter.
     */
    synchronized boolean markBypassedIfUnbuilt(BypassReason reason) {
        if (state != NativeRuntimeFilters.STATE_UNBUILT) {
            return false;
        }
        markBypassed(reason);
        return true;
    }

    /**
     * Marks this runtime filter as empty (0 build rows) and publishes the state if it is still unbuilt.
     */
    synchronized void markEmpty() {
        if (state != NativeRuntimeFilters.STATE_UNBUILT) {
            return;
        }
        clearCachedSnapshot();
        bypassReason = BypassReason.NONE;
        lastBypassReason = BypassReason.NONE;
        lastTerminalState = NativeRuntimeFilters.STATE_EMPTY;
        if (nativeHandle != 0 && NativeRuntimeFilters.state(nativeHandle) == NativeRuntimeFilters.STATE_UNBUILT) {
            NativeRuntimeFilters.setEmpty(nativeHandle);
        }
        state = NativeRuntimeFilters.STATE_EMPTY;
    }

    /**
     * Opens this runtime filter for a new execution against {@code joinSpec}. On OOM while allocating native state,
     * degrades gracefully to {@link NativeRuntimeFilters#STATE_BYPASSED} instead of failing the query.
     */
    synchronized boolean open(JoinSpec joinSpec, @Nullable MemoryTracker tracker) {
        clearCachedSnapshot();
        bypassReason = BypassReason.NONE;
        lastBypassReason = BypassReason.NONE;
        lastTerminalState = NativeRuntimeFilters.STATE_UNBUILT;
        state = NativeRuntimeFilters.STATE_UNBUILT;
        if (joinSpec.getExtension() != NativeJoins.EXTENSION_BY_KEYS) {
            markBypassed(BypassReason.UNAVAILABLE);
            return false;
        }
        final int keyCount = spec.getKeyCount();
        boolean isKeyTypesChanged = actualBuildKeyTypes.size() != keyCount;
        if (!isKeyTypesChanged) {
            for (int i = 0; i < keyCount; i++) {
                if (actualBuildKeyTypes.getQuick(i) != joinSpec.getKeyType(spec.getJoinKeyIndex(i))) {
                    isKeyTypesChanged = true;
                    break;
                }
            }
        }
        if (nativeHandle != 0 && isKeyTypesChanged) {
            destroy();
        }
        actualBuildKeyTypes.clear();
        for (int i = 0; i < keyCount; i++) {
            actualBuildKeyTypes.add(joinSpec.getKeyType(spec.getJoinKeyIndex(i)));
        }
        final int neededScratch = Math.max(SCRATCH_MIN_BYTES, keyCount * NativeRuntimeFilters.KEY_DESC_SIZE);
        try {
            scratchAddr = scratch.get(neededScratch, tracker);
            if (nativeHandle == 0) {
                for (int i = 0; i < keyCount; i++) {
                    final long entry = scratchAddr + (long) i * NativeRuntimeFilters.KEY_DESC_SIZE;
                    final int nativeType = joinSpec.getKeyType(spec.getJoinKeyIndex(i));
                    Unsafe.putInt(entry + NativeRuntimeFilters.KEY_DESC_TYPE_OFFSET, nativeType);
                    Unsafe.putInt(entry + NativeRuntimeFilters.KEY_DESC_IS_NULL_EQUAL_OFFSET, spec.isNullEqual(i) ? 1 : 0);
                }
                nativeHandle = NativeRuntimeFilters.create(
                        scratchAddr,
                        keyCount,
                        ExecutionMemory.allocator(memory, MemoryTag.NATIVE_JOIN_MAP, tracker)
                );
                if (memory != null) {
                    memory.add(this);
                }
            } else if (NativeRuntimeFilters.state(nativeHandle) != NativeRuntimeFilters.STATE_UNBUILT) {
                NativeRuntimeFilters.renew(nativeHandle, 0);
            }
            return true;
        } catch (CairoException e) {
            if (e.isOutOfMemory()) {
                destroy();
                scratch.destroy();
                scratchAddr = 0;
                markBypassed(BypassReason.OOM);
                return false;
            }
            throw e;
        }
    }

    /**
     * Reads finalized stats, min/max bounds, and exact values from the native handle after {@code EitherBuild}
     * completes, then publishes the terminal state via a volatile write.
     */
    synchronized void refreshAfterBuild(boolean hasZeroBuildRows) {
        if (state != NativeRuntimeFilters.STATE_UNBUILT) {
            return;
        }
        if (nativeHandle == 0 || scratchAddr == 0) {
            markBypassed(BypassReason.OOM);
            return;
        }
        NativeRuntimeFilters.stats(nativeHandle, scratchAddr);
        final int nativeState = Unsafe.getInt(scratchAddr + NativeRuntimeFilters.STATS_STATE_OFFSET);
        if (nativeState == NativeRuntimeFilters.STATE_UNBUILT) {
            if (hasZeroBuildRows) {
                markEmpty();
            } else {
                markBypassed(BypassReason.UNAVAILABLE);
            }
            return;
        }
        hasNull = Unsafe.getInt(scratchAddr + NativeRuntimeFilters.STATS_HAS_NULL_OFFSET) != 0;
        hasMinMax = Unsafe.getInt(scratchAddr + NativeRuntimeFilters.STATS_HAS_MINMAX_OFFSET) != 0;
        hasNonNull = Unsafe.getInt(scratchAddr + NativeRuntimeFilters.STATS_HAS_NON_NULL_OFFSET) != 0;
        exactValueCount = Unsafe.getInt(scratchAddr + NativeRuntimeFilters.STATS_EXACT_VALUE_COUNT_OFFSET);
        buildRows = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.STATS_BUILD_ROWS_OFFSET);
        distinctKeys = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.STATS_DISTINCT_KEYS_OFFSET);
        bloomBytes = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.STATS_BLOOM_BYTES_OFFSET);
        bitsetBytes = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.STATS_BITSET_BYTES_OFFSET);

        if (nativeState == NativeRuntimeFilters.STATE_BYPASSED) {
            final int nativeReason = Unsafe.getInt(scratchAddr + NativeRuntimeFilters.STATS_BYPASS_REASON_OFFSET);
            if (nativeReason == NativeRuntimeFilters.BYPASS_REASON_COST) {
                bypassReason = BypassReason.COST;
            } else if (nativeReason == NativeRuntimeFilters.BYPASS_REASON_CARDINALITY
                    || buildRows > MAX_BLOOM_KEYS || distinctKeys > MAX_BLOOM_KEYS) {
                bypassReason = BypassReason.CARDINALITY;
            } else {
                bypassReason = BypassReason.OOM;
            }
            hasMinMax = false;
            hasNonNull = false;
            exactValueCount = 0;
        } else {
            bypassReason = BypassReason.NONE;
            if (hasMinMax && NativeRuntimeFilters.minmax(nativeHandle, scratchAddr)) {
                minMaxKind = Unsafe.getInt(scratchAddr + NativeRuntimeFilters.MINMAX_KIND_OFFSET);
                minMaxFlags = Unsafe.getInt(scratchAddr + NativeRuntimeFilters.MINMAX_FLAGS_OFFSET);
                minPrefixLen = Unsafe.getInt(scratchAddr + NativeRuntimeFilters.MINMAX_MIN_LEN_OFFSET);
                maxPrefixLen = Unsafe.getInt(scratchAddr + NativeRuntimeFilters.MINMAX_MAX_LEN_OFFSET);
                minWord0 = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.MINMAX_MIN_WORDS_OFFSET);
                minWord1 = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.MINMAX_MIN_WORDS_OFFSET + Long.BYTES);
                minWord2 = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.MINMAX_MIN_WORDS_OFFSET + 2L * Long.BYTES);
                minWord3 = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.MINMAX_MIN_WORDS_OFFSET + 3L * Long.BYTES);
                maxWord0 = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.MINMAX_MAX_WORDS_OFFSET);
                maxWord1 = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.MINMAX_MAX_WORDS_OFFSET + Long.BYTES);
                maxWord2 = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.MINMAX_MAX_WORDS_OFFSET + 2L * Long.BYTES);
                maxWord3 = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.MINMAX_MAX_WORDS_OFFSET + 3L * Long.BYTES);
                if (minMaxKind == NativeRuntimeFilters.MINMAX_KIND_TEXT_PREFIX) {
                    for (int i = 0; i < minPrefixLen; i++) {
                        minPrefix[i] = Unsafe.getByte(scratchAddr + NativeRuntimeFilters.MINMAX_MIN_PREFIX_OFFSET + i);
                    }
                    for (int i = 0; i < maxPrefixLen; i++) {
                        maxPrefix[i] = Unsafe.getByte(scratchAddr + NativeRuntimeFilters.MINMAX_MAX_PREFIX_OFFSET + i);
                    }
                }
            } else {
                hasMinMax = false;
                minMaxKind = NativeRuntimeFilters.MINMAX_KIND_NONE;
            }
            if (exactValueCount > 0) {
                final int count = NativeRuntimeFilters.exactValues(nativeHandle, scratchAddr);
                exactValueCount = count;
                if (count > 0) {
                    exactValueWidth = Unsafe.getInt(scratchAddr + NativeRuntimeFilters.EXACT_VALUE_WIDTH_OFFSET);
                    exactDataAddr = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.EXACT_DATA_OFFSET);
                    exactOffsetsAddr = Unsafe.getLong(scratchAddr + NativeRuntimeFilters.EXACT_OFFSETS_OFFSET);
                }
            }
        }
        // Volatile publish establishes happens-before for all cached snapshot fields above.
        lastBypassReason = bypassReason;
        lastTerminalState = nativeState;
        state = nativeState;
    }

    synchronized @Nullable Throwable release(@Nullable Throwable failure) {
        // Clear native memory pointers immediately while preserving Java-side read-only snapshot fields
        // so EXPLAIN ANALYZE can still format build stats after execution.close().
        exactValueCount = 0;
        exactValueWidth = 0;
        exactDataAddr = 0;
        exactOffsetsAddr = 0;
        bypassReason = BypassReason.NONE;
        state = NativeRuntimeFilters.STATE_UNBUILT;
        scratchAddr = 0;
        if (memory == null || failure != null) {
            destroy();
            scratch.destroy();
        } else {
            scratch.release();
        }
        return failure;
    }

    @Override
    public void renew() {
        if (nativeHandle != 0) {
            NativeRuntimeFilters.renew(nativeHandle, memory != null ? memory.getExcessBytes() : 0);
        }
    }

    private void appendMinMaxSummary(CharSink<?> sink) {
        final int buildType = getActualBuildKeyType0();
        switch (minMaxKind) {
            case NativeRuntimeFilters.MINMAX_KIND_SIGNED64 -> {
                sink.put(", min=");
                appendSigned64(sink, buildType, minWord0);
                sink.put(", max=");
                appendSigned64(sink, buildType, maxWord0);
            }
            case NativeRuntimeFilters.MINMAX_KIND_UNSIGNED32 -> {
                sink.put(", min=");
                appendUnsigned32(sink, buildType, (int) minWord0);
                sink.put(", max=");
                appendUnsigned32(sink, buildType, (int) maxWord0);
            }
            case NativeRuntimeFilters.MINMAX_KIND_FLOAT64 -> {
                if ((minMaxFlags & NativeRuntimeFilters.FLOAT_FLAG_HAS_FINITE) != 0) {
                    sink.put(", min=").put(Double.longBitsToDouble(minWord0));
                    sink.put(", max=").put(Double.longBitsToDouble(maxWord0));
                }
            }
            case NativeRuntimeFilters.MINMAX_KIND_TEXT_PREFIX -> {
                sink.put(", min='");
                appendPrefix(sink, minPrefix, minPrefixLen, (minMaxFlags & NativeRuntimeFilters.TEXT_FLAG_MIN_TRUNCATED) != 0);
                sink.put("', max='");
                appendPrefix(sink, maxPrefix, maxPrefixLen, (minMaxFlags & NativeRuntimeFilters.TEXT_FLAG_MAX_TRUNCATED) != 0);
                sink.put('\'');
            }
            default -> {
            }
        }
    }

    private static void appendPrefix(CharSink<?> sink, byte[] bytes, int len, boolean isTruncated) {
        final int limit = Math.min(len, 24);
        for (int i = 0; i < limit; i++) {
            final int b = bytes[i] & 0xFF;
            if (b >= 32 && b < 127 && b != '\'') {
                sink.put((char) b);
            } else {
                sink.put('.');
            }
        }
        if (isTruncated || len > limit) {
            sink.put("...");
        }
    }

    private static void appendSigned64(CharSink<?> sink, int type, long value) {
        if (ColumnType.isTimestamp(type)) {
            ColumnType.getTimestampDriver(type).append(sink, value);
        } else if (type == ColumnType.DATE) {
            DateFormatUtils.appendDateTime(sink, value);
        } else {
            sink.put(value);
        }
    }

    private static void appendUnsigned32(CharSink<?> sink, int type, int value) {
        if (type == ColumnType.IPv4) {
            Numbers.intToIPv4Sink(sink, value);
        } else {
            sink.put(value & 0xFFFF_FFFFL);
        }
    }

    private void clearCachedSnapshot() {
        hasNull = false;
        hasNonNull = false;
        hasMinMax = false;
        exactValueCount = 0;
        exactValueWidth = 0;
        exactDataAddr = 0;
        exactOffsetsAddr = 0;
        buildRows = 0;
        distinctKeys = 0;
        bloomBytes = 0;
        bitsetBytes = 0;
        minMaxKind = NativeRuntimeFilters.MINMAX_KIND_NONE;
        minMaxFlags = 0;
        minPrefixLen = 0;
        maxPrefixLen = 0;
        minWord0 = minWord1 = minWord2 = minWord3 = 0;
        maxWord0 = maxWord1 = maxWord2 = maxWord3 = 0;
    }

    private long ensureScratch(int bytes, @Nullable MemoryTracker tracker) {
        if (scratchAddr == 0) {
            scratchAddr = scratch.get(Math.max(SCRATCH_MIN_BYTES, bytes), tracker);
        }
        return scratchAddr;
    }

    private BypassReason getBypassReason() {
        return bypassReason != BypassReason.NONE ? bypassReason : lastBypassReason;
    }

    private int getLastTerminalState() {
        return state != NativeRuntimeFilters.STATE_UNBUILT ? state : lastTerminalState;
    }

    private static String formatKiB(long bytes) {
        final long kib = Math.max(1L, (bytes + 1023L) >>> 10);
        return kib + " KiB";
    }

    enum BypassReason {
        NONE(""),
        SMALLER_SIDE("smaller side"),
        CARDINALITY(">8M keys"),
        COST("cost"),
        OOM("oom"),
        EMPTY_PROBE("empty probe"),
        STOPPED("stopped"),
        CYCLE("dependency cycle"),
        UNAVAILABLE("unavailable");

        final String text;

        BypassReason(String text) {
            this.text = text;
        }
    }

    /**
     * Per-consumer-attachment execution statistics for {@code EXPLAIN ANALYZE} and {@code FORMAT JSON}.
     * Shared across all drivers of one consumer scan or operator via {@link ExecutionScope#shared}.
     */
    public static final class ConsumerStats {
        private final AtomicLong adaptiveBypassedBatches = new AtomicLong();
        private final RuntimeFilter filter;
        private final AtomicLong keptRows = new AtomicLong();
        private final AtomicLong prunedPages = new AtomicLong();
        private final AtomicLong prunedPartitions = new AtomicLong();
        private final AtomicLong prunedRowGroups = new AtomicLong();
        private final RuntimeFilterSpec spec;
        private final AtomicLong testedRows = new AtomicLong();
        private final AtomicLong totalPages = new AtomicLong();
        private final AtomicLong totalPartitions = new AtomicLong();
        private final AtomicLong totalRowGroups = new AtomicLong();

        public ConsumerStats(RuntimeFilterSpec spec, RuntimeFilter filter) {
            this.spec = spec;
            this.filter = filter;
        }

        public void addAdaptiveBypassedBatches(long batches) {
            if (batches > 0) {
                adaptiveBypassedBatches.addAndGet(batches);
            }
        }

        public void addPageStats(long pruned, long total) {
            if (pruned > 0) {
                prunedPages.addAndGet(pruned);
            }
            if (total > 0) {
                totalPages.addAndGet(total);
            }
        }

        public void addPartitionStats(long pruned, long total) {
            if (pruned > 0) {
                prunedPartitions.addAndGet(pruned);
            }
            if (total > 0) {
                totalPartitions.addAndGet(total);
            }
        }

        public void addRowGroupStats(long pruned, long total) {
            if (pruned > 0) {
                prunedRowGroups.addAndGet(pruned);
            }
            if (total > 0) {
                totalRowGroups.addAndGet(total);
            }
        }

        public void addRowStats(long kept, long tested) {
            if (kept > 0) {
                keptRows.addAndGet(kept);
            }
            if (tested > 0) {
                testedRows.addAndGet(tested);
            }
        }

        public void formatStats(CharSink<?> sink) {
            sink.put(spec.getLabel()).put(": ");
            final long totParts = totalPartitions.get();
            final long totRgs = totalRowGroups.get();
            final long totPages = totalPages.get();
            final long totRows = testedRows.get();
            final long bypassed = adaptiveBypassedBatches.get();
            boolean hasPart = false;
            if (totParts > 0) {
                sink.put("pruned partitions ").put(prunedPartitions.get()).put('/').put(totParts);
                hasPart = true;
            }
            if (totRgs > 0) {
                if (hasPart) {
                    sink.put(", ");
                }
                sink.put("pruned row groups ").put(prunedRowGroups.get()).put('/').put(totRgs);
                hasPart = true;
            }
            if (totPages > 0) {
                if (hasPart) {
                    sink.put(", ");
                }
                sink.put("pruned pages ").put(prunedPages.get()).put('/').put(totPages);
                hasPart = true;
            }
            if (totRows > 0) {
                if (hasPart) {
                    sink.put(", ");
                }
                sink.put("kept ").put(keptRows.get()).put('/').put(totRows).put(" rows");
                hasPart = true;
            }
            if (bypassed > 0) {
                if (hasPart) {
                    sink.put(", ");
                }
                sink.put("bypassed ").put(bypassed).put(bypassed == 1 ? " batch" : " batches");
                hasPart = true;
            }
            if (!hasPart) {
                final int terminalState = filter.getLastTerminalState();
                if (terminalState == NativeRuntimeFilters.STATE_EMPTY) {
                    sink.put("empty short-circuit");
                } else if (terminalState == NativeRuntimeFilters.STATE_BYPASSED) {
                    sink.put("bypassed");
                    if (filter.getBypassReason() != BypassReason.NONE) {
                        sink.put(": ").put(filter.getBypassReason().text);
                    }
                } else {
                    sink.put("kept 0/0 rows");
                }
            }
        }

        public void reset() {
            prunedPartitions.set(0);
            totalPartitions.set(0);
            prunedRowGroups.set(0);
            totalRowGroups.set(0);
            prunedPages.set(0);
            totalPages.set(0);
            keptRows.set(0);
            testedRows.set(0);
            adaptiveBypassedBatches.set(0);
        }
    }
}

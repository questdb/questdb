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

package io.questdb.cutlass.qwp.server.egress;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.std.CarrierLocal;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Reads the frames of a backward page-frame stream ahead of the stream. The stream emits
 * each frame from its last row down, and kernel readahead only follows forward access:
 * walking down over pages that are not cached faults them in one at a time, each fault a
 * synchronous read.
 * <p>
 * Where the OS reads advised pages in the background, see
 * {@link FilesFacade#isMadviseWillNeedSupported()}, the stream keeps a window of the rows
 * below the slice it appends advised with {@code MADV_WILLNEED}, as kernel readahead keeps
 * a window ahead of a forward reader. The first window holds the top
 * {@link #INITIAL_WINDOW_ROWS} rows of the frame, the rows of its first batch. When the
 * stream moves into the last window it advised, or past the middle of the first one, it
 * advises the next window, twice as large, up to {@link #MAX_WINDOW_BYTES} over all its
 * columns, long values included, or up to {@link #MAX_WIDE_WINDOW_BYTES} over frames with
 * more than {@code MAX_WINDOW_BYTES / MADV_WILLNEED_REQUEST_SIZE} published ranges so each
 * range keeps a {@code MADV_WILLNEED} request of at least
 * {@link Files#MADV_WILLNEED_REQUEST_SIZE} on IOPS-limited storage: when the rows of a
 * window take more, the window starts higher, at the row a binary search over the aux entries
 * of its var-size columns finds, though it always holds the slice and at least one slice of
 * rows. Every byte of every row
 * is advised once, the work between two batches stays within one window of requests, and a
 * stream that its client abandons has asked for at most two windows it did not use.
 * <p>
 * A request costs about a microsecond even when its pages are in memory, a cost that
 * dominates on small frames, so the stream asks only for what is missing. It sends its
 * first window, the top rows of the frame that holds its top row, without delay; for each
 * window after that it asks mincore(2) whether the window is in memory, see
 * {@link FilesFacade#isPageCacheResident(long, long)}, and advises only the ranges that
 * are not. The frames the first batch reaches after the first are no exception: over small
 * partitions the first batch reaches thousands of frames, and a request for each of their
 * columns would cost more than the walk. After a window with missing pages it advises the
 * next 1, 3, 7, up to 63 windows without asking, so a cold stream pays for almost no
 * checks. A check costs about as much as a request, one for each range of the window, so
 * after {@link #TRUST_STREAK} windows in a row turn out to be in memory the stream stops
 * checking, and trusts the next ones to be, in windows that take at most
 * {@link #SMALL_FRAME_RANGE_BYTES} of any range, which keeps a wrong guess cheap. Over
 * wide small frames (more than {@link #WIDE_PROBE_MIN_RANGES} published ranges, all within
 * {@link #SMALL_FRAME_RANGE_BYTES}), the stream avoids paying {@code (1 + TRUST_STREAK) * ranges}
 * {@code madvise}/{@code mincore} calls by probing three sentinel columns with {@code mincore(2)}
 * first (0 disk faults when cold, falling back immediately to async {@code MADV_WILLNEED}), and
 * when all three are resident, reading the frame forward with {@link FilesFacade#touchPages(long, long)}
 * while checking {@link FilesFacade#getThreadMajorFaults()} at bounded column checkpoints and
 * aborting immediately to async {@code MADV_WILLNEED} for the remaining columns on any major
 * fault. Before its
 * walk reads a trusted window down, it reads the window forward, a byte of each page, see
 * {@link FilesFacade#touchPages(long, long)}: a page in memory costs a load, and a range
 * that is not comes in as one forward read, not a page at a time. Then it reads the major
 * page faults of its thread, see {@link FilesFacade#getThreadMajorFaults()}, and goes back
 * to checking as soon as the thread has taken one, a read from storage. The OS counts the
 * faults of each thread, and a stream that waits for its client resumes on any worker: the
 * stream compares the faults of the thread it leaves when it parks, see {@link #park()}, and
 * counts those of the thread it resumes on from there, see {@link #resume()}, so it trusts
 * on across the move, and the faults a thread takes for other work while the stream waits
 * are not the stream's. A stream that runs on another thread without parking, as a query
 * fiber may after a yield, goes back to checking. A trusted window that is not in memory
 * after all costs a synchronous read of each of its ranges, which the stream would
 * otherwise have asked for ahead of the walk, and the windows the stream must find in
 * memory before it trusts again double each time. The stream checks a window of long
 * values whose slice alone takes more than a trusted window may, trusting or not.
 * <p>
 * Elsewhere the stream reads the windows itself, each forward, see
 * {@link FilesFacade#touchPages(long, long)}: the OS reads them in large requests, and the
 * walk down finds them in page cache. A read waits for storage, and running further ahead
 * would gain nothing, so the stream reads a window only when the slice it appends reaches
 * below the rows it has read, and caps each window at {@link #MAX_TOUCH_WINDOW_ROWS} rows
 * as well as {@link #MAX_WINDOW_BYTES}, or up to {@link #MAX_WIDE_WINDOW_BYTES} over frames
 * with more than {@code MAX_WINDOW_BYTES / (2 * MADV_WILLNEED_REQUEST_SIZE)} published ranges
 * so each column file is still read in runs of at least 256 KiB: over narrow rows on slow
 * storage, capping the rows keeps pauses between batches short, and over wide windows the
 * stream checks the circuit breaker every {@link #MAX_WINDOW_BYTES} it reads so timeouts and
 * cancellations still stop mid-window. While the first batch fills, no window reaches below
 * the lowest row the batch
 * takes, but to hold a slice of rows, so the first batch waits for its own rows only; the
 * windows after it keep the size they planned and span batches, which reads in larger
 * requests. The reads between two batches stay within the rows of the batch and one window,
 * and a stream that its client abandons has read at most one window it did not use. Reading
 * a page that is in memory costs a load, so the stream checks nothing. It asks the OS for
 * nothing either, so it counts none of these bytes as read ahead.
 */
public class QwpBackwardReadAhead implements Mutable {
    // The rows of the first batch: the egress fills a batch with at most this many rows.
    public static final long INITIAL_WINDOW_ROWS = QwpEgressUpgradeProcessor.MAX_ROWS_PER_BATCH;
    // Most rows a window holds where the OS does not read advised pages and the stream reads
    // each window itself: four batches (512 KiB of an 8-byte column), keeping pauses between
    // batches and circuit-breaker checks bounded over narrow rows on slow storage.
    public static final long MAX_TOUCH_WINDOW_ROWS = 65_536;
    // Largest window over wide frames (> 128 published ranges with MADV_WILLNEED, > 64 when the
    // stream reads windows itself): keeps up to ~4,095 8-byte columns at 128 KiB advice requests
    // on Linux and up to ~2,048 8-byte columns at 256 KiB touch runs elsewhere, while bounding
    // in-flight read-ahead on extreme schemas.
    public static final long MAX_WIDE_WINDOW_BYTES = 512L * 1024 * 1024;
    public static final long MAX_WINDOW_BYTES = 16L * 1024 * 1024;
    // A frame is small, and goes in one window, when no range it publishes, of values, aux
    // entries or data, holds more than this many bytes. A window the stream trusts takes at
    // most this many bytes of any range: the stream reads it forward, so a range of it that
    // is not in memory comes in as one read, Linux reading 128 KiB ahead by default. The
    // walk down would read it a page at a time under MADV_SEQUENTIAL, as QWP egress maps
    // the partitions it opens.
    public static final long SMALL_FRAME_RANGE_BYTES = 64 * 1024;
    // windows in a row that must turn out to be in memory before the stream trusts the next ones
    public static final int TRUST_STREAK = 8;
    // Minimum published ranges in a small Linux frame before probing residency via sentinel
    // mincore(2) checks and checkpointed forward touchPages() instead of per-range mincore/madvise.
    // Break-even is ~12-16 ranges; 32 gives a >2x syscall reduction on wide schemas while keeping
    // narrow and 31-column schemas on the simpler per-range path.
    public static final int WIDE_PROBE_MIN_RANGES = 32;
    // An object per carrier, the OS thread that runs the stream, see CarrierLocal. A query fiber
    // can resume on another carrier after a yield, and compiled code can then still see the
    // Thread of the carrier it yielded on, see CARRIER_LOCAL.md; this object names the carrier
    // that runs it now. A thread that does not bind as a carrier has an object of its own.
    private static final CarrierLocal<Object> CARRIER = new CarrierLocal<>(Object::new);
    // after a window with missing pages, the stream advises up to 2^MAX_COLD_RUN - 1 windows without checking
    private static final int MAX_COLD_RUN = 6;
    private static final int MAX_TRUST_STREAK = 1 << 20;
    // The egress appends a frame in slices of at most this many rows; a window holds at least one.
    private static final long MIN_WINDOW_ROWS = 1_024;
    // Maximum columns touched between getThreadMajorFaults() checks during a wide small-frame
    // probe once the initial exponential checkpoints (2, 4, 8, 16, 32) have passed.
    private static final int WIDE_PROBE_FAULT_STRIDE = 32;
    // Per-range byte budget for wide frames: 256 KiB. On Linux, snapping wide advice windows down
    // to a power-of-two row count via Long.highestOneBit(x) in (x/2, x] keeps the average range in
    // [128 KiB, 256 KiB) and keeps every power-of-two fixed-size column an exact multiple of
    // MADV_WILLNEED_REQUEST_SIZE without runt tail splits. Elsewhere, forward touchPages() uses
    // the full 256 KiB per range so OS clustered paging stays large across wide schemas.
    private static final long WIDE_RANGE_BUDGET_BYTES = 2L * Files.MADV_WILLNEED_REQUEST_SIZE;
    private final IntList columnTypes = new IntList();
    private final FilesFacade ff;
    // indexes of the var-size columns among the projected ones
    private final IntList varSizeColumns = new IntList();
    // the frame's rows [advisedLo, frameRows) have been advised, or read
    private long advisedLo;
    // The aux entries of the frame's rows [auxAdvisedLo, frameRows) have been advised. A window
    // asks for the aux entries of all the rows it may hold before it fits itself to the byte
    // cap, which reads them; the next window does not ask for those again.
    private long auxAdvisedLo;
    // windows with missing pages in a row, which sets how many windows go out unchecked
    private int coldRun;
    private PageFrame frame;
    // published value, aux and data ranges in the current frame, set by fixedRowBytes()
    private int frameRangeCount;
    private long frameRows;
    // where the frame's top row goes out in the stream: the rows of the frames before it
    private long frameStreamLo;
    // the last check found pages that are not in memory
    private boolean hasMissingPages;
    private boolean isSmallFrame;
    private boolean isTrusted;
    // true on Linux when the frame publishes more ranges than MAX_WINDOW_BYTES / 128 KiB
    private boolean isWideAdviceWindow;
    private boolean isWillNeedSupported;
    // bytes a row of the frame takes in the columns whose size the type tells, see fixedRowBytes()
    private long fixedRowBytes;
    // advise the next window once the stream appends a row below this one
    private long marker;
    // byte cap for windows of the current frame: MAX_WINDOW_BYTES, or wider on wide frames
    private long maxWindowBytes;
    private long maxWindowRows;
    // rows of the frames the stream has navigated to
    private long streamRows;
    // Sum of the bytes the stream loads itself. Storing it keeps the JIT from dropping loads
    // whose values nothing else reads; only tests read it back.
    private long touchSink;
    // bytes touched in the current synchronous window since the last circuit-breaker check
    private long touchedSinceCheck;
    // the carrier the stream trusts, see CARRIER; null from park() until resume() takes the carrier it resumes on
    private Object trustedCarrier;
    // the major faults of the trusted carrier when the stream started trusting, or resumed on it
    private long trustedMajorFaults;
    // the most rows of the frame a trusted window holds: no more than SMALL_FRAME_RANGE_BYTES of values or aux entries
    private long trustedWindowRows;
    // windows in a row found in memory, and how many the stream needs to trust the next ones
    private int trustStreak;
    private int trustStreakNeeded = TRUST_STREAK;
    // windows left to advise without checking
    private int uncheckedWindows;
    // where the window that adviseRows() advised last starts
    private long windowLo;
    private long windowRows;

    public QwpBackwardReadAhead(FilesFacade ff) {
        this.ff = ff;
    }

    /**
     * Makes sure the rows the stream is about to read are on their way into memory: the
     * slice of the current frame that starts at row {@code lo} and every row above it. Call
     * it before each slice, top slice first. Returns how many bytes it asked the OS to read
     * ahead; ranges it finds in memory, which it does not ask for, do not count. Where the OS
     * does not read advised pages, the stream reads the next window itself when the slice
     * reaches below the rows it has read, which waits for storage, asks the OS for nothing, and
     * returns 0. That window reads no row below {@code batchLo}, the lowest row of the frame the
     * batch being built may take, unless it needs them to hold a slice of rows; a {@code batchLo}
     * of 0 lets it span batches. Advice ignores {@code batchLo}: it does not wait for storage.
     */
    public long advise(long lo, long batchLo) {
        return advise(lo, batchLo, null);
    }

    /**
     * As {@link #advise(long, long)}, and checks {@code circuitBreaker} every
     * {@link #MAX_WINDOW_BYTES} touched while reading a wide synchronous window so timeouts,
     * cancellations and dropped connections still stop mid-window.
     */
    public long advise(long lo, long batchLo, @Nullable SqlExecutionCircuitBreaker circuitBreaker) {
        // nothing left to read: no frame, a parquet, custom or empty frame, or every row is advised
        if (advisedLo == 0) {
            return 0;
        }
        // the marker is never below advisedLo, so the slice is advised when it holds no row below the marker
        if (lo >= marker) {
            return 0;
        }
        final boolean isFirstWindow = advisedLo == frameRows;
        // A stream that trusts its windows to be in memory reads the next one itself, which asks
        // the OS for nothing, unless the slice alone takes more than a trusted window may.
        if (isTrusted) {
            // only a check earns trust, and the stream checks no window where the OS does not read
            // advised pages, nor before its first window, the top rows of the frame that holds its
            // top row, has gone out
            assert isWillNeedSupported && !(isFirstWindow && frameStreamLo == 0);
            final long trustedLo = trustedWindowLo(lo);
            if (trustedLo > -1 && readTrustedWindow(trustedLo, advisedLo)) {
                advisedLo = trustedLo;
                auxAdvisedLo = Math.min(auxAdvisedLo, trustedLo);
                // the stream reads no window ahead of the walk: the next one goes when the walk reaches it
                marker = trustedLo;
                return 0;
            }
        }
        if (!isFirstWindow) {
            windowRows = Math.min(maxWindowRows, windowRows * 2);
        }
        // the window always holds the slice itself
        long rowLo = Math.max(0, Math.min(lo, advisedLo - windowRows));
        if (!isWillNeedSupported) {
            // A read waits for storage: the window reads no row the batch does not take, which a
            // later batch reads when it needs it, but holds at least a slice of rows. The windows
            // after it double from the size this one planned.
            rowLo = Math.max(rowLo, Math.min(lo, Math.min(batchLo, advisedLo - MIN_WINDOW_ROWS)));
        }
        // Long values can take more than the byte cap: the window then starts higher, never
        // above the slice or less than a slice below advisedLo. A small frame goes in one window.
        final long maxWindowLo = isSmallFrame || varSizeColumns.size() == 0
                ? rowLo
                : Math.max(rowLo, Math.min(lo, advisedLo - MIN_WINDOW_ROWS));
        // adviseRows() sets windowLo, where the window starts
        final long bytes = adviseWindow(rowLo, advisedLo, maxWindowLo, circuitBreaker);
        if (windowLo > rowLo) {
            // the next windows double from the rows this one holds
            windowRows = advisedLo - windowLo;
        }
        // Advice goes out a window ahead, so the OS has the rows read by the time the walk
        // gets to them. A read waits for storage, so the stream reads the next window only
        // when the walk needs its rows.
        if (isWillNeedSupported) {
            marker = isFirstWindow ? advisedLo - windowRows / 2 : advisedLo;
        } else {
            marker = windowLo;
        }
        advisedLo = windowLo;
        return bytes;
    }

    @Override
    public void clear() {
        columnTypes.clear();
        varSizeColumns.clear();
        clearFrame();
        clearStream();
    }

    /**
     * Returns the sum of the bytes the stream loaded itself: of the windows it read, where
     * the OS does not read advised pages, and of the windows it trusted.
     */
    @TestOnly
    public long getTouchSink() {
        return touchSink;
    }

    /**
     * Binds the projected columns of a backward stream, in the order its page frames
     * publish them.
     */
    public void of(RecordMetadata metadata) {
        columnTypes.clear();
        varSizeColumns.clear();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final int columnType = metadata.getColumnType(i);
            columnTypes.add(columnType);
            if (ColumnType.isVarSize(columnType)) {
                varSizeColumns.add(i);
            }
        }
        clearFrame();
        clearStream();
    }

    /**
     * Starts the next frame the stream navigated to, which holds {@code frameRows} rows.
     */
    public void ofFrame(PageFrame frame, long frameRows) {
        this.frame = frame;
        this.frameRows = frameRows;
        frameStreamLo = streamRows;
        streamRows += Math.max(0, frameRows);
        // The stream decodes a parquet frame into memory when it navigates to it, and
        // materializes a custom (Delta) frame, whose addresses point at its base, not at its rows.
        final long rowBytes = frame.getFormat() == PartitionFormat.NATIVE && frame.getPartitionFrameState() == 0
                ? fixedRowBytes(frame)
                : 0;
        if (frameRows <= 0 || rowBytes == 0) {
            advisedLo = 0;
            return;
        }
        isWillNeedSupported = ff.isMadviseWillNeedSupported();
        advisedLo = frameRows;
        auxAdvisedLo = frameRows;
        marker = frameRows;
        fixedRowBytes = rowBytes;
        isWideAdviceWindow = isWillNeedSupported && frameRangeCount * Files.MADV_WILLNEED_REQUEST_SIZE > MAX_WINDOW_BYTES;
        final long rangeBudget = isWillNeedSupported
                ? (isWideAdviceWindow ? frameRangeCount * WIDE_RANGE_BUDGET_BYTES : MAX_WINDOW_BYTES)
                : Math.max(MAX_WINDOW_BYTES, frameRangeCount * WIDE_RANGE_BUDGET_BYTES);
        maxWindowBytes = Math.min(MAX_WIDE_WINDOW_BYTES, rangeBudget);
        maxWindowRows = maxWindowRowsFor(1, rowBytes);
        windowRows = Math.min(INITIAL_WINDOW_ROWS, maxWindowRows);
        isSmallFrame = isWillNeedSupported && isSmall(frame);
        if (isSmallFrame) {
            // the stream trusts or checks a small frame as a whole, in one window
            windowRows = frameRows;
        }
    }

    /**
     * Call on the thread that ran the stream when the stream parks to wait for its client, after
     * which any thread can resume it, see {@link #resume()}. The OS counts the major faults of each
     * thread, so a stream that trusts its windows compares the faults of the thread it leaves here:
     * a read from storage since its last check ends the trust and doubles the streak, as the check
     * of its next window would have; without one, the stream trusts on, and counts the faults of
     * the thread that resumes it from there.
     */
    public void park() {
        // a stream that trusts no window reads no faults, and one that parked trusting compared them
        if (!isTrusted || trustedCarrier == null) {
            return;
        }
        if (CARRIER.get() == trustedCarrier) {
            if (ff.getThreadMajorFaults() == trustedMajorFaults) {
                trustedCarrier = null;
                return;
            }
            // a trusted window read from storage
            doubleTrustStreak();
        }
        // a stream that moved to another carrier without parking cannot tell whether it read from storage
        isTrusted = false;
        trustStreak = 0;
    }

    /**
     * Call on the thread that resumes a parked stream, before the stream reads a row. A stream that
     * parked trusting its windows counts the major faults of this thread from here: the faults the
     * thread took for other work, before or while the stream was parked, are not the stream's.
     */
    public void resume() {
        // Only a park tells that the stream read nothing from storage on the thread it left: a
        // stream that moved without parking checks its next window, see readTrustedWindow().
        if (isTrusted && trustedCarrier == null) {
            trustFromHere();
        }
    }

    // where the data of a row starts, from its aux entry; -1 when the entry is outside the
    // published aux extent or points outside the data extent
    private static long dataOffset(ColumnTypeDriver driver, long auxAddress, long auxSize, long pageSize, long row) {
        if (driver.getAuxVectorOffset(row + 1) > auxSize) {
            return -1;
        }
        final long offset = driver.getDataVectorOffset(auxAddress, row);
        return offset >= 0 && offset <= pageSize ? offset : -1;
    }

    // Advises the aux entries of the frame's rows [rowLo, auxAdvisedLo) of every var-size column,
    // those of the rows from rowLo up that no window has asked for; returns the bytes advised.
    private long adviseAux(long rowLo, boolean isChecking, @Nullable SqlExecutionCircuitBreaker circuitBreaker) {
        if (rowLo >= auxAdvisedLo) {
            return 0;
        }
        long advised = 0;
        for (int i = 0, n = varSizeColumns.size(); i < n; i++) {
            final int ci = varSizeColumns.getQuick(i);
            final long auxAddress = frame.getAuxPageAddress(ci);
            final long auxSize = frame.getAuxPageSize(ci);
            // a column top publishes no aux entries: the frame stores nothing for it
            if (auxAddress != 0 && auxSize > 0) {
                final ColumnTypeDriver driver = ColumnType.getDriver(columnTypes.getQuick(ci));
                final long auxLo = driver.getAuxVectorOffset(rowLo);
                final long auxHi = auxAdvisedLo < frameRows ? Math.min(auxSize, driver.getAuxVectorOffset(auxAdvisedLo)) : auxSize;
                if (auxHi > auxLo) {
                    advised += adviseRange(auxAddress + auxLo, auxHi - auxLo, isChecking, circuitBreaker);
                }
            }
        }
        auxAdvisedLo = rowLo;
        return advised;
    }

    // Advises [address, address + len); when checking, only if any of its pages is not in memory.
    // Where the OS does not read advised pages, reads the range instead, checking the circuit
    // breaker every MAX_WINDOW_BYTES touched, and returns 0: the stream asked the OS for nothing.
    private long adviseRange(long address, long len, boolean isChecking, @Nullable SqlExecutionCircuitBreaker circuitBreaker) {
        if (!isWillNeedSupported) {
            if (circuitBreaker != null && touchedSinceCheck >= MAX_WINDOW_BYTES) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                touchedSinceCheck = 0;
            }
            touchSink += ff.touchPages(address, len);
            touchedSinceCheck += len;
            return 0;
        }
        if (isChecking) {
            if (ff.isPageCacheResident(address, len)) {
                return 0;
            }
            hasMissingPages = true;
        }
        ff.madviseWillNeed(address, len);
        return len;
    }

    // Advises a window of the frame that ends at row rowHi, every byte of every column, and sets
    // windowLo to where it starts: at rowLo, or at the lowest row up to maxWindowLo from which
    // the rows fit maxWindowBytes, or at maxWindowLo when none does. Returns the bytes advised.
    // When it checks, it skips the ranges that are in memory, and tells whether any was not.
    private long adviseRows(
            long rowLo,
            long rowHi,
            long maxWindowLo,
            boolean isChecking,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker
    ) {
        hasMissingPages = false;
        // the aux entries go first: they tell where the data of the rows starts, which fitting
        // the window reads
        long advised = adviseAux(rowLo, isChecking, circuitBreaker);
        windowLo = maxWindowLo > rowLo ? fitWindow(rowLo, rowHi, maxWindowLo) : rowLo;
        // the bytes the rows take, for sizing the next windows
        long extent = 0;
        for (int ci = 0, n = columnTypes.size(); ci < n; ci++) {
            final int columnType = columnTypes.getQuick(ci);
            final long pageAddress = frame.getPageAddress(ci);
            final long pageSize = frame.getPageSize(ci);
            if (ColumnType.isVarSize(columnType)) {
                final long auxAddress = frame.getAuxPageAddress(ci);
                final long auxSize = frame.getAuxPageSize(ci);
                // a column top publishes no aux entries: the frame stores nothing for it
                if (auxAddress == 0 || auxSize <= 0) {
                    continue;
                }
                final ColumnTypeDriver driver = ColumnType.getDriver(columnType);
                final long auxLo = driver.getAuxVectorOffset(windowLo);
                final long auxHi = rowHi < frameRows ? Math.min(auxSize, driver.getAuxVectorOffset(rowHi)) : auxSize;
                if (auxHi > auxLo) {
                    extent += auxHi - auxLo;
                }
                // values that all sit inline in the aux vector leave no data
                if (pageAddress == 0 || pageSize <= 0) {
                    continue;
                }
                final long dataLo = dataOffset(driver, auxAddress, auxSize, pageSize, windowLo);
                final long dataHi = rowHi < frameRows ? dataOffset(driver, auxAddress, auxSize, pageSize, rowHi) : pageSize;
                if (dataLo >= 0 && dataHi > dataLo) {
                    advised += adviseRange(pageAddress + dataLo, dataHi - dataLo, isChecking, circuitBreaker);
                    extent += dataHi - dataLo;
                }
            } else if (pageAddress != 0 && pageSize > 0) {
                // a type without a size, or rows past the published extent, leave nothing to ask for
                final int size = ColumnType.sizeOf(columnType);
                final long lo = windowLo * size;
                final long hi = Math.min(pageSize, rowHi * size);
                if (hi > lo) {
                    advised += adviseRange(pageAddress + lo, hi - lo, isChecking, circuitBreaker);
                    extent += hi - lo;
                }
            }
        }
        // size the next windows by what these rows take, long values included
        if (extent > 0) {
            maxWindowRows = maxWindowRowsFor(rowHi - windowLo, extent);
        }
        return advised;
    }

    // Advises every range published by columns [startCi, columnTypes.size()) of the current small
    // frame without checking, aux vectors first so async reads of var-size aux overlap before
    // reading row 0's data offset; returns the bytes advised.
    private long adviseSmallColumnsFrom(int startCi) {
        long advised = 0;
        for (int i = 0, n = varSizeColumns.size(); i < n; i++) {
            final int ci = varSizeColumns.getQuick(i);
            if (ci < startCi) {
                continue;
            }
            final long auxAddress = frame.getAuxPageAddress(ci);
            final long auxSize = frame.getAuxPageSize(ci);
            if (auxAddress != 0 && auxSize > 0) {
                final ColumnTypeDriver driver = ColumnType.getDriver(columnTypes.getQuick(ci));
                final long auxLo = driver.getAuxVectorOffset(0);
                if (auxSize > auxLo) {
                    advised += adviseRange(auxAddress + auxLo, auxSize - auxLo, false, null);
                }
            }
        }
        for (int ci = startCi, n = columnTypes.size(); ci < n; ci++) {
            final int columnType = columnTypes.getQuick(ci);
            final long pageAddress = frame.getPageAddress(ci);
            final long pageSize = frame.getPageSize(ci);
            if (ColumnType.isVarSize(columnType)) {
                final long auxAddress = frame.getAuxPageAddress(ci);
                final long auxSize = frame.getAuxPageSize(ci);
                if (auxAddress == 0 || auxSize <= 0 || pageAddress == 0 || pageSize <= 0) {
                    continue;
                }
                final ColumnTypeDriver driver = ColumnType.getDriver(columnType);
                final long dataLo = dataOffset(driver, auxAddress, auxSize, pageSize, 0);
                if (dataLo >= 0 && pageSize > dataLo) {
                    advised += adviseRange(pageAddress + dataLo, pageSize - dataLo, false, null);
                }
            } else if (pageAddress != 0 && pageSize > 0) {
                final int size = ColumnType.sizeOf(columnType);
                final long hi = Math.min(pageSize, frameRows * size);
                if (hi > 0) {
                    advised += adviseRange(pageAddress, hi, false, null);
                }
            }
        }
        return advised;
    }

    // Standard small-frame advice/check path used when sentinel probing cannot verify residency
    // (hostile sentinel aux entry or unavailable thread major fault counter).
    private long adviseSmallFallback(boolean isFirstStreamWindow) {
        if (isFirstStreamWindow) {
            return adviseRows(0, frameRows, 0, false, null);
        }
        final long bytes = adviseUnlessResident(0, frameRows, 0);
        countCheckedWindow(true);
        return bytes;
    }

    // Advises the ranges of the frame's rows [rowLo, rowHi) that are not in memory. After a
    // window with missing pages, advises the next windows without checking, twice as many
    // after each such window in a row.
    private long adviseUnlessResident(long rowLo, long rowHi, long maxWindowLo) {
        if (uncheckedWindows > 0) {
            uncheckedWindows--;
            return adviseRows(rowLo, rowHi, maxWindowLo, false, null);
        }
        final long bytes = adviseRows(rowLo, rowHi, maxWindowLo, true, null);
        if (hasMissingPages) {
            coldRun = Math.min(MAX_COLD_RUN, coldRun + 1);
            uncheckedWindows = (1 << coldRun) - 1;
        } else {
            coldRun = 0;
        }
        return bytes;
    }

    // advises the window of the current frame that ends at rowHi and starts in [rowLo, maxWindowLo]
    private long adviseWindow(long rowLo, long rowHi, long maxWindowLo, @Nullable SqlExecutionCircuitBreaker circuitBreaker) {
        // The first batch goes out as soon as its rows are in memory: the stream's first window,
        // the top rows of the frame that holds its top row, asks for them unchecked. The stream
        // checks every other window it does not trust, those of the first batch included: a
        // batch whose rows take more than a window, of long values or wide rows, spans several
        // windows, and a batch over small frames reaches thousands of frames, whose checks and
        // trust cost far less than a request for each of their columns. A stream that reads its
        // windows itself checks none: a page in memory costs it a load.
        if (!isWillNeedSupported) {
            touchedSinceCheck = 0;
            return adviseRows(rowLo, rowHi, maxWindowLo, false, circuitBreaker);
        }
        final boolean isFirstStreamWindow = rowHi == frameRows && frameStreamLo == 0;
        if (isSmallFrame
                && frameRangeCount > WIDE_PROBE_MIN_RANGES
                && trustStreakNeeded < MAX_TRUST_STREAK
                && (isFirstStreamWindow || uncheckedWindows == 0)) {
            return probeSmallFrame(isFirstStreamWindow);
        }
        if (isFirstStreamWindow) {
            return adviseRows(rowLo, rowHi, maxWindowLo, false, null);
        }
        final boolean isChecked = uncheckedWindows == 0;
        final long bytes = adviseUnlessResident(rowLo, rowHi, maxWindowLo);
        countCheckedWindow(isChecked);
        return bytes;
    }

    // Checks whether every range column ci publishes in the current small frame is in memory:
    // 1 if resident (or column publishes nothing), 0 if missing, -1 if a var-size aux entry does
    // not tell where row 0's data starts. Checks aux residency before reading row 0's offset.
    private int checkSmallColumnResident(int ci) {
        final int columnType = columnTypes.getQuick(ci);
        final long pageAddress = frame.getPageAddress(ci);
        final long pageSize = frame.getPageSize(ci);
        if (ColumnType.isVarSize(columnType)) {
            final long auxAddress = frame.getAuxPageAddress(ci);
            final long auxSize = frame.getAuxPageSize(ci);
            if (auxAddress == 0 || auxSize <= 0) {
                return 1;
            }
            final ColumnTypeDriver driver = ColumnType.getDriver(columnType);
            final long auxLo = driver.getAuxVectorOffset(0);
            if (auxSize <= auxLo) {
                return 1;
            }
            if (!ff.isPageCacheResident(auxAddress + auxLo, auxSize - auxLo)) {
                return 0;
            }
            if (pageAddress == 0 || pageSize <= 0) {
                return 1;
            }
            // aux is resident, so reading row 0's offset takes no disk fault
            final long dataLo = dataOffset(driver, auxAddress, auxSize, pageSize, 0);
            if (dataLo < 0) {
                return -1;
            }
            if (pageSize > dataLo && !ff.isPageCacheResident(pageAddress + dataLo, pageSize - dataLo)) {
                return 0;
            }
            return 1;
        }
        if (pageAddress != 0 && pageSize > 0) {
            final int size = ColumnType.sizeOf(columnType);
            final long hi = Math.min(pageSize, frameRows * size);
            if (hi > 0 && !ff.isPageCacheResident(pageAddress, hi)) {
                return 0;
            }
        }
        return 1;
    }

    private void clearFrame() {
        frame = null;
        frameRangeCount = 0;
        frameRows = 0;
        advisedLo = 0;
        auxAdvisedLo = 0;
        isSmallFrame = false;
        isWideAdviceWindow = false;
        maxWindowBytes = 0;
        touchedSinceCheck = 0;
    }

    private void clearStream() {
        streamRows = 0;
        isTrusted = false;
        trustedCarrier = null;
        trustStreak = 0;
        trustStreakNeeded = TRUST_STREAK;
        coldRun = 0;
        uncheckedWindows = 0;
    }

    // A window the stream checked and found in memory extends the streak towards trusting the next
    // windows; one with missing pages, or one the stream advised without checking, ends it. The
    // stream checks a window while it trusts when the slice alone takes more than a trusted window
    // may: pages missing there end the trust, before the walk reads them, so the streak needed to
    // trust again stays as it was.
    private void countCheckedWindow(boolean isChecked) {
        if (isTrusted) {
            if (hasMissingPages) {
                isTrusted = false;
                trustStreak = 0;
            }
        } else if (!isChecked || hasMissingPages) {
            trustStreak = 0;
        } else if (++trustStreak >= trustStreakNeeded) {
            trustFromHere();
        }
    }

    // a read from storage that the stream took while it trusted: it needs a streak twice as long to trust again
    private void doubleTrustStreak() {
        trustStreakNeeded = (int) Math.min(MAX_TRUST_STREAK, 2L * trustStreakNeeded);
    }

    // The lowest row r in [rowLo, maxWindowLo] from which the frame's rows [r, rowHi) take at most
    // maxWindowBytes, or maxWindowLo when none does. The bytes fall as r rises, so a binary
    // search finds r; the aux entries it reads have been advised.
    private long fitWindow(long rowLo, long rowHi, long maxWindowLo) {
        if (windowBytes(rowLo, rowHi) <= maxWindowBytes) {
            return rowLo;
        }
        // the rows from lo up take more than the cap; those from hi up fit, unless hi is maxWindowLo
        long lo = rowLo;
        long hi = maxWindowLo;
        while (hi - lo > 1) {
            final long mid = (lo + hi) >>> 1;
            if (windowBytes(mid, rowHi) <= maxWindowBytes) {
                hi = mid;
            } else {
                lo = mid;
            }
        }
        return hi;
    }

    // Bytes a row takes in the columns whose size the type tells: fixed-size values and aux
    // entries; zero when the frame stores no column. Sets trustedWindowRows from the most bytes
    // a row takes in one of them, and frameRangeCount to the number of published ranges.
    private long fixedRowBytes(PageFrame frame) {
        long bytes = 0;
        long widestBytes = 1;
        int ranges = 0;
        for (int ci = 0, n = columnTypes.size(); ci < n; ci++) {
            final int columnType = columnTypes.getQuick(ci);
            if (ColumnType.isVarSize(columnType)) {
                if (frame.getAuxPageAddress(ci) != 0 && frame.getAuxPageSize(ci) > 0) {
                    final ColumnTypeDriver driver = ColumnType.getDriver(columnType);
                    final long entryBytes = driver.getAuxVectorOffset(1) - driver.getAuxVectorOffset(0);
                    bytes += entryBytes;
                    widestBytes = Math.max(widestBytes, entryBytes);
                    ranges++;
                    if (frame.getPageAddress(ci) != 0 && frame.getPageSize(ci) > 0) {
                        ranges++;
                    }
                }
            } else if (frame.getPageAddress(ci) != 0 && frame.getPageSize(ci) > 0) {
                final long valueBytes = Math.max(0, ColumnType.sizeOf(columnType));
                if (valueBytes > 0) {
                    bytes += valueBytes;
                    widestBytes = Math.max(widestBytes, valueBytes);
                    ranges++;
                }
            }
        }
        frameRangeCount = ranges;
        trustedWindowRows = SMALL_FRAME_RANGE_BYTES / widestBytes;
        return bytes;
    }

    // Whether column ci publishes at least one range for rows [0, frameRows) of the current frame.
    private boolean isColumnPublished(int ci) {
        final int columnType = columnTypes.getQuick(ci);
        if (ColumnType.isVarSize(columnType)) {
            final long auxAddress = frame.getAuxPageAddress(ci);
            final long auxSize = frame.getAuxPageSize(ci);
            if (auxAddress == 0 || auxSize <= 0) {
                return false;
            }
            return auxSize > ColumnType.getDriver(columnType).getAuxVectorOffset(0);
        }
        final long pageAddress = frame.getPageAddress(ci);
        final long pageSize = frame.getPageSize(ci);
        if (pageAddress == 0 || pageSize <= 0) {
            return false;
        }
        final int size = ColumnType.sizeOf(columnType);
        return size > 0 && Math.min(pageSize, frameRows * size) > 0;
    }

    // Whether no range the frame publishes, of values, aux entries or data, holds more than
    // SMALL_FRAME_RANGE_BYTES; a column top publishes none.
    private boolean isSmall(PageFrame frame) {
        for (int ci = 0, n = columnTypes.size(); ci < n; ci++) {
            final long pageAddress = frame.getPageAddress(ci);
            if (pageAddress != 0 && frame.getPageSize(ci) > SMALL_FRAME_RANGE_BYTES) {
                return false;
            }
            if (ColumnType.isVarSize(columnTypes.getQuick(ci))
                    && frame.getAuxPageAddress(ci) != 0
                    && frame.getAuxPageSize(ci) > SMALL_FRAME_RANGE_BYTES) {
                return false;
            }
        }
        return true;
    }

    // Most rows a window holds for the observed byte density (bytes / rows). Over wide Linux
    // frames, snaps down to a power of two inside [MADV_WILLNEED_REQUEST_SIZE,
    // 2 * MADV_WILLNEED_REQUEST_SIZE) per range so power-of-two fixed-size columns stay exact
    // multiples of 128 KiB without runt tail splits.
    private long maxWindowRowsFor(long rows, long bytes) {
        final long cap = isWideAdviceWindow ? maxWindowBytes - 1 : maxWindowBytes;
        final long scaledRows = rows <= Long.MAX_VALUE / cap
                ? cap * rows / bytes
                : (long) ((double) cap * rows / bytes);
        return windowCap(isWideAdviceWindow ? Long.highestOneBit(scaledRows) : scaledRows);
    }

    // Probes a wide small Linux frame (> WIDE_PROBE_MIN_RANGES published ranges, all <=
    // SMALL_FRAME_RANGE_BYTES) without paying O(ranges) mincore/madvise calls when cached:
    // 1. Check first, last and middle published columns with mincore(2) (0 disk faults when cold).
    //    If any is missing, immediately advise all ranges async and enter cold back-off.
    // 2. When all three sentinels are resident, read the frame forward with touchPages() while
    //    checking getThreadMajorFaults() at bounded column checkpoints (2, 4, 8, 16, 32, then
    //    every WIDE_PROBE_FAULT_STRIDE columns, plus the last published column). On any major
    //    fault, abort immediately and advise the remaining columns async.
    private long probeSmallFrame(boolean isFirstStreamWindow) {
        final int n = columnTypes.size();
        int firstCi = -1;
        for (int ci = 0; ci < n; ci++) {
            if (isColumnPublished(ci)) {
                firstCi = ci;
                break;
            }
        }
        if (firstCi < 0) {
            return adviseSmallFallback(isFirstStreamWindow);
        }
        int lastCi = firstCi;
        for (int ci = n - 1; ci > firstCi; ci--) {
            if (isColumnPublished(ci)) {
                lastCi = ci;
                break;
            }
        }
        int midCi = -1;
        if (lastCi - firstCi > 1) {
            final int mid = (firstCi + lastCi) >>> 1;
            for (int ci = mid; ci < lastCi; ci++) {
                if (isColumnPublished(ci)) {
                    midCi = ci;
                    break;
                }
            }
            if (midCi < 0) {
                for (int ci = mid - 1; ci > firstCi; ci--) {
                    if (isColumnPublished(ci)) {
                        midCi = ci;
                        break;
                    }
                }
            }
        }
        int resident = checkSmallColumnResident(firstCi);
        if (resident == 1 && lastCi != firstCi) {
            resident = checkSmallColumnResident(lastCi);
        }
        if (resident == 1 && midCi > -1) {
            resident = checkSmallColumnResident(midCi);
        }
        if (resident < 0) {
            return adviseSmallFallback(isFirstStreamWindow);
        }
        if (resident == 0) {
            final long bytes = adviseRows(0, frameRows, 0, false, null);
            hasMissingPages = true;
            coldRun = Math.min(MAX_COLD_RUN, coldRun + 1);
            uncheckedWindows = (1 << coldRun) - 1;
            countCheckedWindow(true);
            return bytes;
        }
        final long startFaults = ff.getThreadMajorFaults();
        if (startFaults < 0) {
            // without the thread's faults the stream cannot verify residency by touching or trust windows
            trustStreakNeeded = MAX_TRUST_STREAK;
            return adviseSmallFallback(isFirstStreamWindow);
        }
        long sum = 0;
        int touchedCols = 0;
        // firstCi was just verified by mincore(2); start fault checks at the 2nd published column
        int nextCheck = 2;
        for (int ci = firstCi; ci <= lastCi; ci++) {
            final int columnType = columnTypes.getQuick(ci);
            final long pageAddress = frame.getPageAddress(ci);
            final long pageSize = frame.getPageSize(ci);
            boolean touched = false;
            if (ColumnType.isVarSize(columnType)) {
                final long auxAddress = frame.getAuxPageAddress(ci);
                final long auxSize = frame.getAuxPageSize(ci);
                if (auxAddress == 0 || auxSize <= 0) {
                    continue;
                }
                final ColumnTypeDriver driver = ColumnType.getDriver(columnType);
                final long auxLo = driver.getAuxVectorOffset(0);
                if (auxSize > auxLo) {
                    sum += ff.touchPages(auxAddress + auxLo, auxSize - auxLo);
                    touched = true;
                }
                if (pageAddress != 0 && pageSize > 0) {
                    final long dataLo = dataOffset(driver, auxAddress, auxSize, pageSize, 0);
                    if (dataLo >= 0 && pageSize > dataLo) {
                        sum += ff.touchPages(pageAddress + dataLo, pageSize - dataLo);
                        touched = true;
                    }
                }
            } else if (pageAddress != 0 && pageSize > 0) {
                final int size = ColumnType.sizeOf(columnType);
                final long hi = Math.min(pageSize, frameRows * size);
                if (hi > 0) {
                    sum += ff.touchPages(pageAddress, hi);
                    touched = true;
                }
            }
            if (!touched) {
                continue;
            }
            touchedCols++;
            if (touchedCols == nextCheck || ci == lastCi) {
                if (ff.getThreadMajorFaults() != startFaults) {
                    touchSink += sum;
                    final long advised = adviseSmallColumnsFrom(ci + 1);
                    auxAdvisedLo = 0;
                    windowLo = 0;
                    hasMissingPages = true;
                    coldRun = Math.min(MAX_COLD_RUN, coldRun + 1);
                    uncheckedWindows = (1 << coldRun) - 1;
                    countCheckedWindow(true);
                    return advised;
                }
                nextCheck = nextCheck < WIDE_PROBE_FAULT_STRIDE
                        ? nextCheck * 2
                        : nextCheck + WIDE_PROBE_FAULT_STRIDE;
            }
        }
        touchSink += sum;
        auxAdvisedLo = 0;
        windowLo = 0;
        hasMissingPages = false;
        coldRun = 0;
        countCheckedWindow(true);
        return 0;
    }

    // Reads the frame's rows [rowLo, rowHi) forward, a byte of each page of their values, aux
    // entries and data, as adviseRows() would ask for them; returns the sum of the bytes it loaded.
    private long readRows(long rowLo, long rowHi) {
        long sum = 0;
        for (int ci = 0, n = columnTypes.size(); ci < n; ci++) {
            final int columnType = columnTypes.getQuick(ci);
            final long pageAddress = frame.getPageAddress(ci);
            final long pageSize = frame.getPageSize(ci);
            if (ColumnType.isVarSize(columnType)) {
                final long auxAddress = frame.getAuxPageAddress(ci);
                final long auxSize = frame.getAuxPageSize(ci);
                // a column top publishes no aux entries: the frame stores nothing for it
                if (auxAddress == 0 || auxSize <= 0) {
                    continue;
                }
                final ColumnTypeDriver driver = ColumnType.getDriver(columnType);
                final long auxLo = driver.getAuxVectorOffset(rowLo);
                final long auxHi = rowHi < frameRows ? Math.min(auxSize, driver.getAuxVectorOffset(rowHi)) : auxSize;
                if (auxHi > auxLo) {
                    sum += ff.touchPages(auxAddress + auxLo, auxHi - auxLo);
                }
                // values that all sit inline in the aux vector leave no data
                if (pageAddress == 0 || pageSize <= 0) {
                    continue;
                }
                final long dataLo = dataOffset(driver, auxAddress, auxSize, pageSize, rowLo);
                final long dataHi = rowHi < frameRows ? dataOffset(driver, auxAddress, auxSize, pageSize, rowHi) : pageSize;
                // trustedWindowLo() trusts no window whose aux entries do not tell where its data starts
                assert dataLo > -1 && dataHi > -1;
                // rows that hold no data, NULL, empty or inline, leave nothing to read
                if (dataHi > dataLo) {
                    sum += ff.touchPages(pageAddress + dataLo, dataHi - dataLo);
                }
            } else if (pageAddress != 0 && pageSize > 0) {
                // a type without a size, or rows past the published extent, leave nothing to read
                final int size = ColumnType.sizeOf(columnType);
                final long lo = rowLo * size;
                final long hi = Math.min(pageSize, rowHi * size);
                if (hi > lo) {
                    sum += ff.touchPages(pageAddress + lo, hi - lo);
                }
            }
        }
        return sum;
    }

    // Reads the trusted window of the frame's rows [rowLo, rowHi) forward, so that what is not in
    // memory comes in as forward reads before the walk reads the rows down, then tells whether the
    // stream trusts on: whether the thread has taken no major fault since the trust started, in
    // this read or in the walk of an earlier window.
    private boolean readTrustedWindow(long rowLo, long rowHi) {
        // The OS counts the faults of each OS thread, and a stream can move to another one: a
        // parked stream resumes on any worker, see park() and resume(), and a query fiber on
        // any carrier after a yield.
        if (CARRIER.get() == trustedCarrier) {
            touchSink += readRows(rowLo, rowHi);
            if (ff.getThreadMajorFaults() == trustedMajorFaults) {
                return true;
            }
            // this window, or the walk of an earlier one, read from storage
            doubleTrustStreak();
        }
        // A stream that moved to another carrier other than through park() and resume() cannot
        // tell whether it read from storage, nor can one that went on after park() without resume().
        isTrusted = false;
        trustStreak = 0;
        return false;
    }

    // Trusts the next windows from the major faults the calling thread has taken so far.
    private void trustFromHere() {
        final long majorFaults = ff.getThreadMajorFaults();
        isTrusted = majorFaults >= 0;
        if (isTrusted) {
            trustedCarrier = CARRIER.get();
            trustedMajorFaults = majorFaults;
        } else {
            // without the thread's faults the stream cannot tell when to stop trusting
            trustStreakNeeded = MAX_TRUST_STREAK;
        }
    }

    // Where a trusted window that ends at advisedLo starts: as low as it can while no range of it
    // takes more than SMALL_FRAME_RANGE_BYTES, but holding the rows of the slice below advisedLo;
    // -1 when their data alone takes more, when the window would hold no row, the one row below
    // advisedLo taking more, or when an aux entry does not tell where the data of its row starts.
    private long trustedWindowLo(long lo) {
        final long rowHi = advisedLo;
        // A slice holds at most QwpEgressProcessorState.PAGE_FRAME_SLICE_ROWS rows, fewer than a
        // trusted window holds: no value or aux entry takes more than 32 bytes.
        assert rowHi - lo <= trustedWindowRows;
        // the rows of the slice below rowHi, none when the walk has not reached rowHi yet
        final long sliceLo = Math.min(lo, rowHi);
        long rowLo = Math.max(0, Math.min(sliceLo, rowHi - trustedWindowRows));
        if (varSizeColumns.size() > 0 && varDataBytes(rowLo, rowHi) > SMALL_FRAME_RANGE_BYTES) {
            if (varDataBytes(sliceLo, rowHi) > SMALL_FRAME_RANGE_BYTES) {
                return -1;
            }
            // the bytes fall as the window starts higher: the rows from rowLo up take more than
            // the cap, those from sliceLo up fit
            long tooLow = rowLo;
            long fits = sliceLo;
            while (fits - tooLow > 1) {
                final long mid = (tooLow + fits) >>> 1;
                if (varDataBytes(mid, rowHi) <= SMALL_FRAME_RANGE_BYTES) {
                    fits = mid;
                } else {
                    tooLow = mid;
                }
            }
            rowLo = fits;
        }
        return rowLo < rowHi ? rowLo : -1;
    }

    // The most bytes of data the frame's rows [rowLo, rowHi) take in one var-size column, or
    // Long.MAX_VALUE when an aux entry does not tell where the data of its row starts.
    private long varDataBytes(long rowLo, long rowHi) {
        long bytes = 0;
        for (int i = 0, n = varSizeColumns.size(); i < n; i++) {
            final int ci = varSizeColumns.getQuick(i);
            final long pageAddress = frame.getPageAddress(ci);
            final long pageSize = frame.getPageSize(ci);
            final long auxAddress = frame.getAuxPageAddress(ci);
            final long auxSize = frame.getAuxPageSize(ci);
            if (pageAddress != 0 && pageSize > 0 && auxAddress != 0 && auxSize > 0) {
                final ColumnTypeDriver driver = ColumnType.getDriver(columnTypes.getQuick(ci));
                final long dataLo = dataOffset(driver, auxAddress, auxSize, pageSize, rowLo);
                final long dataHi = rowHi < frameRows ? dataOffset(driver, auxAddress, auxSize, pageSize, rowHi) : pageSize;
                if (dataLo < 0 || dataHi < 0) {
                    return Long.MAX_VALUE;
                }
                bytes = Math.max(bytes, dataHi - dataLo);
            }
        }
        return bytes;
    }

    // Bytes the frame's rows [rowLo, rowHi) take over all columns, as adviseRows() asks for them:
    // values and aux entries, and the data of var-size columns. Data whose offset an aux entry
    // does not tell counts as none.
    private long windowBytes(long rowLo, long rowHi) {
        long bytes = fixedRowBytes * (rowHi - rowLo);
        for (int i = 0, n = varSizeColumns.size(); i < n; i++) {
            final int ci = varSizeColumns.getQuick(i);
            final long pageAddress = frame.getPageAddress(ci);
            final long pageSize = frame.getPageSize(ci);
            final long auxAddress = frame.getAuxPageAddress(ci);
            final long auxSize = frame.getAuxPageSize(ci);
            if (pageAddress != 0 && pageSize > 0 && auxAddress != 0 && auxSize > 0) {
                final ColumnTypeDriver driver = ColumnType.getDriver(columnTypes.getQuick(ci));
                final long dataLo = dataOffset(driver, auxAddress, auxSize, pageSize, rowLo);
                final long dataHi = rowHi < frameRows ? dataOffset(driver, auxAddress, auxSize, pageSize, rowHi) : pageSize;
                if (dataLo >= 0 && dataHi > dataLo) {
                    bytes += dataHi - dataLo;
                }
            }
        }
        return bytes;
    }

    private long windowCap(long rows) {
        final long maxRows = isWillNeedSupported ? frameRows : Math.min(frameRows, MAX_TOUCH_WINDOW_ROWS);
        return Math.max(MIN_WINDOW_ROWS, Math.min(maxRows, rows));
    }
}

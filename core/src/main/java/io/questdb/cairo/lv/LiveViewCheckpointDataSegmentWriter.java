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

package io.questdb.cairo.lv;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.cairo.vm.api.MemoryARW;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Transient;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;

/**
 * Packs encoded checkpoint state pages into one immutable, version-named data
 * segment. The file contains payload bytes only: all framing is held by
 * checksummed {@link LiveViewCheckpointStatePageRef metadata references}, and no
 * production CRC is calculated over data bytes.
 * <p>
 * A segment can also be {@link #ofStaged staged}: its pages then stay in native memory and
 * never get a file of their own. A publication {@link #appendStaged copies} them into the
 * segment it writes, or {@link #discard()} frees them.
 */
public class LiveViewCheckpointDataSegmentWriter implements Closeable {
    /**
     * What every reference to a page of a staged segment names until the pages land in a
     * file. It is neither an id a file can have nor the null reference's.
     */
    public static final long STAGED_SEGMENT_ID = LiveViewCheckpointStatePageRef.NULL_SEGMENT_ID - 1;
    private static final long PAGE_SIZE = 64 * 1024;
    private final Path checkpointsDirCopy = new Path();
    private final int commitMode;
    private final FilesFacade ff;
    private final MemoryMARW fileMem = Vm.getCMARWInstance();
    private final Path finalPath = new Path();
    private final Path tmpPath = new Path();
    private boolean isOpen;
    // Where the open segment's pages go: fileMem, or stagedMem for a staged segment.
    private MemoryARW mem = fileMem;
    private long pageOffset = -1;
    private long segmentId = -1;
    // Created by the first staged segment, which most writers never open.
    private MemoryCARWImpl stagedMem;

    public LiveViewCheckpointDataSegmentWriter(@NotNull CairoConfiguration configuration) {
        commitMode = configuration.getCommitMode();
        ff = configuration.getFilesFacade();
    }

    /**
     * Address of a payload range this segment already holds. A repair capture
     * compares one boundary's freshly encoded state against the page a lower
     * boundary of the same capture wrote, and this is the only way to read it:
     * the segment is still a temporary file with no final name and no reader.
     */
    public long addressOfPage(long offset, int length) {
        ensureOpen();
        if (offset < 0 || length <= 0 || offset > mem.getAppendOffset() - length) {
            throw CairoException.critical(0)
                    .put("live view checkpoint data page range outside the open segment")
                    .put(" [offset=").put(offset)
                    .put(", length=").put(length)
                    .put(", appendOffset=").put(mem.getAppendOffset())
                    .put(']');
        }
        return mem.addressOf(offset);
    }

    /**
     * Copies every page of {@code staged} to the start of this still empty segment, so each
     * page keeps its offset and its references need this segment's id alone.
     */
    public void appendStaged(@NotNull LiveViewCheckpointDataSegmentWriter staged) {
        assert staged.isStaged() && staged.pageOffset == -1 : "no complete staged segment to append";
        assert isEmpty() && pageOffset == -1 : "staged pages must keep their offsets";
        final long length = staged.mem.getAppendOffset();
        mem.putBlockOfBytes(staged.mem.addressOf(0), length);
    }

    /**
     * Starts a payload at the current append offset. Calls must be paired with
     * {@link #endPage}.
     */
    public MemoryA beginPage() {
        ensureOpen();
        if (pageOffset != -1) {
            throw CairoException.critical(0)
                    .put("previous live view checkpoint data page must be ended before starting a new one");
        }
        pageOffset = mem.getAppendOffset();
        return mem;
    }

    @Override
    public void close() {
        Misc.free(fileMem);
        Misc.free(stagedMem);
        Misc.free(tmpPath);
        Misc.free(finalPath);
        Misc.free(checkpointsDirCopy);
        reset();
    }

    /**
     * Syncs, closes, and renames the non-empty temporary segment. The final name
     * must not already exist: segment ids are monotonic and published files are
     * immutable.
     *
     * @return the exact published file length
     */
    public long commit() {
        ensureOpen();
        if (isStaged()) {
            throw CairoException.critical(0).put("staged live view checkpoint data segment has no file to commit");
        }
        if (pageOffset != -1) {
            throw CairoException.critical(0).put("live view checkpoint data page in progress at commit");
        }
        final long fileLength = fileMem.getAppendOffset();
        if (fileLength <= 0) {
            throw CairoException.critical(0).put("cannot publish empty live view checkpoint data segment");
        }
        if (commitMode != CommitMode.NOSYNC) {
            fileMem.sync(commitMode == CommitMode.ASYNC);
        }
        fileMem.close(true, Vm.TRUNCATE_TO_POINTER);
        // The close shrinks the file to the bytes written, but it ignores a refused truncate
        // (Vm.bestEffortTruncate). The data segment reader accepts only the exact length the
        // catalogue records, so publishing the longer file would seal a root no restore can read.
        final long actualLength = ff.length(tmpPath.$());
        if (actualLength != fileLength) {
            final long failedSegmentId = segmentId;
            ff.removeQuiet(tmpPath.$());
            reset();
            throw CairoException.critical(0)
                    .put("could not truncate live view checkpoint data segment to its written length, segmentId=")
                    .put(failedSegmentId)
                    .put(", expected=")
                    .put(fileLength)
                    .put(", actual=")
                    .put(actualLength);
        }

        LiveViewCheckpointLayout.dataSegmentPath(finalPath, checkpointsDirCopy, segmentId);
        if (ff.exists(finalPath.$())) {
            final long duplicateId = segmentId;
            reset();
            throw CairoException.critical(0)
                    .put("live view checkpoint data segment id already published, segmentId=")
                    .put(duplicateId);
        }
        final int renameResult = ff.rename(tmpPath.$(), finalPath.$());
        if (renameResult != Files.FILES_RENAME_OK) {
            final int errno = ff.errno();
            final long failedSegmentId = segmentId;
            reset();
            throw CairoException.critical(errno)
                    .put("could not rename live view checkpoint data segment, segmentId=")
                    .put(failedSegmentId)
                    .put(", renameResult=")
                    .put(renameResult);
        }
        reset();
        return fileLength;
    }

    /**
     * Closes and unlinks the temporary segment without publishing it. A seal
     * whose functions all shared their pages with the previous boundary writes
     * no payload at all, and an empty segment cannot be published: the format
     * has no representation for a zero-length data file, and nothing would
     * reference it. A staged segment frees its memory, which may hold a page in
     * progress: the allocation that failed the page leaves it that way.
     */
    public void discard() {
        if (!isOpen) {
            return;
        }
        if (isStaged()) {
            stagedMem.close();
            stagedMem.setMemoryTracker(null);
        } else {
            fileMem.close(false);
            ff.removeQuiet(tmpPath.$());
        }
        reset();
    }

    /**
     * Finishes the current payload and fills its metadata reference.
     */
    public void endPage(
            @NotNull LiveViewCheckpointStatePageRef out,
            int decodedLength,
            int pageKind,
            int codec,
            int rowCount,
            int flags
    ) {
        ensureOpen();
        if (pageOffset == -1) {
            throw CairoException.critical(0).put("no live view checkpoint data page in progress");
        }
        final long storedLength = mem.getAppendOffset() - pageOffset;
        if (storedLength <= 0 || storedLength > Integer.MAX_VALUE) {
            throw CairoException.critical(0)
                    .put("live view checkpoint data page size out of range, bytes=")
                    .put(storedLength);
        }
        if (decodedLength < 0 || pageKind < 0 || codec < 0 || rowCount < 0) {
            throw CairoException.critical(0)
                    .put("negative live view checkpoint data page metadata")
                    .put(" [decodedLength=").put(decodedLength)
                    .put(", pageKind=").put(pageKind)
                    .put(", codec=").put(codec)
                    .put(", rowCount=").put(rowCount)
                    .put(']');
        }
        out.of(segmentId, pageOffset, (int) storedLength, decodedLength, pageKind, codec, rowCount, flags);
        pageOffset = -1;
    }

    /**
     * @return the id of the open segment, which every page reference this writer
     * mints carries
     */
    public long getSegmentId() {
        ensureOpen();
        return segmentId;
    }

    /**
     * @return true when the open segment holds no payload yet
     */
    public boolean isEmpty() {
        ensureOpen();
        return mem.getAppendOffset() == 0;
    }

    /**
     * Opens {@code data/d.<segmentId>.tmp}. A stale temp file may be overwritten,
     * but an existing final file is rejected so an id can never be reused.
     */
    public void of(@Transient @NotNull Path checkpointsDir, long segmentId) {
        if (isOpen) {
            throw CairoException.critical(0).put("live view checkpoint data segment writer already open");
        }
        if (segmentId < 0) {
            throw CairoException.critical(0)
                    .put("live view checkpoint data segment id must be non-negative, was ")
                    .put(segmentId);
        }
        LiveViewCheckpointLayout.dataSegmentPath(finalPath, checkpointsDir, segmentId);
        if (ff.exists(finalPath.$())) {
            throw CairoException.critical(0)
                    .put("live view checkpoint data segment id already published, segmentId=")
                    .put(segmentId);
        }
        checkpointsDirCopy.of(checkpointsDir);
        LiveViewCheckpointLayout.dataSegmentTmpPath(tmpPath, checkpointsDir, segmentId);
        fileMem.of(
                ff,
                tmpPath.$(),
                PAGE_SIZE,
                -1,
                MemoryTag.MMAP_DEFAULT,
                CairoConfiguration.O_NONE,
                Files.POSIX_MADV_SEQUENTIAL
        );
        this.segmentId = segmentId;
        this.pageOffset = -1;
        this.isOpen = true;
    }

    /**
     * Opens a segment that lives in native memory alone, charged to {@code memoryTracker}
     * when there is one. Its pages read and end like a file's; only the id their references
     * name is {@link #STAGED_SEGMENT_ID}.
     */
    public void ofStaged(@Nullable MemoryTracker memoryTracker) {
        if (isOpen) {
            throw CairoException.critical(0).put("live view checkpoint data segment writer already open");
        }
        if (stagedMem == null) {
            stagedMem = new MemoryCARWImpl(PAGE_SIZE, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
        }
        stagedMem.setMemoryTracker(memoryTracker);
        mem = stagedMem;
        segmentId = STAGED_SEGMENT_ID;
        pageOffset = -1;
        isOpen = true;
    }

    private void ensureOpen() {
        if (!isOpen) {
            throw CairoException.critical(0).put("live view checkpoint data segment writer is not open");
        }
    }

    private boolean isStaged() {
        return mem == stagedMem;
    }

    private void reset() {
        isOpen = false;
        mem = fileMem;
        pageOffset = -1;
        segmentId = -1;
    }
}

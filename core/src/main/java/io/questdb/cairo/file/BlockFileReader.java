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

package io.questdb.cairo.file;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cairo.vm.MemoryCMRImpl;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.std.BinarySequence;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;

import java.io.Closeable;

import static io.questdb.cairo.file.BlockFileUtils.*;

public class BlockFileReader implements Closeable {
    private final BlockCursor blockCursor = new BlockCursor();
    private final @NotNull MillisecondClock clock;
    private final FilesFacade ff;
    private final long spinLockTimeoutMs;
    private MemoryCMR file;
    private MemoryCR memory;

    public BlockFileReader(CairoConfiguration configuration) {
        this(configuration.getFilesFacade(), configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
    }

    public BlockFileReader(FilesFacade ff, @NotNull MillisecondClock clock, long spinLockTimeoutMs) {
        this.ff = ff;
        this.clock = clock;
        this.spinLockTimeoutMs = spinLockTimeoutMs;
    }

    @Override
    public void close() {
        Misc.free(memory);
        Misc.free(file);
    }

    public BlockCursor getCursor() {
        long regionLength;
        long deadline = clock.getTicks() + spinLockTimeoutMs;
        long currentVersion;
        while (true) {
            currentVersion = getVersionVolatile();
            final long regionOffset = HEADER_SIZE + file.getLong(getRegionOffsetOffset(currentVersion));
            regionLength = file.getLong(getRegionLengthOffset(currentVersion));
            if (regionOffset + regionLength > file.size()) {
                file.extend(regionOffset + regionLength);
            }

            final long fileBaseAddress = file.getPageAddress(0);
            final long memoryBaseAddress = memory.resize(regionLength);
            Vect.memcpy(memoryBaseAddress, fileBaseAddress + regionOffset, regionLength);

            if (currentVersion == getVersionVolatile()) {
                break;
            }

            if (clock.getTicks() > deadline) {
                throw CairoException.critical(0)
                        .put("block file read timeout [timeout=")
                        .put(spinLockTimeoutMs)
                        .put("ms, fd=")
                        .put(file.getFd())
                        .put(']');
            }
            Os.pause();
        }

        final long memoryBaseAddress = memory.getPageAddress(0);
        final long checksumAddress = memoryBaseAddress + REGION_HEADER_SIZE + REGION_BLOCK_COUNT_OFFSET;
        final long checksumSize = regionLength - REGION_HEADER_SIZE - REGION_BLOCK_COUNT_OFFSET;
        final int checksum = checksum(checksumAddress, checksumSize);
        final int expectedChecksum = memory.getInt(REGION_CHECKSUM_OFFSET);

        // Compare actual checksum with the one from the region header to detect file corruption on reads.
        if (checksum != expectedChecksum) {
            throw CairoException.critical(0)
                    .put("block file checksum mismatch [expected=")
                    .put(expectedChecksum)
                    .put(", actual=")
                    .put(checksum)
                    .put(", fd=")
                    .put(file.getFd())
                    .put(']');
        }

        final int blockCount = memory.getInt(REGION_BLOCK_COUNT_OFFSET);
        assert blockCount > 0;
        final long blocksLength = regionLength - REGION_HEADER_SIZE;
        blockCursor.of(currentVersion, blockCount, REGION_HEADER_SIZE, blocksLength);
        return blockCursor;
    }

    public void of(@Transient LPSZ path) {
        open(path, false);
    }

    /**
     * Opens the file as {@link #of(LPSZ)} does, but returns false, leaving the reader closed, when the file holds no
     * committed block yet: a writer's first {@link BlockFileWriter#of(LPSZ)} creates the file empty, extends it, and
     * publishes the first version only at its commit. Throws in every case that {@link #of(LPSZ)} throws in, a file
     * shorter than its header included, since no writer leaves one.
     */
    public boolean ofCommitted(@Transient LPSZ path) {
        return open(path, true);
    }

    private long getVersionVolatile() {
        return Unsafe.getLongVolatile(file.getPageAddress(0) + HEADER_VERSION_OFFSET);
    }

    private boolean open(@Transient LPSZ path, boolean isUncommittedAllowed) {
        close();
        final long pageSize = ff.getPageSize();
        if (!ff.exists(path)) {
            throw CairoException.fileNotFound()
                    .put("cannot open block file [path=")
                    .put(path)
                    .put(']');
        }

        long fileLen = ff.length(path);
        if (fileLen == 0 && isUncommittedAllowed) {
            return false;
        }
        if (fileLen < HEADER_SIZE) {
            throw CairoException.critical(0)
                    .put("block file too small [expected=").put(HEADER_SIZE)
                    .put(", actual=").put(fileLen)
                    .put(", path=").put(path)
                    .put(']');
        }

        if (file == null) {
            file = new MemoryCMRImpl();
        }
        file.of(ff, path, pageSize, fileLen, MemoryTag.MMAP_DEFAULT);
        try {
            final long version = getVersionVolatile();
            if (version == 0) {
                if (isUncommittedAllowed) {
                    close();
                    return false;
                }
                throw CairoException.critical(0)
                        .put("cannot read block file, expected at least 1 commited data block [path=")
                        .put(path)
                        .put(']');
            }

            if (memory == null) {
                memory = new MemoryCARWImpl(pageSize, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
            }
        } catch (Throwable th) {
            close();
            throw th;
        }
        return true;
    }

    public class BlockCursor {
        private final Block block = new Block();
        private int blockCount;
        private long blocksLimit;
        private long currentBlockOffset;
        private long regionVersion;

        public long getRegionVersion() {
            return regionVersion;
        }

        public boolean hasNext() {
            if (blockCount > 0 && currentBlockOffset < blocksLimit) {
                final int blockLength = memory.getInt(currentBlockOffset + BLOCK_LENGTH_OFFSET);
                return blockLength > 0 && currentBlockOffset + blockLength <= blocksLimit;
            }
            return false;
        }

        public ReadableBlock next() {
            final int blockLength = memory.getInt(currentBlockOffset + BLOCK_LENGTH_OFFSET);
            final int type = memory.getInt(currentBlockOffset + BLOCK_TYPE_OFFSET);

            block.of(blockLength, type, currentBlockOffset);
            currentBlockOffset += blockLength;
            blockCount -= 1;

            return block;
        }

        public void of(long regionVersion, int blockCount, long blocksOffset, long blocksLength) {
            this.regionVersion = regionVersion;
            this.blockCount = blockCount;
            this.blocksLimit = blocksOffset + blocksLength;
            this.currentBlockOffset = blocksOffset;
        }

        private class Block implements ReadableBlock {
            private int length;
            private long payloadOffset;
            private int type;

            @Override
            public long addressOf(long offset) {
                return memory.addressOf(payloadOffset + offset);
            }

            @Override
            public BinarySequence getBin(long offset) {
                return memory.getBin(payloadOffset + offset);
            }

            @Override
            public boolean getBool(long offset) {
                assert isInPayload(offset, Byte.BYTES);
                return memory.getBool(payloadOffset + offset);
            }

            @Override
            public byte getByte(long offset) {
                assert isInPayload(offset, Byte.BYTES);
                return memory.getByte(payloadOffset + offset);
            }

            @Override
            public char getChar(long offset) {
                assert isInPayload(offset, Character.BYTES);
                return memory.getChar(payloadOffset + offset);
            }

            @Override
            public double getDouble(long offset) {
                assert isInPayload(offset, Double.BYTES);
                return memory.getDouble(payloadOffset + offset);
            }

            @Override
            public float getFloat(long offset) {
                assert isInPayload(offset, Float.BYTES);
                return memory.getFloat(payloadOffset + offset);
            }

            @Override
            public int getInt(long offset) {
                assert isInPayload(offset, Integer.BYTES);
                return memory.getInt(payloadOffset + offset);
            }

            @Override
            public long getLong(long offset) {
                assert isInPayload(offset, Long.BYTES);
                return memory.getLong(payloadOffset + offset);
            }

            @Override
            public short getShort(long offset) {
                assert isInPayload(offset, Short.BYTES);
                return memory.getShort(payloadOffset + offset);
            }

            @Override
            public CharSequence getStr(long offset) {
                assert isInPayload(offset, Integer.BYTES);
                return memory.getStrA(payloadOffset + offset);
            }

            @Override
            public Utf8Sequence getVarchar(long offset) {
                return VarcharTypeDriver.getPlainValue(memory, payloadOffset + offset);
            }

            @Override
            public long length() {
                return length;
            }

            public void of(int blockLength, int type, long blockOffset) {
                this.length = blockLength - BLOCK_HEADER_SIZE;
                this.type = type;
                this.payloadOffset = blockOffset + BLOCK_HEADER_SIZE;
            }

            @Override
            public int type() {
                return type;
            }

            private boolean isInPayload(long offset, int size) {
                return offset >= 0 && offset + size <= length;
            }
        }
    }
}

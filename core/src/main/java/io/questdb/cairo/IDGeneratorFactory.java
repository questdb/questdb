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

import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;

public class IDGeneratorFactory {

    public static IDGenerator newIDGenerator(CairoConfiguration configuration, String uniqueIdFileName, int step) {
        if (configuration.getCommitMode() == CommitMode.NOSYNC) {
            return new NoSyncIDGenerator(configuration, uniqueIdFileName);
        } else {
            return new SyncIDGenerator(configuration, uniqueIdFileName, step);
        }
    }

    public static abstract class AbstractIDGenerator implements IDGenerator {
        protected final CairoConfiguration configuration;
        protected final String uniqueIdFileName;
        protected final long uniqueIdMemSize;
        protected long uniqueIdFd = -1;
        // the current ID is consumed by other threads, and we need to make sure
        // memory address is visible to them
        protected volatile long uniqueIdMem = 0;

        public AbstractIDGenerator(CairoConfiguration configuration, String uniqueIdFileName) {
            this.configuration = configuration;
            this.uniqueIdFileName = uniqueIdFileName;
            this.uniqueIdMemSize = Files.PAGE_SIZE;
        }

        @Override
        public void close() {
            final FilesFacade ff = configuration.getFilesFacade();
            if (uniqueIdMem != 0) {
                ff.munmap(uniqueIdMem, uniqueIdMemSize, MemoryTag.MMAP_DEFAULT);
                uniqueIdMem = 0;
            }
            if (ff.close(uniqueIdFd)) {
                uniqueIdFd = -1;
            }
        }

        @Override
        public long getCurrentId() {
            assert uniqueIdMem != 0;
            return Unsafe.getLong(uniqueIdMem);
        }

        @Override
        public void open(Path path) {
            close();
            if (path == null) {
                path = Path.getThreadLocal(configuration.getDbRoot());
            }
            final int rootLen = path.size();
            try {
                path.concat(uniqueIdFileName);
                final FilesFacade ff = configuration.getFilesFacade();
                uniqueIdFd = TableUtils.openFileRWOrFail(ff, path.$(), configuration.getWriterFileOpenOpts());
                uniqueIdMem = TableUtils.mapRW(ff, uniqueIdFd, uniqueIdMemSize, MemoryTag.MMAP_DEFAULT);
            } catch (Throwable th) {
                close();
                throw th;
            } finally {
                path.trimTo(rootLen);
            }
        }

        // This is not thread safe way to reset the id back to 0
        // It is useful for testing only
        @Override
        public void reset() {
            Unsafe.putLong(uniqueIdMem, 0);
        }
    }

    static class NoSyncIDGenerator extends AbstractIDGenerator {
        public NoSyncIDGenerator(CairoConfiguration configuration, String uniqueIdFileName) {
            super(configuration, uniqueIdFileName);
        }

        @Override
        public void ensureAtLeast(long minId) {
            final long mem = uniqueIdMem;
            if (mem == 0) {
                return;
            }
            long x = Unsafe.getLongVolatile(mem);
            while (x < minId) {
                final long prev = Os.compareAndSwap(mem, x, minId);
                if (prev == x) {
                    return;
                }
                x = prev;
            }
        }

        @Override
        public long getNextId() {
            long next;
            long x = getCurrentId();
            do {
                next = x;
                x = Os.compareAndSwap(uniqueIdMem, next, next + 1);
            } while (next != x);
            return next + 1;
        }

        @Override
        public void resync() {
            // Reads directly from the shared mapping on every call; no cached batch to discard.
        }
    }

    static class SyncIDGenerator extends AbstractIDGenerator {
        private final int step;
        private long base;
        private long end;

        public SyncIDGenerator(CairoConfiguration configuration, String uniqueIdFileName, int step) {
            super(configuration, uniqueIdFileName);
            this.step = step;
        }

        @Override
        public synchronized void close() {
            super.close();
        }

        @Override
        public synchronized void ensureAtLeast(long minId) {
            final long mem = uniqueIdMem;
            if (mem == 0) {
                return;
            }
            long fileId = Unsafe.getLongVolatile(mem);
            long target = Math.max(Math.max(end, fileId), minId);
            boolean hasWrittenFile = false;
            while (fileId < target) {
                final long prev = Os.compareAndSwap(mem, fileId, target);
                if (prev == fileId) {
                    hasWrittenFile = true;
                    break;
                }
                fileId = prev;
                target = Math.max(target, fileId);
            }
            if (hasWrittenFile) {
                configuration.getFilesFacade().msync(mem, uniqueIdMemSize, configuration.getCommitMode() == CommitMode.ASYNC);
            }
            if (target > end) {
                // Never merge externally claimed or floored ids into this generator's cached
                // (base, end] batch: advance base together with end.
                end = target;
                base = target;
            } else if (base < minId) {
                base = minId;
            }
        }

        @Override
        public synchronized long getCurrentId() {
            final long mem = uniqueIdMem;
            if (mem != 0) {
                final long fileId = Unsafe.getLongVolatile(mem);
                if (fileId > end) {
                    return fileId;
                }
            }
            return base;
        }

        @Override
        public synchronized long getNextId() {
            final long next = base + 1;
            if (next <= end) {
                // hotPath
                base = next;
                return next;
            }

            // Allocate the new batch from the persisted watermark, not only the one cached at
            // open(). The file is not private to this generator: replication advances a replica's
            // _wal_index.d with ids the primary allocated, while this generator may have opened it
            // when it still read 0. After a promotion a cached watermark would reissue ids the old
            // primary used: the promoted node writes into a WAL directory that still exists on its
            // peer, its wal lock is refused, and replication stalls. The non-batching generator
            // re-reads the mapping on every call; taking the larger value gives the same guarantee.
            final long mem = uniqueIdMem;
            long fileId = Unsafe.getLongVolatile(mem);
            long newEnd;
            while (true) {
                newEnd = Math.max(end, fileId) + step;
                final long prev = Os.compareAndSwap(mem, fileId, newEnd);
                if (prev == fileId) {
                    break;
                }
                fileId = prev;
            }
            configuration.getFilesFacade().msync(mem, uniqueIdMemSize, configuration.getCommitMode() == CommitMode.ASYNC);
            end = newEnd;
            base = newEnd - step + 1;
            return base;
        }

        @Override
        public synchronized void open(Path path) {
            super.open(path);
            end = super.getCurrentId();
            base = end;
        }

        @Override
        public synchronized void reset() {
            if (uniqueIdMem != 0) {
                super.reset();
            }
            end = 0;
            base = 0;
        }

        @Override
        public synchronized void resync() {
            final long mem = uniqueIdMem;
            if (mem != 0) {
                // Discard any cached batch so the next getNextId() allocates strictly above every
                // id persisted to the mapping, even when an external writer's monotonic max update
                // did not exceed the previously pre-allocated batch ceiling.
                final long fileId = Unsafe.getLongVolatile(mem);
                if (fileId > end) {
                    end = fileId;
                }
                base = end;
            }
        }
    }
}

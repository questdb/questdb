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

package io.questdb.std;

import io.questdb.cairo.CairoException;
import io.questdb.log.Log;
import io.questdb.std.ex.FatalError;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.MutableUtf8Sink;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.File;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.net.URL;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

public final class Files {
    // The default varies across kernel versions and distros, so we use the same value as for vm.max_map_count.
    public static final long DEFAULT_FILE_LIMIT = 65536;
    public static final long DEFAULT_MAP_COUNT_LIMIT = 65536;
    /**
     * The alignment of the file offset, the length and the buffer address of reads through {@link #openRODirect}. Direct
     * IO requires a multiple of the logical block size of the device, which is 512 bytes or 4 KiB on common disks and
     * SSDs: 4096 is a multiple of both.
     */
    public static final int DIRECT_IO_ALIGNMENT = 4096;
    public static final int DT_DIR = 4;
    public static final int DT_FILE = 8;
    public static final int DT_LNK = 10; // soft link
    public static final int DT_UNKNOWN = 0;
    public static final int FILES_RENAME_ERR_EXDEV = 1;
    public static final int FILES_RENAME_ERR_OTHER = 2;
    public static final int FILES_RENAME_OK = 0;
    // Linux MADV_HUGEPAGE hint for Transparent Huge Pages on large read-only mappings; -1 off Linux.
    public static final int MADV_HUGEPAGE;
    // Largest single request madviseWillNeed() sends. Linux reads at most max(read_ahead_kb,
    // max_sectors_kb) of one MADV_WILLNEED request and drops the rest without an error, so a
    // larger range goes out in pieces of the kernel's default readahead size, which every
    // device honours in full.
    public static final long MADV_WILLNEED_REQUEST_SIZE = 128 * 1024;
    public static final int MAP_RO = 1;
    public static final int MAP_RW = 2;
    public static final int NFS_MAGIC = 0x6969;
    public static final long PAGE_SIZE;
    public static final int POSIX_FADV_RANDOM;
    public static final int POSIX_FADV_SEQUENTIAL;
    public static final int POSIX_MADV_DONTNEED;
    // Pre-fault pages for writing. Linux 5.14+. On older kernels, madvise() returns
    // EINVAL which the caller ignores, so using this flag is safe on any kernel version.
    public static final int POSIX_MADV_POPULATE_WRITE;
    // Apart from obvious random read use case, MADV_RANDOM/FADV_RANDOM should be used for write-only
    // append-only files. Otherwise, OS starts reading adjacent pages under memory pressure generating
    // wasted disk read ops.
    public static final int POSIX_MADV_RANDOM;
    public static final int POSIX_MADV_SEQUENTIAL;
    public static final char SEPARATOR;
    // sync_file_range(2) flags (Linux). Values are part of the stable kernel ABI.
    // WAIT_AFTER: wait for the range's writeback, including any already in flight, to reach the device cache.
    public static final int SYNC_FILE_RANGE_WAIT_AFTER = 4;
    // WRITE: start writeback of the range's dirty pages to the device and return (no device cache flush).
    public static final int SYNC_FILE_RANGE_WRITE = 2;
    // https://github.com/torvalds/linux/blob/e2f48c48090dea172c0c571101041de64634dae5/include/uapi/linux/magic.h#L18
    public static final int TMPFS_MAGIC = 0x01021994;
    public static final Charset UTF_8;
    public static final int WINDOWS_ERROR_FILE_EXISTS = 0x50;
    // MADV_WILLNEED in the Linux UAPI (include/uapi/asm-generic/mman-common.h), the same on every
    // architecture QuestDB ships. libquestdb has no getter for it; madvise0 passes it through.
    private static final int MADV_WILLNEED_LINUX = 3;
    // MADV_HUGEPAGE in the Linux UAPI (include/uapi/asm-generic/mman-common.h), identical on
    // x86-64 and aarch64. Used as a fallback when running with a prebuilt libquestdb.so that
    // predates getMadvHugepage().
    private static final int MADV_HUGEPAGE_LINUX = 14;
    // The OS page, the unit the OS reads a mapping in. PAGE_SIZE aligns where a mapping starts:
    // on Windows it is the 64 KiB allocation granularity, sixteen 4 KiB pages.
    private static final long OS_PAGE_SIZE = Unsafe.getUnsafe().pageSize();
    private static final int VIRTIO_FS_MAGIC = 0x6a656a63;
    private static final FdCache fdCache = new FdCache();
    private static final MmapCache mmapCache = MmapCache.INSTANCE;
    public static boolean ASYNC_MUNMAP_ENABLED = false;
    public static boolean FS_CACHE_ENABLED = true;

    // Maximum recursion depth when deleting the database directory.
    // Recursion starts at depth 0 for the root directory (e.g., "db").
    // A value of 5 allows recursing through 5 subdirectory levels beneath the root
    // (i.e., depths 0-4 are allowed, depth 5 triggers the limit).
    // Example structures within the allowed depth:
    //   db/tableDir/partitionDir
    //   db/tableDir/wal/segmentDir
    //   db/.download/tableDir/wal/segmentDir
    public static int RMDIR_MAX_DEPTH = 5;

    // To be set in tests to check every call for using OPEN file descriptor
    public static boolean VIRTIO_FS_DETECTED = false;

    private Files() {
        // Prevent construction.
    }

    public static boolean allocate(long fd, long size) {
        return allocate(toOsFd(fd), size);
    }

    /**
     * Grows the file to {@code size} bytes, allocating only from {@code allocatedSize}: the caller knows the file
     * already holds that many bytes. Growing a file from offset 0 is not free over the part already allocated - XFS
     * opens a transaction for every extent in the range - so a caller that tracks its file's length should grow it
     * this way rather than with {@link #allocate(long, long)}.
     */
    public static boolean allocate(long fd, long allocatedSize, long size) {
        return allocateRange(toOsFd(fd), allocatedSize, size);
    }

    public static long append(long fd, long address, long len) {
        return append(toOsFd(fd), address, len);
    }

    public static long ceilPageSize(long size) {
        return ((size + PAGE_SIZE - 1) / PAGE_SIZE) * PAGE_SIZE;
    }

    public static int close(long fd) {
        // do not close `stdin` and `stdout`
        if (fd > 0 && toOsFd(fd) > 2) {
            return fdCache.close(fd);
        }
        // failed to close
        return -1;
    }

    public static int closeDetached(int osFd) {
        return close0(osFd);
    }

    public static int copy(LPSZ from, LPSZ to) {
        return copy(from.ptr(), to.ptr());
    }

    public static long copyData(long srcFd, long destFd, long offsetSrc, long length) {
        return copyData(toOsFd(srcFd), toOsFd(destFd), offsetSrc, length);
    }

    public static long copyDataToOffset(long srcFd, long destFd, long offsetSrc, long offsetDest, long length) {
        return copyDataToOffset(toOsFd(srcFd), toOsFd(destFd), offsetSrc, offsetDest, length);
    }

    public static long createUniqueFd(int fd) {
        if (fd != -1) {
            return fdCache.createUniqueFdNonCached(fd);
        }
        return fd;
    }

    public static int detach(long fd) {
        int osFd = toOsFd(fd);
        // do not detach `stdin` and `stdout`
        if (osFd > 1) {
            fdCache.detach(fd);
            return osFd;
        }
        return -1;
    }

    public static boolean exists(long fd) {
        return exists(toOsFd(fd));
    }

    public static boolean exists(LPSZ lpsz) {
        return lpsz != null && exists0(lpsz.ptr());
    }

    public static void fadvise(long fd, long offset, long len, int advise) {
        if (Os.isLinux()) {
            fadvise0(toOsFd(fd), offset, len, advise);
        }
    }

    public native static void findClose(long findPtr);

    public static long findFirst(LPSZ lpsz) {
        return findFirst(lpsz.ptr());
    }

    public native static long findName(long findPtr);

    public native static int findNext(long findPtr);

    /**
     * The path of the file {@code fd} is open on, or null where the OS cannot tell: off Linux, macOS and Windows
     * (see {@link #isPathLookupSupported()}), or for a descriptor of no file. A deleted file keeps the path it had
     * on Linux and has none on macOS. Linux reads {@code /proc}, macOS and Windows ask the OS through libquestdbr.
     * It allocates, so it is for failure paths.
     */
    public static @Nullable String findPathOfFd(long fd) {
        try {
            if (Os.isLinux()) {
                return stripDeleted(java.nio.file.Files.readSymbolicLink(java.nio.file.Path.of("/proc/self/fd/" + toOsFd(fd))).toString());
            }
            if (Os.isOSX() || Os.isWindows()) {
                return findPathOfFd0(toOsFd(fd));
            }
        } catch (Throwable th) {
            // the caller is failing already: no path rather than a second failure in place of the first
        }
        return null;
    }

    /**
     * The path of the file mapped at {@code address}, anywhere in the mapping, or null where the OS cannot tell: off
     * Linux, macOS and Windows (see {@link #isPathLookupSupported()}), or for an address that maps no file. A deleted
     * file keeps the path it had on Linux and has none on macOS. Linux reads {@code /proc}, macOS and Windows ask the
     * OS through libquestdbr. It allocates, so it is for failure paths.
     */
    public static @Nullable String findPathOfMapping(long address) {
        if (Os.isOSX() || Os.isWindows()) {
            try {
                return findPathOfMapping0(address);
            } catch (Throwable th) {
                // the caller is failing already: no path rather than a second failure in place of the first
                return null;
            }
        }
        if (!Os.isLinux()) {
            return null;
        }
        try (java.io.BufferedReader reader = java.nio.file.Files.newBufferedReader(java.nio.file.Path.of("/proc/self/maps"))) {
            // start-end perms offset dev inode path
            String line;
            while ((line = reader.readLine()) != null) {
                final int dash = line.indexOf('-');
                final int space = line.indexOf(' ', dash);
                final int slash = line.indexOf('/', space);
                if (dash < 0 || space < 0 || slash < 0) {
                    continue;
                }
                final long lo = Long.parseUnsignedLong(line, 0, dash, 16);
                final long hi = Long.parseUnsignedLong(line, dash + 1, space, 16);
                if (Long.compareUnsigned(address, lo) >= 0 && Long.compareUnsigned(address, hi) < 0) {
                    return stripDeleted(line.substring(slash));
                }
            }
        } catch (Throwable th) {
            return null;
        }
        return null;
    }

    public native static int findType(long findPtr);

    public static long floorPageSize(long size) {
        return size - size % PAGE_SIZE;
    }

    /**
     * Device-durability barrier: once this returns 0, the file's data is on stable storage and survives a
     * power cut. Durability claims build on this, not on {@link #fsync(long)}.
     * <p>
     * {@code fdatasync(2)} on Linux and FreeBSD, {@code fcntl(F_FULLFSYNC)} on macOS, {@code FlushFileBuffers}
     * on Windows. On macOS {@code fsync(2)} pushes pages to the drive but does not flush the drive's write
     * cache, so it only survives process death. On a filesystem that rejects {@code F_FULLFSYNC} (network
     * mounts, some FUSE) this falls back to {@code fsync}, the strongest barrier that filesystem offers.
     */
    public static int fdatasync(long fd) {
        return fdatasync0(toOsFd(fd));
    }

    /**
     * Ordering barrier, not a durability barrier: writes issued before it reach the medium before writes
     * issued after it, but the data may still sit in the drive's volatile cache when it returns, so a commit
     * must not be acknowledged as durable on this call alone.
     * <p>
     * Use it where a commit needs ordering (WAL column data and {@code _event} before the sequencer record),
     * and make the commit durable with {@link #fdatasync(long)} at the commit point: that flushes the device
     * cache, so everything ordered before it becomes durable with it.
     * <p>
     * {@code F_BARRIERFSYNC} on macOS. Linux, FreeBSD and Windows have no cheaper barrier, so it maps to the
     * durable primitive there.
     */
    public static int barrierFsync(long fd) {
        return barrierFsync0(toOsFd(fd));
    }

    /**
     * {@link #fsync(long)}'s contract, data and all metadata, with the device cache flushed.
     * <p>
     * Not interchangeable with {@link #fdatasync(long)}, which may skip metadata that reading the data back
     * does not need. Use this where fsync semantics are required and the data must survive power loss; on
     * macOS plain {@code fsync(2)} does not flush the drive's write cache.
     */
    public static int fsyncDurable(long fd) {
        return fsyncDurable0(toOsFd(fd));
    }

    public static int fsync(long fd) {
        return fsync(toOsFd(fd));
    }

    /**
     * Linux sync_file_range(2): starts, and optionally waits for, writeback of the file's page-cache pages
     * over {@code [offset, offset+nbytes)} to the device's cache, without a device cache flush. Takes the
     * {@code SYNC_FILE_RANGE_*} flags. Durability needs a following device flush ({@link #fdatasync(long)},
     * {@link #fsync(long)} or {@link #syncfs(long)}).
     * <p>
     * Pages dirtied through a shared mapping count: Linux tracks them as dirty from the write fault, so no
     * {@code msync} is needed first ({@code msync(MS_ASYNC)} is a no-op there). A no-op returning 0 off Linux.
     */
    public static int syncFileRange(long fd, long offset, long nbytes, int flags) {
        return syncFileRange0(toOsFd(fd), offset, nbytes, flags);
    }

    /**
     * Linux syncfs(2): writes back all dirty data of the filesystem containing {@code fd}, journals every
     * pending metadata change on it (including the ext4 unwritten-to-written extent conversions that make
     * just-written column extents durable), and issues one device cache flush, in place of one
     * {@link #fdatasync(long)} per file in a batched flush. As with {@link #syncFileRange}, that includes pages
     * dirtied through a shared mapping, without an {@code msync} first. Off Linux it flushes {@code fd} only
     * ({@code F_FULLFSYNC} on macOS).
     */
    public static int syncfs(long fd) {
        return syncfs0(toOsFd(fd));
    }

    /**
     * Linux lseek(2) {@code SEEK_DATA} on the file systems that report holes reliably and cheaply: ext2/3/4, XFS and
     * tmpfs. Returns the offset of the first byte at or past {@code offset} that the file may hold as non-zero, -1 when
     * the file holds only holes from {@code offset} to its end, or -2 when it cannot tell: another file system or
     * OS, or a failed call. A hole reads as zeros. Bytes written through a shared mapping count as data before they
     * are written back, as do bytes written by a process that has since exited. Moves the file offset of {@code fd}:
     * not for a file that {@link #append(long, long, long)} writes to.
     */
    public static long seekData(long fd, long offset) {
        return seekData0(toOsFd(fd), offset);
    }

    /**
     * Linux lseek(2) {@code SEEK_HOLE} on the file systems {@link #seekData(long, long)} trusts: the offset of the first
     * hole at or past {@code offset}, the file length when no hole follows, or -2 when it cannot tell.
     */
    public static long seekHole(long fd, long offset) {
        return seekHole0(toOsFd(fd), offset);
    }

    /**
     * Returns the total size, in bytes, of the regular files below the given directory.
     * The walk follows symlinks to directories (and junctions on Windows), but not into a
     * directory it is already inside of, does not count symlinks to files, and returns 0
     * when the path does not exist or is not a directory.
     */
    public static long getDirSize(Path path) {
        return getDirSize0(path.$().ptr());
    }

    public static long getDiskFreeSpace(LPSZ path) {
        if (path != null) {
            return getDiskSize(path.ptr());
        }
        // current directory
        return 0L;
    }

    public static long getFdReuseCount() {
        return fdCache.getReuseCount();
    }

    /**
     * Returns fs.file-max kernel limit on Linux or 0 on other OSes.
     */
    public native static long getFileLimit();

    /**
     * Detects if filesystem is supported by QuestDB. The function returns both FS magic and name. Both
     * can be presented to user even if file system is not supported.
     *
     * @param lpszName existing path on the file system. The name of the filesystem is written to this
     *                 address, therefore name should have at least 128 byte capacity
     * @return 0 when OS call failed, errno should be checked. Negative number is file system magic that is supported
     * positive number is magic that is not supported.
     */
    public static int getFileSystemStatus(LPSZ lpszName) {
        int status = getFileSystemStatus(lpszName.ptr());
        if (status == VIRTIO_FS_MAGIC) {
            VIRTIO_FS_DETECTED = true;
        }
        return status;
    }

    public static long getLastModified(LPSZ lpsz) {
        return getLastModified(lpsz.ptr());
    }

    /**
     * Returns vm.max_map_count kernel limit on Linux or 0 on other OSes.
     */
    public native static long getMapCountLimit();

    public static MmapCache getMmapCache() {
        return mmapCache;
    }

    public static long getMmapReuseCount() {
        return mmapCache.getReuseCount();
    }

    public static long getOpenCachedFileCount() {
        return fdCache.getOpenCachedFileCount();
    }

    public static String getOpenFdDebugInfo() {
        return fdCache.getOpenFdDebugInfo();
    }

    public static long getOpenFileCount() {
        return fdCache.getOpenOsFileCount();
    }

    public @NotNull
    static String getResourcePath(@Nullable URL url) {
        assert url != null;
        String file = url.getFile();
        assert file != null;
        assert !file.isEmpty();
        return file;
    }

    public synchronized static long getStdOutFdInternal() {
        int stdoutFd = getStdOutFd();
        return fdCache.createUniqueFdNonCachedStdOut(stdoutFd);
    }

    public static native int hardLink(long lpszSrc, long lpszHardLink);

    public static int hardLink(LPSZ src, LPSZ hardLink) {
        return hardLink(src.ptr(), hardLink.ptr());
    }

    public static boolean isDirOrSoftLinkDir(LPSZ path) {
        return isDir(path.ptr());
    }

    public static boolean isDirOrSoftLinkDirNoDots(Path path, int rootLen, long pUtf8NameZ, int type) {
        return DT_UNKNOWN != typeDirOrSoftLinkDirNoDots(path, rootLen, pUtf8NameZ, type, null);
    }

    public static boolean isDirOrSoftLinkDirNoDots(Path path, int rootLen, long pUtf8NameZ, int type, @NotNull MutableUtf8Sink nameSink) {
        return DT_UNKNOWN != typeDirOrSoftLinkDirNoDots(path, rootLen, pUtf8NameZ, type, nameSink);
    }

    public static boolean isDots(CharSequence name) {
        return Chars.equals(name, '.') || Chars.equals(name, "..");
    }

    public static boolean isErrnoFileCannotRead(int errno) {
        return isErrnoFileDoesNotExist(errno)
                || (Os.isWindows() && errno == CairoException.ERRNO_ACCESS_DENIED_WIN)
                || (Os.isOSX() && errno == CairoException.ERRNO_FILE_READ_TIMEOUT_MACOS);
    }

    public static boolean isErrnoFileDoesNotExist(int errno) {
        return errno == CairoException.ERRNO_FILE_DOES_NOT_EXIST ||
                (Os.isWindows() && errno == CairoException.ERRNO_FILE_DOES_NOT_EXIST_WIN);
    }

    /**
     * Whether {@link #madviseWillNeed} makes the OS read the advised pages. Only on Linux:
     * libquestdb binds madvise on no other platform, and the MADV_WILLNEED of FreeBSD maps
     * only pages already in memory.
     */
    public static boolean isMadviseWillNeedSupported() {
        return Os.isLinux();
    }

    /**
     * Whether every page of {@code [address, address + len)}, a range of a mapping, is in
     * memory, as mincore(2) reports it: for a file mapping, whether reading the range reads
     * nothing from storage. Returns false for an empty range, when mincore(2) fails, and on
     * every platform but Linux, the only one where {@link #madviseWillNeed} reads ahead.
     * Linux takes the mmap lock of the process for the check, so the check waits while other
     * threads map, remap or unmap memory.
     */
    public static boolean isPageCacheResident(long address, long len) {
        return len > 0 && isMadviseWillNeedSupported() && Mincore.isResident(address, len);
    }

    /**
     * Whether {@link #findPathOfFd(long)} and {@link #findPathOfMapping(long)} can name a file on this OS: Linux,
     * macOS and Windows can, FreeBSD cannot.
     */
    public static boolean isPathLookupSupported() {
        return Os.isLinux() || Os.isOSX() || Os.isWindows();
    }

    public native static boolean isSoftLink(long lpszPath);

    public static boolean isSoftLink(LPSZ path) {
        return isSoftLink(path.ptr());
    }

    public static long length(LPSZ lpsz) {
        return length0(lpsz.ptr());
    }

    public static long length(long fd) {
        return length(toOsFd(fd));
    }

    public static int lock(long fd) {
        return lock(toOsFd(fd));
    }

    public static void madvise(long address, long len, int advise) {
        if (Os.isLinux() && mmapCache.isSingleUse(address)) {
            madvise0(address, len, advise);
        }
    }

    // madvise(2), which libquestdb binds on Linux only: returns 0 on success, or -1 with
    // errno set when the kernel rejects the advice
    public static native int madvise0(long address, long len, int advise);

    /**
     * Hints to Linux that {@code [address, address + len)} is a good candidate for Transparent Huge
     * Pages ({@code MADV_HUGEPAGE}). Unlike {@link #madvise}, this hint is safe on shared
     * {@link MmapCache} mappings and does not require single-use ownership. No-op off Linux.
     */
    public static void madviseHugePage(long address, long len) {
        if (MADV_HUGEPAGE > 0 && address != 0 && len > 0) {
            madvise0(address, len, MADV_HUGEPAGE);
        }
    }

    /**
     * Hints to Linux that {@code [address, address + len)} will be accessed in random order
     * ({@code POSIX_MADV_RANDOM} / {@code MADV_RANDOM}), suppressing blind kernel readahead
     * while preserving explicit {@code MADV_WILLNEED} prefetch. Unlike {@link #madvise}, this
     * hint is non-destructive and safe on shared {@link MmapCache} mappings without requiring
     * single-use ownership. No-op off Linux.
     */
    public static void madviseRandom(long address, long len) {
        if (POSIX_MADV_RANDOM > -1 && address != 0 && len > 0) {
            madvise0(address, len, POSIX_MADV_RANDOM);
        }
    }

    /**
     * Asks the kernel to read the file pages behind {@code [address, address + len)} of a
     * mapping into the page cache, and returns without waiting for them. Unlike
     * {@link #madvise}, this changes no state of the mapping, so it applies to mappings that
     * other readers share as well. Linux caps each request, see
     * {@link #MADV_WILLNEED_REQUEST_SIZE}, so the range goes out as page-aligned requests of at
     * most that size. Returns how many of them the kernel accepted: none for an empty range,
     * or where {@link #isMadviseWillNeedSupported()} is false. A request the kernel rejects,
     * such as one over memory that no mapping holds, does not count.
     */
    public static int madviseWillNeed(long address, long len) {
        if (len <= 0 || !isMadviseWillNeedSupported()) {
            return 0;
        }
        final long hi = address + len;
        // the request size is a multiple of the page size, so every request starts page-aligned
        final long requestSize = Math.max(MADV_WILLNEED_REQUEST_SIZE, PAGE_SIZE);
        int acceptedRequests = 0;
        for (long lo = address & -PAGE_SIZE; lo < hi; lo += requestSize) {
            if (madvise0(lo, Math.min(requestSize, hi - lo), MADV_WILLNEED_LINUX) == 0) {
                acceptedRequests++;
            }
        }
        return acceptedRequests;
    }

    public static int mkdir(LPSZ path, int mode) {
        return mkdir(path.ptr(), mode);
    }

    public static int mkdirs(Path path, int mode) {
        for (int i = 0, n = path.size(); i < n; i++) {
            byte b = path.byteAt(i);
            if (b == Files.SEPARATOR) {
                // do not attempt to create '/' on linux or 'C:\' on Windows
                if ((i == 0 && Os.isPosix()) || (i == 2 && Os.isWindows() && path.byteAt(1) == ':')) {
                    continue;
                }

                // replace separator we just found with \0
                // temporarily truncate path to the directory we need to create
                path.$at(i);
                LPSZ lpsz = path.$();
                if (path.size() > 0 && !Files.exists(lpsz)) {
                    int r = Files.mkdir(lpsz, mode);
                    if (r != 0) {
                        path.put(i, (byte) Files.SEPARATOR);
                        return r;
                    }
                }
                path.put(i, (byte) Files.SEPARATOR);
            }
        }
        return 0;
    }

    public static long mmap(long fd, long len, long offset, int flags, int memoryTag) {
        int osFd = fdCache.toOsFd(fd, (flags & MAP_RW) != 0);
        long mmapCacheKey = fdCache.toMmapCacheKey(fd);
        return mmapCache.cacheMmap(osFd, mmapCacheKey, len, offset, flags, memoryTag);
    }

    /**
     * Memory map without using the MmapCache. Useful for streaming reads where
     * we want each mapping to be independent and release page cache via madvise.
     */
    public static long mmapNoCache(long fd, long len, long offset, int flags, int memoryTag) {
        int osFd = fdCache.toOsFd(fd, (flags & MAP_RW) != 0);
        // Pass mmapCacheKey=0 to bypass the mmap cache
        return mmapCache.cacheMmap(osFd, 0, len, offset, flags, memoryTag);
    }

    public static long mremap(long fd, long address, long previousSize, long newSize, long offset, int flags, int memoryTag) {
        int osFd = fdCache.toOsFd(fd, (flags & MAP_RW) != 0);
        long mmapCacheKey = fdCache.toMmapCacheKey(fd);
        return mmapCache.mremap(osFd, mmapCacheKey, address, previousSize, newSize, offset, flags, memoryTag);
    }

    /**
     * Remap memory without using the MmapCache. Useful for streaming reads.
     */
    public static long mremapNoCache(long fd, long address, long previousSize, long newSize, long offset, int flags, int memoryTag) {
        int osFd = fdCache.toOsFd(fd, (flags & MAP_RW) != 0);
        // Pass mmapCacheKey=0 to bypass the mmap cache
        return mmapCache.mremap(osFd, 0, address, previousSize, newSize, offset, flags, memoryTag);
    }

    public static native int msync(long addr, long len, boolean async);

    public static void munmap(long address, long len, int memoryTag) {
        mmapCache.unmap(address, len, memoryTag);
    }

    public static native long noop();

    public static boolean notDots(Utf8Sequence value) {
        final int size = value.size();
        if (size > 2) {
            return true;
        }
        if (value.byteAt(0) != '.') {
            return true;
        }
        return size == 2 && value.byteAt(1) != '.';
    }

    public static boolean notDots(long pUtf8NameZ) {
        final byte b0 = Unsafe.getByte(pUtf8NameZ);

        if (b0 != '.') {
            return true;
        }

        final byte b1 = Unsafe.getByte(pUtf8NameZ + 1);
        return b1 != 0 && (b1 != '.' || Unsafe.getByte(pUtf8NameZ + 2) != 0);
    }

    public static long openAppend(LPSZ lpsz) {
        return fdCache.createUniqueFdNonCached(openAppend(lpsz.ptr()));
    }

    public static long openCleanRW(LPSZ lpsz, long size) {
        return fdCache.createUniqueFdNonCached(openCleanRW(lpsz.ptr(), size));
    }

    public native static int openCleanRW(long lpszName, long size);

    public static long openRO(LPSZ lpsz) {
        if (FS_CACHE_ENABLED) {
            return fdCache.openROCached(lpsz);
        } else {
            return fdCache.createUniqueFdNonCached(openRO(lpsz.ptr()));
        }
    }

    /**
     * Opens a file for reading past the OS page cache: O_DIRECT on Linux and FreeBSD, F_NOCACHE on macOS,
     * FILE_FLAG_NO_BUFFERING on Windows. On a file system without direct IO, such as tmpfs before Linux 6.6,
     * it falls back to a regular buffered open. Every read through the descriptor must align its file offset,
     * length and buffer address to {@link #DIRECT_IO_ALIGNMENT}; a read that reaches the end of the file
     * returns the bytes up to it. The descriptor is unique: it never shares an OS file with the cached
     * descriptors of {@link #openRO(LPSZ)}.
     */
    public static long openRODirect(LPSZ lpsz) {
        return fdCache.createUniqueFdNonCached(openRODirect(lpsz.ptr()));
    }

    public static long openRONoCache(LPSZ path) {
        return fdCache.createUniqueFdNonCached(openRO(path.ptr()));
    }

    public static long openRW(LPSZ lpsz) {
        return fdCache.createUniqueFdNonCached(openRW(lpsz.ptr()));
    }

    public static long openRW(LPSZ lpsz, int opts) {
        return fdCache.createUniqueFdNonCached(openRWOpts(lpsz.ptr(), opts));
    }

    /**
     * Opens an existing file for reading and writing, never creating it: a missing file fails with
     * {@link #isErrnoFileDoesNotExist does-not-exist}. For a caller that opens a file only to flush it, where
     * {@link #openRW} would bring back a removed file as an empty one.
     */
    public static long openRWExisting(LPSZ lpsz) {
        return fdCache.createUniqueFdNonCached(openRWExisting0(lpsz.ptr()));
    }

    public static long read(long fd, long address, long len, long offset) {
        return read(fdCache.toOsFd(fd), address, len, offset);
    }

    public static long readIntAsUnsignedLong(long fd, long offset) {
        return readIntAsUnsignedLong(toOsFd(fd), offset);
    }

    public static boolean readLink(Path softLink, Path readTo) {
        final int len = readTo.size();
        final int bufSize = 1024;
        readTo.zeroPad(bufSize);
        // readlink copies link target into the give buffer, without null-terminating it
        // the buffer therefor is filled with zeroes. It is also possible that buffer is
        // not large enough to copy the entire target. We detect this by checking the return
        // value. If the value is the same as the buffer size we make an assumption that
        // the link target is perhaps longer than the buffer.

        int res = readLink0(softLink.$().ptr(), readTo.$().ptr() + len, bufSize);
        if (res > 0 && res < bufSize) {
            readTo.trimTo(len + res);
            // check if symlink is absolute or relative
            if (readTo.byteAt(0) != '/') {
                int prefixLen = Utf8s.lastIndexOfAscii(softLink, '/');
                if (prefixLen > 0) {
                    readTo.prefix(softLink, prefixLen + 1).$();
                }
            }
            return true;
        }
        return false;
    }

    public static byte readNonNegativeByte(long fd, long offset) {
        return readNonNegativeByte(toOsFd(fd), offset);
    }

    public static int readNonNegativeInt(long fd, long offset) {
        return readNonNegativeInt(toOsFd(fd), offset);
    }

    public static long readNonNegativeLong(long fd, long offset) {
        return readNonNegativeLong(toOsFd(fd), offset);
    }

    public static short readNonNegativeShort(long fd, long offset) {
        return readNonNegativeShort(toOsFd(fd), offset);
    }

    /**
     * {@link #read} with the outcome of its first preads scripted, for tests of the short reads and errors that a test
     * cannot make a file return: each of the {@code outcomeCount} longs at {@code outcomes} caps the bytes its pread
     * asks for when non-negative, or fails the pread with that errno negated. Not on Windows, where a read issues a
     * single ReadFile.
     */
    @TestOnly
    public static long readScripted(long fd, long address, long len, long offset, long outcomes, long outcomeCount) {
        return readScripted(fdCache.toOsFd(fd), address, len, offset, outcomes, outcomeCount);
    }

    public static boolean remove(LPSZ lpsz) {
        if (FS_CACHE_ENABLED) {
            return fdCache.remove(lpsz);
        }
        return remove(lpsz.ptr());
    }

    public static int rename(LPSZ oldName, LPSZ newName) {
        if (FS_CACHE_ENABLED) {
            return fdCache.rename(oldName, newName);
        }
        return rename(oldName.ptr(), newName.ptr());
    }

    /**
     * Renames {@code oldName} to {@code newName} so that the rename is durable on return.
     * <p>
     * On POSIX {@code rename(2)} is atomic but not durable; the caller makes the new name durable by fsyncing
     * the parent directory afterwards, so off Windows this is {@link #rename(LPSZ, LPSZ)}.
     * <p>
     * On Windows {@code FlushFileBuffers} accepts file handles only, so there is no directory to fsync and the
     * engine's directory barriers are skipped. {@code MOVEFILE_WRITE_THROUGH} makes the move return only once
     * it is flushed to disk.
     * <p>
     * Failure semantics and the destination-exists behaviour match {@link #rename(LPSZ, LPSZ)}.
     */
    public static int renameDurable(LPSZ oldName, LPSZ newName) {
        if (FS_CACHE_ENABLED) {
            return fdCache.renameDurable(oldName, newName);
        }
        return renameDurable0(oldName.ptr(), newName.ptr());
    }

    @TestOnly
    public static boolean rmdir(Path path, boolean haltOnFail) {
        return rmdir(path, haltOnFail, 0, 10, null) > -1;
    }

    @TestOnly
    public static void setFDCacheCounter(int newValue) {
        fdCache.setFDCounter(newValue);
    }

    public static boolean setLastModified(LPSZ lpsz, long millis) {
        return setLastModified(lpsz.ptr(), millis);
    }

    public static native int softLink(long lpszSrc, long lpszSoftLink);

    public static int softLink(LPSZ src, LPSZ softLink) {
        return softLink(src.ptr(), softLink.ptr());
    }

    public static native int sync();

    public static int toOsFd(long fd) {
        return fdCache.toOsFd(fd);
    }

    public static boolean touch(LPSZ lpsz) {
        long fd = openRW(lpsz);
        boolean result = fd > 0;
        if (result) {
            close(fd);
        }
        return result;
    }

    /**
     * Reads {@code [address, address + len)}, a range of a mapping, into memory before it
     * returns: loads a byte of every OS page the range touches, first page to last, so the OS
     * reads the pages that are not in memory as it reads a file forward, in large requests.
     * Loads nothing outside the range, and nothing when {@code len} is not positive. Returns
     * the sum of the bytes it loaded: a caller that keeps the sum stops the JIT from dropping
     * the loads.
     */
    public static long touchPages(long address, long len) {
        if (len <= 0) {
            return 0;
        }
        long sum = 0;
        final long hi = address + len;
        for (long p = address; p < hi; p += OS_PAGE_SIZE) {
            sum += Unsafe.getByte(p);
        }
        // the last byte can sit on the page past the last stride when address is not page-aligned
        return sum + Unsafe.getByte(hi - 1);
    }

    public static boolean truncate(long fd, long size) {
        return truncate(toOsFd(fd), size);
    }

    public static int typeDirOrSoftLinkDirNoDots(Path path, int rootLen, long pUtf8NameZ, int type, @Nullable MutableUtf8Sink nameSink) {
        if (!notDots(pUtf8NameZ)) {
            return DT_UNKNOWN;
        }

        if (type == DT_DIR) {
            if (nameSink != null) {
                nameSink.clear();
                Utf8s.utf8ZCopy(pUtf8NameZ, nameSink);
            }
            path.trimTo(rootLen).concat(pUtf8NameZ).$();
            return DT_DIR;
        }

        if (type == DT_LNK) {
            if (nameSink != null) {
                nameSink.clear();
                Utf8s.utf8ZCopy(pUtf8NameZ, nameSink);
            }
            path.trimTo(rootLen).concat(pUtf8NameZ).$();
            if (isDir(path.ptr())) {
                return DT_LNK;
            }
        }

        return DT_UNKNOWN;
    }

    public native static int unlink(long lpszSoftLink);

    public static int unlink(LPSZ softLink) {
        if (FS_CACHE_ENABLED) {
            return fdCache.unlink(softLink);
        }
        return unlink(softLink.ptr());
    }

    public static void walk(Path path, FindVisitor func) {
        int len = path.size();
        long p = findFirst(path.$());
        if (p > 0) {
            try {
                do {
                    long name = findName(p);
                    if (notDots(name)) {
                        int type = findType(p);
                        path.trimTo(len);
                        if (type == Files.DT_FILE) {
                            func.onFind(name, type);
                        } else {
                            walk(path.concat(name), func);
                        }
                    }
                } while (findNext(p) > 0);
            } finally {
                findClose(p);
            }
        }
    }

    public static long write(long fd, long address, long len, long offset) {
        return write(toOsFd(fd), address, len, offset);
    }

    private native static boolean allocate(int fd, long size);

    private native static boolean allocateRange(int fd, long offset, long size);

    private native static long append(int fd, long address, long len);

    private static native int copy(long from, long to);

    private static native long copyData(int srcFd, int destFd, long offsetSrc, long length);

    private static native long copyDataToOffset(int srcFd, int destFd, long offsetSrc, long offsetDest, long length);

    private static native boolean exists(int fd);

    private static native boolean exists0(long lpsz);

    private static native void fadvise0(int fd, long offset, long len, int advise);

    // caller must call findClose to free allocated struct
    private native static long findFirst(long lpszName);

    // libquestdbr on macOS and Windows; null when the OS cannot tell
    private static native String findPathOfFd0(int osFd);

    // libquestdbr on macOS and Windows; null when no file is mapped at the address
    private static native String findPathOfMapping0(long address);

    private static native int fdatasync0(int fd);

    private static native int fsyncDurable0(int fd);

    private static native int barrierFsync0(int fd);

    private static native int fsync(int fd);

    private native static long getDirSize0(long lpszPath);

    private static native int syncFileRange0(int fd, long offset, long nbytes, int flags);

    private static native int syncfs0(int fd);

    private static native long seekData0(int fd, long offset);

    private static native long seekHole0(int fd, long offset);

    private static native long getDiskSize(long lpszPath);

    private static native int getFileSystemStatus(long lpszName);

    private native static long getLastModified(long lpszName);

    private native static long getPageSize();

    private native static int getPosixFadvRandom();

    private native static int getPosixFadvSequential();

    private native static int getMadvHugepage();

    private native static int getMadvPopulateWrite();

    private native static int getPosixMadvDontneed();

    private native static int getPosixMadvRandom();

    private native static int getPosixMadvSequential();

    private native static int getStdOutFd();

    private native static boolean isDir(long pUtf8PathZ);

    private native static long length(int fd);

    private native static long length0(long lpszName);

    private static native int lock(int fd);

    private native static int mkdir(long lpszPath, int mode);

    private native static int openAppend(long lpszName);

    private native static int openRODirect(long lpszName);

    private native static int openRW(long lpszName);

    private native static int openRWExisting0(long lpszName);

    private native static int openRWOpts(long lpszName, int opts);

    private native static long read(int fd, long address, long len, long offset);

    private native static long readIntAsUnsignedLong(int fd, long offset);

    private static native int readLink0(long lpszPath, long buffer, int len);

    private native static byte readNonNegativeByte(int fd, long offset);

    private native static int readNonNegativeInt(int fd, long offset);

    private native static long readNonNegativeLong(int fd, long offset);

    private native static short readNonNegativeShort(int fd, long offset);

    private native static long readScripted(int fd, long address, long len, long offset, long outcomes, long outcomeCount);

    private static boolean rmdir(Path path) {
        if (FS_CACHE_ENABLED) {
            return fdCache.rmdir(path);
        }
        return rmdir(path.ptr());
    }

    private static int rmdir(Path path, boolean haltOnFail, int recursiveDepth, int maxRecursiveDepth, Log log) {
        if (recursiveDepth >= maxRecursiveDepth) {
            if (log != null) {
                log.critical().$("maximum recursive depth of ").$(maxRecursiveDepth).$(" exceeded when deleting ").$(path).$();
            }
            return -recursiveDepth - 1;
        }
        int maxDepth = recursiveDepth;
        path.$();
        long pFind = findFirst(path.ptr());
        if (pFind > 0L) {
            int len = path.size();
            int res;
            int type;
            long nameUtf8Ptr;
            try {
                do {
                    nameUtf8Ptr = findName(pFind);
                    final LPSZ lpsz = path.trimTo(len).concat(nameUtf8Ptr).$();
                    type = findType(pFind);
                    if (type == Files.DT_FILE) {
                        if (!remove(lpsz)) {
                            if (haltOnFail || Files.isSecurityError(Os.errno())) {
                                return -maxDepth - 1;
                            }
                        }
                    } else if (notDots(nameUtf8Ptr)) {
                        res = type == Files.DT_LNK ? unlink0(path, recursiveDepth) : rmdir(path, haltOnFail, recursiveDepth + 1, maxRecursiveDepth, log);
                        if (res < 0) {
                            if (haltOnFail || Files.isSecurityError(Os.errno())) {
                                return Math.min(-maxDepth - 1, res);
                            }
                            maxDepth = Math.max(maxDepth, -res - 1);
                        } else {
                            maxDepth = Math.max(maxDepth, res);
                        }
                    }
                }
                while (findNext(pFind) > 0);
            } finally {
                findClose(pFind);
                path.trimTo(len).$();
            }

            if (isSoftLink(path.ptr())) {
                res = unlink0(path, recursiveDepth);
                if (res < 0) {
                    if (haltOnFail || Files.isSecurityError(Os.errno())) {
                        return Math.min(-maxDepth - 1, res);
                    }
                    maxDepth = Math.max(maxDepth, -res - 1);
                } else {
                    return Math.max(maxDepth, res);
                }
            } else {
                return rmdir(path) ? maxDepth : -maxDepth - 1;
            }
        }
        return -maxDepth - 1;
    }

    private native static boolean setLastModified(long lpszName, long millis);

    private static String stripDeleted(String path) {
        return path.endsWith(" (deleted)") ? path.substring(0, path.length() - " (deleted)".length()) : path;
    }

    private native static boolean truncate(int fd, long size);

    private static int unlink0(Path path, int recursiveDepth) {
        int unlinkRes = unlink(path.$());
        if (unlinkRes != 0) {
            return -recursiveDepth - 1;
        } else {
            return recursiveDepth;
        }
    }

    private native static long write(int fd, long address, long len, long offset);

    native static int close0(int fd);

    static boolean isSecurityError(int errno) {
        if (Os.isLinux()) {
            return errno == CairoException.ERRNO_EACCES_LINUX || errno == CairoException.ERRNO_EPERM_LINUX;
        } else if (Os.isWindows()) {
            return errno == CairoException.ERRNO_ACCESS_DENIED_WIN;
        } else if (Os.isOSX()) {
            return errno == CairoException.ERRNO_EACCES_MACOS || errno == CairoException.ERRNO_EPERM_MACOS;
        }
        return false;
    }

    static native long mmap0(int fd, long len, long offset, int flags, long baseAddress);

    /**
     * Grows or shrinks the mapping at {@code address} to {@code newSize} bytes and returns its address, which may
     * have moved. On failure, returns -1 and leaves the mapping at {@code address} in place on every platform, as
     * mremap(2) does on Linux: the caller still owns it and must unmap it.
     */
    static native long mremap0(int fd, long address, long previousSize, long newSize, long offset, int flags);

    static native int munmap0(long address, long len);

    native static int openRO(long lpszName);

    native static boolean remove(long lpsz);

    static native int rename(long lpszOld, long lpszNew);

    static native int renameDurable0(long lpszOld, long lpszNew);

    native static boolean rmdir(long lpsz);

    /**
     * Removes directory recursively. When function fails the caller has to check Os.errno() for the diagnostics.
     * The function can operate in two modes, eager and haltOnFail. In haltOnFail mode function fails fast, providing precise
     * error number. In eager mode function will free most of the disk space but likely to fail on deleting non-empty
     * directory, should some files remain. Thus, not providing correct diagnostics.
     * <p>
     * rmdir() will fail if directory does not exist
     *
     * @param path       path to the directory, must include trailing slash (/)
     * @param haltOnFail when true removing directory will halt on first failed attempt to remove directory contents. When
     *                   false, the function will remove as many files and subdirectories as possible. That might be useful
     *                   when the intent is to free up as much disk space as possible.
     * @param log        log instance to report critical errors to, can be null
     * @return >=0 depth of the removed directory on success, negative number indicates failure
     */
    static int rmdir(Path path, boolean haltOnFail, Log log) {
        return rmdir(path, haltOnFail, 0, RMDIR_MAX_DEPTH, log);
    }

    /**
     * mincore(2) from the C library, bound on first use. Only Linux calls it.
     */
    private static final class Mincore {
        // pages one call reports on: the vector holds a byte a page
        private static final int CHUNK_PAGES = 512;
        // int mincore(void *addr, size_t length, unsigned char *vec). The address goes as a
        // long, which the 64-bit ABIs QuestDB runs on pass the same way as a pointer, so the
        // call allocates no segment for it. Linux takes the mmap lock of the process for each
        // call, so the call sleeps while other threads map, remap or unmap memory. The binding
        // takes no critical option, not even critical(false), see Os.SLEEP_MILLIS: the VM
        // reaches a safepoint without waiting for the call. Only a critical downcall can fill
        // a heap array, so the vector is native memory.
        private static final MethodHandle MINCORE;
        // One vector per carrier, the OS thread that makes the call, see CarrierLocal. Query
        // fibers call isResident(), and a ThreadLocal is unsafe there: compiled code can carry
        // the Thread of the carrier a fiber yielded on over to the one it resumes on, see
        // CARRIER_LOCAL.md. isResident() fills and reads the vector within one call, which
        // cannot yield, so no two calls use it at once. The GC frees a vector once no carrier
        // holds it.
        private static final CarrierLocal<MemorySegment> VECTOR = new CarrierLocal<>(
                () -> Arena.ofAuto().allocate(CHUNK_PAGES)
        );

        static boolean isResident(long address, long len) {
            final MemorySegment vector = VECTOR.get();
            long lo = address & -PAGE_SIZE;
            long pages = (address + len - lo + PAGE_SIZE - 1) / PAGE_SIZE;
            while (pages > 0) {
                final long n = Math.min(pages, CHUNK_PAGES);
                if (mincore(lo, n * PAGE_SIZE, vector) != 0) {
                    return false;
                }
                for (long i = 0; i < n; i++) {
                    // the low bit of a page's byte tells whether the page is in memory
                    if ((vector.get(ValueLayout.JAVA_BYTE, i) & 1) == 0) {
                        return false;
                    }
                }
                lo += n * PAGE_SIZE;
                pages -= n;
            }
            return true;
        }

        private static int mincore(long address, long len, MemorySegment vector) {
            try {
                return (int) MINCORE.invokeExact(address, len, vector);
            } catch (RuntimeException | Error e) {
                throw e;
            } catch (Throwable t) {
                // unreachable: everything an int(long, long, MemorySegment) downcall can throw is a RuntimeException or Error
                throw new AssertionError(t);
            }
        }

        static {
            final Linker linker = Linker.nativeLinker();
            MINCORE = linker.downcallHandle(
                    linker.defaultLookup().find("mincore").orElseThrow(
                            () -> new FatalError("Internal error: symbol mincore not found in the C library")),
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG, ValueLayout.ADDRESS)
            );
        }
    }

    static {
        Os.init();
        UTF_8 = StandardCharsets.UTF_8;
        PAGE_SIZE = getPageSize();
        SEPARATOR = File.separatorChar;
        if (Os.isLinux()) {
            POSIX_FADV_RANDOM = getPosixFadvRandom();
            POSIX_FADV_SEQUENTIAL = getPosixFadvSequential();
            POSIX_MADV_RANDOM = getPosixMadvRandom();
            POSIX_MADV_SEQUENTIAL = getPosixMadvSequential();
            POSIX_MADV_DONTNEED = getPosixMadvDontneed();
            POSIX_MADV_POPULATE_WRITE = getMadvPopulateWrite();
            int madvHugePage;
            try {
                madvHugePage = getMadvHugepage();
            } catch (UnsatisfiedLinkError ignored) {
                madvHugePage = MADV_HUGEPAGE_LINUX;
            }
            MADV_HUGEPAGE = madvHugePage;
        } else {
            POSIX_FADV_SEQUENTIAL = -1;
            POSIX_FADV_RANDOM = -1;
            POSIX_MADV_SEQUENTIAL = -1;
            POSIX_MADV_RANDOM = -1;
            POSIX_MADV_DONTNEED = -1;
            POSIX_MADV_POPULATE_WRITE = -1;
            MADV_HUGEPAGE = -1;
        }
    }
}

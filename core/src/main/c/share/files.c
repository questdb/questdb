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

#include <unistd.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/mman.h>
#include "sysutil.h"

#include <stdlib.h>
#include <stdint.h>
#include <dirent.h>
#include <string.h>
#include <sys/errno.h>
#include <sys/time.h>
#include <sys/mount.h>
#include "files.h"

#ifdef __APPLE__
#include <sys/attr.h>
#include <sys/vnode.h>
#endif

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_write
        (JNIEnv *e, jclass cl, jint fd, jlong address, jlong len, jlong offset) {
    off_t writeOffset = offset;
    ssize_t written;

    do {
        size_t count = len > MAX_RW_COUNT ? MAX_RW_COUNT : len;
        RESTARTABLE(pwrite((int) fd, (void *) (address), count, writeOffset), written);
        if (written < 0) {
            return written;
        }
        len -= written;
        writeOffset += written;
        address += written;
        // Exit if written == 0 or there is nothing to write
    } while (len > 0 && written > 0);

    return writeOffset - offset;
}

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_mmap0
        (JNIEnv *e, jclass cl, jint fd, jlong len, jlong offset, jint flags, jlong baseAddress) {
    int prot = 0;

    if (flags == com_questdb_std_Files_MAP_RO) {
        prot = PROT_READ;
    } else if (flags == com_questdb_std_Files_MAP_RW) {
        prot = PROT_READ | PROT_WRITE;
    }
    return (jlong) mmap((void *) baseAddress, (size_t) len, prot, MAP_SHARED, (int) fd, offset);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_munmap0
        (JNIEnv *cl, jclass e, jlong address, jlong len) {
    return munmap((void *) address, (size_t) len);
}

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_append
        (JNIEnv *e, jclass cl, jint fd, jlong address, jlong len) {
    ssize_t res;
    RESTARTABLE(write((int) fd, (void *) (address), (size_t) len), res);
    return res;
}

/* A pread for read_fully(): the bytes it read into buf, or -1 with errno set. */
typedef ssize_t (*pread_fn)(void *ctx, int fd, void *buf, size_t count, off_t offset);

static ssize_t pread_file(void *ctx, int fd, void *buf, size_t count, off_t offset) {
    return pread(fd, buf, count, offset);
}

/* Reads len bytes at offset, issuing another pread for the bytes a short one leaves, as NFS, FUSE and CIFS return
 * short reads in the middle of a file, until it has them all or a pread returns 0 at the end of the file.
 *
 * A short read that stops at the unaligned end of a file opened with O_DIRECT leaves the next pread at that offset,
 * which kernels without iomap direct IO (ext4 before Linux 5.5, such as RHEL 8) reject with EINVAL rather than
 * return 0. So EINVAL after a short read ends the read too: an O_DIRECT read of a block file system returns short
 * only at the end of the file, and the file systems that return short reads mid-file do not require alignment. */
static jlong read_fully(pread_fn read_fn, void *ctx, int fd, jlong address, jlong len, jlong offset) {
    off_t readOffset = offset;
    ssize_t read;
    size_t count;
    int isAfterShortRead = 0;

    do {
        count = len > MAX_RW_COUNT ? MAX_RW_COUNT : len;
        RESTARTABLE(read_fn(ctx, fd, (void *) (address), count, readOffset), read);
        if (read < 0) {
            if (isAfterShortRead && errno == EINVAL) {
                break;
            }
            return read;
        }
        isAfterShortRead = (size_t) read < count;
        len -= read;
        readOffset += read;
        address += read;
        // Exit if read == 0 or there is nothing to read
    } while (len > 0 && read > 0);

    return readOffset - offset;
}

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_read
        (JNIEnv *e, jclass cl, jint fd, jlong address, jlong len, jlong offset) {
    return read_fully(pread_file, NULL, (int) fd, address, len, offset);
}

typedef struct {
    const jlong *outcomes;
    jlong count;
    jlong next;
} PREAD_SCRIPT;

/* The first preads take their outcome from the script, see Files.readScripted(). */
static ssize_t pread_scripted(void *ctx, int fd, void *buf, size_t count, off_t offset) {
    PREAD_SCRIPT *script = (PREAD_SCRIPT *) ctx;
    if (script->next < script->count) {
        const jlong outcome = script->outcomes[script->next++];
        if (outcome < 0) {
            errno = (int) -outcome;
            return -1;
        }
        if ((size_t) outcome < count) {
            count = (size_t) outcome;
        }
    }
    return pread(fd, buf, count, offset);
}

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_readScripted
        (JNIEnv *e, jclass cl, jint fd, jlong address, jlong len, jlong offset, jlong outcomes, jlong outcomeCount) {
    PREAD_SCRIPT script = {(const jlong *) outcomes, outcomeCount, 0};
    return read_fully(pread_scripted, &script, (int) fd, address, len, offset);
}

JNIEXPORT jbyte JNICALL Java_io_questdb_std_Files_readNonNegativeByte
        (JNIEnv *e, jclass cl,
         jint fd,
         jlong offset) {
    jbyte result;
    ssize_t readLen = pread((int) fd, (void *) &result, sizeof(jbyte), (off_t) offset);
    if (readLen != sizeof(jbyte)) {
        return -1;
    }
    return result;
}

JNIEXPORT jshort JNICALL Java_io_questdb_std_Files_readNonNegativeShort
        (JNIEnv *e, jclass cl,
         jint fd,
         jlong offset) {
    jshort result;
    ssize_t readLen = pread((int) fd, (void *) &result, sizeof(jshort), (off_t) offset);
    if (readLen != sizeof(jshort)) {
        return -1;
    }
    return result;
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_readNonNegativeInt
        (JNIEnv *e, jclass cl, jint fd, jlong offset) {
    jint result;
    ssize_t readLen = pread((int) fd, (void *) &result, sizeof(jint), (off_t) offset);
    if (readLen != sizeof(jint)) {
        return -1;
    }
    return result;
}

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_readIntAsUnsignedLong
        (JNIEnv *e, jclass cl, jint fd, jlong offset) {
    uint32_t result;
    ssize_t readLen = pread((int) fd, (void *) &result, sizeof(jint), (off_t) offset);
    if (readLen != sizeof(uint32_t)) {
        return -1;
    }
    return (jlong) result;
}

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_readNonNegativeLong
        (JNIEnv *e, jclass cl, jint fd, jlong offset) {
    jlong result;
    ssize_t readLen;
    RESTARTABLE(pread((int) fd, (void *) &result, sizeof(jlong), (off_t) offset), readLen);
    if (readLen != sizeof(jlong)) {
        return -1;
    }
    return result;
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_openRO
        (JNIEnv *e, jclass cl, jlong lpszName) {
    return open((const char *) lpszName, O_RDONLY);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_close0
        (JNIEnv *e, jclass cl, jint fd) {
    return close((int) fd);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_openRW
        (JNIEnv *e, jclass cl, jlong lpszName) {
    umask(2);
    return open((const char *) lpszName, O_CREAT | O_RDWR, 0644);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_openRWOpts
        (JNIEnv *e, jclass cl, jlong lpszName, jint opts) {
    umask(2);
    return open((const char *) lpszName, O_CREAT | O_RDWR | opts, 0644);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_openRWExisting0
        (JNIEnv *e, jclass cl, jlong lpszName) {
    // No O_CREAT: a missing file fails with ENOENT instead of coming back empty.
    return open((const char *) lpszName, O_RDWR);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_openAppend
        (JNIEnv *e, jclass cl, jlong lpszName) {
    umask(2);
    return open((const char *) lpszName, O_CREAT | O_WRONLY | O_APPEND, 0644);
}

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_length0
        (JNIEnv *e, jclass cl, jlong pchar) {
    struct stat st;

    int r = stat((const char *) pchar, &st);
    return r == 0 ? st.st_size : r;
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_hardLink
        (JNIEnv *e, jclass cl, jlong pcharSrc, jlong pcharHardLink) {
    return link((const char *) pcharSrc, (const char *) pcharHardLink);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_readLink0
        (JNIEnv *e, jclass cl, jlong path, jlong buf, jint len) {
    return (jint) readlink((const char *) path, (char *) buf, len);
}

JNIEXPORT jboolean JNICALL Java_io_questdb_std_Files_isSoftLink
        (JNIEnv *e, jclass cl, jlong pcharSoftLink) {

    struct stat st;
    if (lstat((const char *) pcharSoftLink, &st) == 0) {
        return S_ISLNK(st.st_mode);
    }
    return JNI_FALSE;
}

JNIEXPORT jboolean JNICALL Java_io_questdb_std_Files_isDir
        (JNIEnv *e, jclass cl, jlong pchar) {

    struct stat st;
    if (stat((const char *) pchar, &st) == 0) {
        return S_ISDIR(st.st_mode);
    }
    return JNI_FALSE;
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_softLink
        (JNIEnv *e, jclass cl, jlong pcharSrc, jlong pcharSoftLink) {
    return symlink((const char *) pcharSrc, (const char *) pcharSoftLink);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_unlink
        (JNIEnv *e, jclass cl, jlong pcharSoftLink) {
    return unlink((const char *) pcharSoftLink);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_mkdir
        (JNIEnv *e, jclass cl, jlong pchar, jint mode) {
    return mkdir((const char *) pchar, (mode_t) mode);
}

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_length
        (JNIEnv *e, jclass cl, jint fd) {
    struct stat st;
    int r = fstat((int) fd, &st);
    return r == 0 ? st.st_size : r;
}

JNIEXPORT jboolean JNICALL Java_io_questdb_std_Files_exists
        (JNIEnv *e, jclass cl, jint fd) {
    struct stat st;
    int r = fstat((int) fd, &st);
    return (jboolean) (r == 0 ? st.st_nlink > 0 : 0);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_getStdOutFd
        (JNIEnv *e, jclass cl) {
    return (jlong) 1;
}

JNIEXPORT jboolean JNICALL Java_io_questdb_std_Files_truncate
        (JNIEnv *e, jclass cl, jint fd, jlong len) {
    if (ftruncate((int) fd, len) == 0) {
        return JNI_TRUE;
    }
    return JNI_FALSE;
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_msync(JNIEnv *e, jclass cl, jlong addr, jlong len, jboolean async) {
    return msync((void *) addr, len, async ? MS_ASYNC : MS_SYNC);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_fsync(JNIEnv *e, jclass cl, jint fd) {
    return fsync((int) fd);
}

/* Darwin only: the F_FULLFSYNC and F_BARRIERFSYNC code below compiles only on Apple platforms.
 *
 * fsync(2) on Darwin pushes dirty pages to the drive but does not flush the drive's write cache; Apple's man
 * page directs callers to F_FULLFSYNC when data must be physically written. macOS has no fdatasync either.
 *
 * Some filesystems (network mounts, some FUSE) reject F_FULLFSYNC with ENOTSUP or EINVAL; there fsync is the
 * strongest barrier available, so the call falls back to it rather than failing the commit. Any other errno
 * is an I/O failure and propagates to the caller. */
#if defined(__APPLE__)
static jint darwin_full_fsync(int fd) {
    if (fcntl(fd, F_FULLFSYNC) == 0) {
        return 0;
    }
    if (errno == ENOTSUP || errno == EINVAL || errno == ENOTTY) {
        return fsync(fd);
    }
    return -1;
}
#endif

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_fdatasync0(JNIEnv *e, jclass cl, jint fd) {
#if defined(__APPLE__)
    /* macOS has no fdatasync. F_FULLFSYNC is the only real barrier, and it is stronger than this function's
     * contract. */
    return darwin_full_fsync((int) fd);
#elif defined(__linux__) || defined(__FreeBSD__)
    return fdatasync((int) fd);
#else
    return fsync((int) fd);
#endif
}

/* Ordering barrier, not a durability barrier: writes issued before it reach the medium before writes issued
 * after it, but it may return with the data still in the drive's volatile cache.
 *
 * The WAL commit path writes column data, then _event, then the sequencer record, and a sequencer record must
 * never reach media ahead of the data it references: an ordering property. The F_FULLFSYNC at the commit
 * point (the sequencer flush that advances localDurableSeqTxn) makes the commit durable, and because it
 * flushes the device cache, everything ordered before it lands with it.
 *
 * The ordering holds per device: it composes only while the WAL segments, _event and the sequencer share the
 * database root's filesystem; a deployment that splits them across volumes would need a full flush of each.
 *
 * F_BARRIERFSYNC on Darwin. Elsewhere there is no cheaper barrier, so this maps to the durable one. */
JNIEXPORT jint JNICALL Java_io_questdb_std_Files_barrierFsync0(JNIEnv *e, jclass cl, jint fd) {
#if defined(__APPLE__)
    if (fcntl(fd, F_BARRIERFSYNC) == 0) {
        return 0;
    }
    if (errno == ENOTSUP || errno == EINVAL || errno == ENOTTY) {
        return fsync((int) fd);
    }
    return -1;
#elif defined(__linux__) || defined(__FreeBSD__)
    /* No cheaper barrier exists here, and fdatasync both orders and persists. */
    return fdatasync((int) fd);
#else
    return fsync((int) fd);
#endif
}

/* fsync's contract, data and all metadata, with the device cache flushed.
 *
 * Not fdatasync0: fdatasync may skip metadata that reading the data back does not need. Only Darwin differs
 * from fsync, where F_FULLFSYNC adds the missing device-cache flush and keeps the contract. */
JNIEXPORT jint JNICALL Java_io_questdb_std_Files_fsyncDurable0(JNIEnv *e, jclass cl, jint fd) {
#if defined(__APPLE__)
    return darwin_full_fsync((int) fd);
#else
    /* fsync flushes the device cache here, so this is fsync. */
    return fsync((int) fd);
#endif
}

#if defined(__linux__)
/* <fcntl.h> declares sync_file_range(2) only under _GNU_SOURCE (glibc), which this file does not define, so
 * declare it here, like syncfs below. Linux-only, since 2.6.17; off_t is off64_t on our LP64 targets
 * (x86-64, aarch64). Newer GCC rejects an implicit declaration as an error. */
extern int sync_file_range(int fd, off_t offset, off_t nbytes, unsigned int flags);
#endif

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_syncFileRange0(JNIEnv *e, jclass cl, jint fd, jlong offset, jlong nbytes, jint flags) {
#if defined(__linux__)
    /* Starts, and with SYNC_FILE_RANGE_WAIT_AFTER waits for, writeback of the page cache over
     * [offset, offset+nbytes) to the device's cache, without a device flush; durability needs a following
     * device flush. Pages dirtied through a shared mapping count without an msync first. */
    return sync_file_range((int) fd, offset, nbytes, (unsigned) flags);
#else
    /* No equivalent primitive: a no-op returning 0. Callers must not rely on it for durability. */
    (void) fd; (void) offset; (void) nbytes; (void) flags;
    return 0;
#endif
}

#if defined(__linux__)
#include <sys/sysmacros.h>
#include <sys/vfs.h>
/* <unistd.h> defines SEEK_DATA and SEEK_HOLE only under _GNU_SOURCE (glibc), which this file does not define.
 * These are their values in the Linux ABI since 3.1. */
#ifndef SEEK_DATA
#define SEEK_DATA 3
#endif
#ifndef SEEK_HOLE
#define SEEK_HOLE 4
#endif

/* Whether lseek(2) SEEK_DATA and SEEK_HOLE are trusted on a file system: they count pages written through a shared
 * mapping and not written back yet as data, report space that was allocated and never written as a hole, and cost
 * an extent lookup. True of ext2/3/4, XFS and tmpfs. Not of ZFS, whose SEEK_DATA on a file with dirty data waits for
 * its transaction group to sync, and which had releases that reported such data as a hole; nor of a file system that
 * reports holes through a network round trip or another layer, such as NFS, FUSE or overlayfs. */
static int is_seek_data_trusted_fs(int fd) {
    struct statfs sb;
    if (fstatfs(fd, &sb) != 0) {
        return 0;
    }
    switch (sb.f_type) {
        case 0xEF53:     /* EXT2/3/4_SUPER_MAGIC */
        case 0x58465342: /* XFS_SUPER_MAGIC */
        case 0x01021994: /* TMPFS_MAGIC */
            return 1;
        default:
            return 0;
    }
}

/* The block devices is_seek_data_trusted() has classified: (st_dev << 2) | 3 when trusted, (st_dev << 2) | 1 when
 * not, 0 for a free slot. Slots fill in order. fstatfs(2) is not cheap everywhere: XFS expedites its background inode
 * reclaim on every call, which costs microseconds once files have been deleted. A block device keeps its file system
 * while it is mounted; an anonymous device number, which tmpfs, NFS, ZFS and overlayfs mount on, can come back for
 * another file system after an unmount, so those are classified on every call. Two threads that classify the same
 * device at once both store it, which only takes a slot twice. */
#define SEEK_DATA_DEVICE_SLOTS 64
static uint64_t seek_data_devices[SEEK_DATA_DEVICE_SLOTS];

static int is_seek_data_trusted(int fd) {
    struct stat st;
    if (fstat(fd, &st) != 0) {
        return 0;
    }
    const uint64_t dev = (uint64_t) st.st_dev;
    if (major(st.st_dev) == 0 || (dev >> 62) != 0) {
        /* an anonymous device, or one that does not fit a slot */
        return is_seek_data_trusted_fs(fd);
    }
    int i = 0;
    for (; i < SEEK_DATA_DEVICE_SLOTS; i++) {
        const uint64_t slot = __atomic_load_n(&seek_data_devices[i], __ATOMIC_ACQUIRE);
        if (slot == 0) {
            break;
        }
        if ((slot >> 2) == dev) {
            return (slot & 2) != 0;
        }
    }
    const int trusted = is_seek_data_trusted_fs(fd);
    const uint64_t slot = (dev << 2) | (trusted ? 3 : 1);
    for (; i < SEEK_DATA_DEVICE_SLOTS; i++) {
        uint64_t expected = 0;
        if (__atomic_compare_exchange_n(&seek_data_devices[i], &expected, slot, 0, __ATOMIC_RELEASE, __ATOMIC_ACQUIRE)
            || (expected >> 2) == dev) {
            break;
        }
    }
    return trusted;
}
#endif

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_seekData0(JNIEnv *e, jclass cl, jint fd, jlong offset) {
#if defined(__linux__)
    /* The first offset at or past offset that the file may hold as non-zero, -1 when it holds only holes from
     * offset to its end, -2 when it cannot tell. */
    if (is_seek_data_trusted((int) fd)) {
        const off_t res = lseek((int) fd, (off_t) offset, SEEK_DATA);
        if (res >= 0) {
            return res;
        }
        if (errno == ENXIO) {
            return -1;
        }
    }
    return -2;
#else
    /* macOS and FreeBSD: not trusted, see is_seek_data_trusted() */
    (void) fd; (void) offset;
    return -2;
#endif
}

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_seekHole0(JNIEnv *e, jclass cl, jint fd, jlong offset) {
#if defined(__linux__)
    /* The first offset at or past offset where a hole starts, the file length when no hole follows, -2 when it
     * cannot tell. */
    if (is_seek_data_trusted((int) fd)) {
        const off_t res = lseek((int) fd, (off_t) offset, SEEK_HOLE);
        if (res >= 0) {
            return res;
        }
    }
    return -2;
#else
    (void) fd; (void) offset;
    return -2;
#endif
}

#if defined(__linux__)
/* syncfs(2) is exposed by <unistd.h> only under _GNU_SOURCE (glibc); this file does not define it
 * globally, so forward-declare the prototype here. syncfs has existed in glibc since 2.14 and the
 * syscall since Linux 2.6.39, so it is present on every supported target. */
extern int syncfs(int fd);
#endif

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_syncfs0(JNIEnv *e, jclass cl, jint fd) {
#if defined(__linux__)
    /* Writes back all dirty data of the filesystem containing fd, journals its pending metadata changes
     * (including ext4 extent conversions), and issues one device cache flush, in place of one fdatasync
     * per file. */
    return syncfs((int) fd);
#else
    /* No filesystem-wide sync bound to an fd: flush this file only. Callers check isSyncfsFileSystemWide()
     * and flush their write set per file instead. Darwin needs F_FULLFSYNC for the flush to reach the
     * device. */
#if defined(__APPLE__)
    return darwin_full_fsync((int) fd);
#else
    return fsync((int) fd);
#endif
#endif
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_sync(JNIEnv *e, jclass cl) {
    sync();
    return 0;
}

JNIEXPORT jboolean JNICALL Java_io_questdb_std_Files_remove
        (JNIEnv *e, jclass cl, jlong lpsz) {
    return (jboolean) (remove((const char *) lpsz) == 0);
}

JNIEXPORT jboolean JNICALL Java_io_questdb_std_Files_rmdir
        (JNIEnv *e, jclass cl, jlong lpsz) {
    return (jboolean) (rmdir((const char *) lpsz) == 0);
}

typedef struct {
    DIR *dir;
    int type;
    struct dirent *entry;
} FIND;

void setFind(FIND *find, struct dirent *entry) {
    find->entry = entry;
    find->type = entry->d_type;
}

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_findFirst
        (JNIEnv *e, jclass cl, jlong lpszName) {

    DIR *dir;
    struct dirent *entry;

    dir = opendir((const char *) lpszName);
    if (!dir) {
        if (errno == ENOENT) {
            return 0;
        }
        return -1;
    }

    errno = 0;
    entry = readdir(dir);
    if (!entry) {
        if (errno == 0) {
            closedir(dir);
            return 0;
        }
        closedir(dir);
        return -1;

    }

    FIND *find = malloc(sizeof(FIND));
    find->dir = dir;
    setFind(find, entry);
    return (jlong) find;
}

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_getPageSize
        (JNIEnv *e, jclass cl) {
    return sysconf(_SC_PAGESIZE);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_findNext
        (JNIEnv *e, jclass cl, jlong findPtr) {
    FIND *find = (FIND *) findPtr;
    errno = 0;
    struct dirent *entry = readdir(find->dir);
    if (entry) {
        setFind(find, entry);
        return 1;
    }
    return errno == 0 ? 0 : -1;
}

JNIEXPORT void JNICALL Java_io_questdb_std_Files_findClose
        (JNIEnv *e, jclass cl, jlong findPtr) {
    FIND *find = (FIND *) findPtr;
    closedir(find->dir);
    free(find);
}

// Upper bound on the directory nesting that getDirSize0() descends into. Table directories
// are a handful of levels deep; the bound caps the stack and file descriptor usage.
#define DIR_SIZE_MAX_DEPTH 64

#ifdef __APPLE__
#define DIR_SIZE_BULK_BUFFER_SIZE (32 * 1024)
#endif

typedef struct {
    dev_t dev;
    ino_t ino;
} dir_size_dir_id_t;

typedef struct {
    // device and inode of each directory on the current descent path, so that a symlink
    // pointing back at an ancestor does not send the walk into a cycle
    dir_size_dir_id_t ancestors[DIR_SIZE_MAX_DEPTH];
#ifdef __APPLE__
    // one getattrlistbulk() buffer per nesting level, allocated on first use
    char *buffers[DIR_SIZE_MAX_DEPTH];
#endif
} dir_size_ctx_t;

static inline int dir_size_is_dots(const char *name) {
    return name[0] == '.' && (name[1] == '\0' || (name[1] == '.' && name[2] == '\0'));
}

// Records the directory open at fd as the ancestor at the given depth. Returns 0 when the
// walk must not descend into it: the depth limit is reached, the directory cannot be
// stat-ed, or it is already on the descent path (a symlink cycle).
static int dir_size_push(dir_size_ctx_t *ctx, int depth, int fd) {
    if (depth >= DIR_SIZE_MAX_DEPTH) {
        return 0;
    }
    struct stat st;
    if (fstat(fd, &st) != 0) {
        return 0;
    }
    for (int i = 0; i < depth; i++) {
        if (ctx->ancestors[i].ino == st.st_ino && ctx->ancestors[i].dev == st.st_dev) {
            return 0;
        }
    }
    ctx->ancestors[depth].dev = st.st_dev;
    ctx->ancestors[depth].ino = st.st_ino;
    return 1;
}

// Opens the subdirectory (or symlink to a directory) 'name' of the directory open at
// parent_fd. Returns -1 when the walk must skip it.
static int dir_size_open_child(dir_size_ctx_t *ctx, int depth, int parent_fd, const char *name) {
    int fd;
    RESTARTABLE(openat(parent_fd, name, O_RDONLY | O_DIRECTORY | O_CLOEXEC), fd);
    if (fd < 0) {
        return -1;
    }
    if (!dir_size_push(ctx, depth, fd)) {
        close(fd);
        return -1;
    }
    return fd;
}

// Returns 1 when the entry 'name' of the directory open at parent_fd is a symlink to a
// directory. Symlinks to files do not contribute to the size, matching the original Java
// implementation of Files.getDirSize().
static int dir_size_is_link_to_dir(int parent_fd, const char *name) {
    struct stat st;
    return fstatat(parent_fd, name, &st, 0) == 0 && S_ISDIR(st.st_mode);
}

// Sums st_size of all regular files below the directory open at fd, which this function
// takes ownership of. It stats files relative to the directory descriptor, so the kernel
// resolves a single path component per file instead of the full absolute path.
static jlong dir_size_posix(dir_size_ctx_t *ctx, int depth, int fd) {
    DIR *dir = fdopendir(fd);
    if (dir == NULL) {
        close(fd);
        return 0;
    }
    const int dir_fd = dirfd(dir);
    jlong total = 0;
    struct stat st;
    struct dirent *entry;
    while ((entry = readdir(dir)) != NULL) {
        const char *name = entry->d_name;
        if (dir_size_is_dots(name)) {
            continue;
        }

        const unsigned char type = entry->d_type;
        if (type == DT_REG) {
            if (fstatat(dir_fd, name, &st, AT_SYMLINK_NOFOLLOW) == 0) {
                total += st.st_size;
            }
            continue;
        }

        if (type == DT_LNK) {
            if (!dir_size_is_link_to_dir(dir_fd, name)) {
                continue;
            }
        } else if (type == DT_UNKNOWN) {
            // some file systems do not report the entry type, find it out
            if (fstatat(dir_fd, name, &st, AT_SYMLINK_NOFOLLOW) != 0) {
                continue;
            }
            if (S_ISREG(st.st_mode)) {
                total += st.st_size;
                continue;
            }
            if (S_ISLNK(st.st_mode)) {
                if (!dir_size_is_link_to_dir(dir_fd, name)) {
                    continue;
                }
            } else if (!S_ISDIR(st.st_mode)) {
                continue;
            }
        } else if (type != DT_DIR) {
            // fifo, socket, device
            continue;
        }

        const int child_fd = dir_size_open_child(ctx, depth + 1, dir_fd, name);
        if (child_fd >= 0) {
            total += dir_size_posix(ctx, depth + 1, child_fd);
        }
    }
    closedir(dir);
    return total;
}

#ifdef __APPLE__

// macOS variant of dir_size_posix(): getattrlistbulk() returns the names, types and sizes
// of many directory entries per system call, so regular files need no stat call at all.
static jlong dir_size_bulk(dir_size_ctx_t *ctx, int depth, int fd) {
    char *buf = ctx->buffers[depth];
    if (buf == NULL) {
        buf = malloc(DIR_SIZE_BULK_BUFFER_SIZE);
        if (buf == NULL) {
            return dir_size_posix(ctx, depth, fd);
        }
        ctx->buffers[depth] = buf;
    }

    struct attrlist attrs;
    memset(&attrs, 0, sizeof(attrs));
    attrs.bitmapcount = ATTR_BIT_MAP_COUNT;
    attrs.commonattr = ATTR_CMN_RETURNED_ATTRS | ATTR_CMN_NAME | ATTR_CMN_ERROR | ATTR_CMN_OBJTYPE;
    attrs.fileattr = ATTR_FILE_DATALENGTH;

    jlong total = 0;
    int is_first_batch = 1;
    for (;;) {
        int count;
        RESTARTABLE(getattrlistbulk(fd, &attrs, buf, DIR_SIZE_BULK_BUFFER_SIZE, 0), count);
        if (count < 0 && is_first_batch) {
            // the file system rejected the bulk call, the directory offset is still at the start
            return dir_size_posix(ctx, depth, fd);
        }
        if (count <= 0) {
            break;
        }
        is_first_batch = 0;

        // Entry layout, see getattrlistbulk(2): u_int32_t length, attribute_set_t returned,
        // u_int32_t error (when returned), attrreference_t name, fsobj_type_t type, then
        // the file attributes, off_t data length (when returned). Fields are only 4-byte
        // aligned, hence the memcpy() reads.
        const char *entry = buf;
        for (int i = 0; i < count; i++) {
            const char *field = entry;
            uint32_t length;
            memcpy(&length, field, sizeof(length));
            field += sizeof(uint32_t);

            attribute_set_t returned;
            memcpy(&returned, field, sizeof(returned));
            field += sizeof(attribute_set_t);

            uint32_t error = 0;
            if (returned.commonattr & ATTR_CMN_ERROR) {
                memcpy(&error, field, sizeof(error));
                field += sizeof(uint32_t);
            }

            const char *name = NULL;
            if (returned.commonattr & ATTR_CMN_NAME) {
                attrreference_t name_ref;
                memcpy(&name_ref, field, sizeof(name_ref));
                name = field + name_ref.attr_dataoffset;
                field += sizeof(attrreference_t);
            }

            fsobj_type_t type = VNON;
            if (returned.commonattr & ATTR_CMN_OBJTYPE) {
                memcpy(&type, field, sizeof(type));
                field += sizeof(fsobj_type_t);
            }

            if (error == 0 && name != NULL && !dir_size_is_dots(name)) {
                if (type == VREG) {
                    if (returned.fileattr & ATTR_FILE_DATALENGTH) {
                        off_t data_length;
                        memcpy(&data_length, field, sizeof(data_length));
                        total += data_length;
                    } else {
                        struct stat st;
                        if (fstatat(fd, name, &st, AT_SYMLINK_NOFOLLOW) == 0) {
                            total += st.st_size;
                        }
                    }
                } else if (type == VDIR || (type == VLNK && dir_size_is_link_to_dir(fd, name))) {
                    const int child_fd = dir_size_open_child(ctx, depth + 1, fd, name);
                    if (child_fd >= 0) {
                        total += dir_size_bulk(ctx, depth + 1, child_fd);
                    }
                }
            }
            entry += length;
        }
    }
    close(fd);
    return total;
}

#endif

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_getDirSize0
        (JNIEnv *e, jclass cl, jlong lpszPath) {
    int fd;
    RESTARTABLE(open((const char *) lpszPath, O_RDONLY | O_DIRECTORY | O_CLOEXEC), fd);
    if (fd < 0) {
        // missing path, or not a directory
        return 0;
    }

    dir_size_ctx_t ctx;
    if (!dir_size_push(&ctx, 0, fd)) {
        close(fd);
        return 0;
    }
#ifdef __APPLE__
    memset(ctx.buffers, 0, sizeof(ctx.buffers));
    const jlong total = dir_size_bulk(&ctx, 0, fd);
    for (int i = 0; i < DIR_SIZE_MAX_DEPTH; i++) {
        free(ctx.buffers[i]);
    }
    return total;
#else
    return dir_size_posix(&ctx, 0, fd);
#endif
}

JNIEXPORT jlong JNICALL Java_io_questdb_std_Files_findName
        (JNIEnv *e, jclass cl, jlong findPtr) {
    return (jlong) ((FIND *) findPtr)->entry->d_name;
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_findType
        (JNIEnv *e, jclass cl, jlong findPtr) {
    return ((FIND *) findPtr)->type;
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_lock
        (JNIEnv *e, jclass cl, jint fd) {
    return flock((int) fd, LOCK_EX | LOCK_NB);
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_openCleanRW
        (JNIEnv *e, jclass cl, jlong lpszName, jlong size) {
    jint fd = open((const char *) lpszName, O_CREAT | O_RDWR, 0644);
    if (fd < 0) {
        // error opening / creating file
        return -1;
    }

    jlong fileSize = Java_io_questdb_std_Files_length(e, cl, fd);
    if (fileSize > 0) {
        ssize_t res;
        RESTARTABLE(flock((int) fd, LOCK_EX | LOCK_NB), res);
        if (res == 0) {
            // truncate file to 0 byte
            if (ftruncate(fd, 0) == 0) {
                // allocate file to `size`
                if (Java_io_questdb_std_Files_allocate(e, cl, fd, size) == JNI_TRUE) {
                    // Zero the file and msync, so that we have no unpleasant side effects like non-zero bytes read on ZFS.
                    // See https://github.com/questdb/questdb/issues/4756
                    void *addr = mmap(NULL, (size_t) size, PROT_READ | PROT_WRITE, MAP_SHARED, (int) fd, 0);
                    if (addr != MAP_FAILED) {
                        memset(addr, 0, size);
                        if (msync(addr, size, MS_SYNC) == 0) {
                            munmap(addr, (size_t) size);
                            // finally, downgrade to shared lock
                            if (flock((int) fd, LOCK_SH) == 0) {
                                // success
                                return fd;
                            }
                        }
                    }
                }
            }
        } else {
            if (fileSize >= size || Java_io_questdb_std_Files_allocate(e, cl, fd, size) == JNI_TRUE) {
                // put a shared lock
                if (flock((int) fd, LOCK_SH) == 0) {
                    // success
                    return fd;
                }
            }
        }
    } else {
        // file size is already 0, no cleanup but allocate the file.
        if (Java_io_questdb_std_Files_allocate(e, cl, fd, size) == JNI_TRUE && flock((int) fd, LOCK_SH) == 0) {
            // success
            return fd;
        }
    }

    // Any non-happy path comes here.
    // Save errno before close.
    int errnoTmp = errno;
    close(fd);
    // Restore real errno
    errno = errnoTmp;
    return -1;
}

JNIEXPORT jint JNICALL Java_io_questdb_std_Files_rename
        (JNIEnv *e, jclass cls, jlong lpszOld, jlong lpszNew) {
    int err = rename((const char *) lpszOld, (const char *) lpszNew);
    if (err != 0) {
        return errno == EXDEV ? FILES_RENAME_ERR_EXDEV : FILES_RENAME_ERR_OTHER;
    }
    return FILES_RENAME_ERR_OK;
}

/* POSIX: rename(2) cannot be made durable by itself; the caller fsyncs the parent directory afterwards, so
 * this is rename(). The Windows build adds MOVEFILE_WRITE_THROUGH, since Windows has no directory handle to
 * fsync. */
JNIEXPORT jint JNICALL Java_io_questdb_std_Files_renameDurable0
        (JNIEnv *e, jclass cls, jlong lpszOld, jlong lpszNew) {
    return Java_io_questdb_std_Files_rename(e, cls, lpszOld, lpszNew);
}

JNIEXPORT jboolean JNICALL Java_io_questdb_std_Files_exists0
        (JNIEnv *e, jclass cls, jlong lpsz) {
    return access((const char *) lpsz, F_OK) == 0;
}

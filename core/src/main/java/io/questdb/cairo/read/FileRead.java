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

package io.questdb.cairo.read;

/**
 * A positional read of {@code length} bytes at {@code offset} of {@code fd} into native memory at {@code address},
 * executed by a {@link FileReadPool}. The owner reuses one instance across reads: between {@link FileReadPool#submit}
 * and the call of its listener, or a {@link FileReadPool#cancel} that took it back, the pool owns the instance, and the
 * owner must neither {@link #of re-target} nor resubmit it.
 */
public final class FileRead {
    boolean isPending;
    // FileReadPool links queued reads through these fields, so a submit allocates no queue node
    FileRead next;
    FileRead prev;
    private long address;
    private int errno;
    private long fd;
    private long length;
    private FileReadListener listener;
    private long offset;
    private long result;

    public long getAddress() {
        return address;
    }

    /**
     * @return the errno the executing thread saw right after a failed read, 0 after a successful one
     */
    public int getErrno() {
        return errno;
    }

    public long getFd() {
        return fd;
    }

    public long getLength() {
        return length;
    }

    public long getOffset() {
        return offset;
    }

    /**
     * @return the count of bytes read, short of {@link #getLength()} when the range crosses the end of the file, or
     * -1 when the read failed; valid once the listener runs
     */
    public long getResult() {
        return result;
    }

    public FileRead of(long fd, long address, long length, long offset, FileReadListener listener) {
        assert !isPending : "file read is still pending";
        assert listener != null : "file read has no listener";
        this.fd = fd;
        this.address = address;
        this.length = length;
        this.offset = offset;
        this.listener = listener;
        return this;
    }

    FileReadListener getListener() {
        return listener;
    }

    void setOutcome(long result, int errno) {
        this.result = result;
        this.errno = errno;
    }
}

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

package io.questdb.cairo.sql;

/**
 * Releases an opaque resource that keeps decoded column views alive.
 */
public interface DecodeResourceReleaser {
    /**
     * Releases the opaque native {@code resource} returned by a decode or materialization call.
     * <p>
     * <b>Concurrency and lifetime contract:</b>
     * <ul>
     *   <li>May be called from any thread, including a downstream operator or consumer thread other
     *       than the scan driver thread that produced {@code resource}. Implementations must be
     *       thread-safe and must not rely on thread-local or single-driver mutable decoder state.</li>
     *   <li>May be called after {@link PartitionFrameDecoder#releaseWindow()} and after
     *       {@link PartitionFrameDecoder#close()} when downstream batches outlive the window or
     *       scan source. The native resource handle must therefore be self-contained and releasable
     *       independently of the decoder instance's open window or closed state.</li>
     *   <li>Each non-zero {@code resource} handle is passed at most once; {@code 0} is a no-op.</li>
     * </ul>
     */
    void releaseDecodeResource(long resource);
}

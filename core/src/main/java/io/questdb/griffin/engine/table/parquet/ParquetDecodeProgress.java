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

package io.questdb.griffin.engine.table.parquet;

import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;

/**
 * Where the decode of the column chunks of one row group stands between the row windows a reader decodes it in, which
 * ascend or descend and hold a range of rows or rows packed from a sorted list. Each window finds its pages in a
 * directory of the chunk's pages that the first window reads from their headers; the dictionary and the page of the
 * window's edge row whose rows continue past it, in the direction of the windows, stay decompressed here, so a row
 * group decoded in windows decompresses each of its pages once. The decodes of the windows may write into different
 * buffers through different decoders. The directory and the kept pages, at most a page and a dictionary per column,
 * are charged to the query of the decode; a window whose VARCHAR values point into a kept page shares it.
 */
public final class ParquetDecodeProgress implements QuietCloseable {
    // whether the next decode is the last one of its columns in the row group
    private boolean isNextLast;
    private long ptr = create();

    @Override
    public void close() {
        if (ptr != 0) {
            destroy(ptr);
            ptr = 0;
        }
    }

    /**
     * Forgets where the decodes stand, as {@link #forget()} does, for windows that ascend, or descend when
     * {@code isDescending}.
     */
    public void begin(boolean isDescending) {
        isNextLast = false;
        begin(ptr, isDescending);
    }

    /**
     * Tells that no decode after the next one reads its columns in the row group. That decode keeps no page, whichever rows
     * behind its own the page has: one page after the other then takes the same memory, where each page that stays
     * takes some of its own. A later decode of the columns decompresses their pages again.
     */
    public void endWithNext() {
        isNextLast = true;
    }

    /**
     * Forgets where the decodes stand and lets go of the kept pages and directories: the next decode of each chunk reads
     * its directory again.
     */
    public void forget() {
        isNextLast = false;
        forget(ptr);
    }

    /**
     * Forgets the current morsel's directories and kept pages while retaining recycled page buffers in the warm spare
     * pool for the driver's next morsel.
     */
    public void forgetMorsel() {
        isNextLast = false;
        forgetMorsel(ptr);
    }

    /**
     * The data and dictionary pages the decodes through this progress have decompressed.
     */
    public long getDecompressedPageCount() {
        return decompressedPages(ptr);
    }

    /**
     * Forgets where the decodes stand, as {@link #forget()} does, and keeps no page until {@link #begin(boolean)}, for a
     * query whose memory holds a window but not a page of each column beside it: each window then decompresses its pages,
     * one at a time.
     */
    public void keepNoPages() {
        keepNoPages(ptr);
    }

    /**
     * Drops any warm recycled page buffers held by this progress immediately, crediting their
     * tracked capacity back to the query's memory tracker.
     */
    public void releaseSparePages() {
        if (ptr != 0) {
            releaseSparePages(ptr);
        }
    }

    public long ptr() {
        return ptr;
    }

    /**
     * Sets this progress on the decode context {@code decodeContextPtr} for the decodes through it until
     * {@link #unbind(long)}.
     */
    void bind(long decodeContextPtr) {
        final boolean isLast = isNextLast;
        isNextLast = false;
        bind(decodeContextPtr, ptr, isLast);
    }

    static void unbind(long decodeContextPtr) {
        bind(decodeContextPtr, 0, false);
    }

    private static native void begin(long ptr, boolean isDescending);

    private static native void bind(long decodeContextPtr, long progressPtr, boolean isLast);

    private static native long create();

    private static native long decompressedPages(long ptr);

    private static native void destroy(long ptr);

    private static native void forget(long ptr);

    private static native void forgetMorsel(long ptr);

    private static native void releaseSparePages(long ptr);

    private static native void keepNoPages(long ptr);

    static {
        Os.init();
    }
}

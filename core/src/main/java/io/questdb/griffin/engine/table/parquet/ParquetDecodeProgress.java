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
        begin(ptr, isDescending);
    }

    /**
     * Forgets where the decodes stand and lets go of the kept pages and directories: the next decode of each chunk reads
     * its directory again.
     */
    public void forget() {
        forget(ptr);
    }

    /**
     * The data and dictionary pages the decodes through this progress have decompressed.
     */
    public long getDecompressedPageCount() {
        return decompressedPages(ptr);
    }

    /**
     * Sets this progress on the decode context {@code decodeContextPtr} for the decodes through it until
     * {@link #unbind(long)}.
     */
    void bind(long decodeContextPtr) {
        bind(decodeContextPtr, ptr);
    }

    static void unbind(long decodeContextPtr) {
        bind(decodeContextPtr, 0);
    }

    private static native void begin(long ptr, boolean isDescending);

    private static native void bind(long decodeContextPtr, long progressPtr);

    private static native long create();

    private static native long decompressedPages(long ptr);

    private static native void destroy(long ptr);

    private static native void forget(long ptr);

    static {
        Os.init();
    }
}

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

import io.questdb.cairo.CairoException;

/**
 * Parquet file descriptor and chunk-location provider backing a {@link ChunkWindow}, shared by
 * table partitions ({@link IoPartition}) and external Parquet files ({@link IoParquetFile}).
 */
interface ChunkSource extends ReadFileRef {
    void appendErrorDetails(CairoException sink);

    String invalidChunkPrefix();

    long getChunkOffset(int rowGroup, int column);

    long getChunkSize(int rowGroup, int column);

    long getFd();

    long getFileSize();

    long getOpenId();

    long getReadAlignment();
}

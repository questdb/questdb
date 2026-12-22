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

package io.questdb.griffin.batch;

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

final class BatchRecordSource implements BatchSource {
    private final BatchCopier copier;
    private final BatchSource fields;
    private final BatchView output = new BatchView(1);

    BatchRecordSource(BatchSource fields, RecordMetadata metadata) throws SqlException {
        this.fields = fields;
        this.copier = BatchCopier.forExecution(metadata);
    }

    @Override
    public long calculateSize() {
        return fields.calculateSize();
    }

    @Override
    public void close() {
        Misc.free(output);
        Misc.free(fields);
    }

    @Override
    public @Nullable BatchView next() {
        final BatchView batch = fields.next();
        if (batch == null) {
            return null;
        }
        output.getColumn(0).ofRecords(batch, copier, 0, 0);
        output.setRowCount(batch.getRowCount());
        return output;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        fields.beginOpen(open);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return fields.release(failure);
    }

    @Override
    public long reportedSize() {
        return fields.reportedSize();
    }

    @Override
    public void finishRead() {
        fields.finishRead();
    }

    @Override
    public void stop() {
        fields.stop();
    }
}

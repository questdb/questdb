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

package io.questdb.griffin.engine.ops;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.AsyncWriterCommand;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.MetadataService;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.bytes.DirectByteSink;
import io.questdb.tasks.TableWriterTask;
import org.jetbrains.annotations.NotNull;

import static io.questdb.tasks.TableWriterTask.CMD_DELETE_TABLE;

public final class DeleteOperation extends AbstractOperation {
    private DeletePredicatePlan predicatePlan;
    private boolean queryRegistered;

    public DeleteOperation(
            @NotNull TableToken tableToken,
            int tableId,
            long tableVersion,
            int tableNamePosition,
            @NotNull DeletePredicatePlan predicatePlan
    ) {
        init(CMD_DELETE_TABLE, TableWriterTask.getCommandName(CMD_DELETE_TABLE), tableToken, tableId, tableVersion, tableNamePosition);
        this.predicatePlan = predicatePlan;
    }

    @Override
    public long apply(MetadataService svc, boolean contextAllowsAnyStructureChanges) {
        throw CairoException.nonCritical()
                .put("DELETE is only supported on Delta tables [table=")
                .put(getTableToken().getTableName())
                .put(']');
    }

    @Override
    public void authorize() {
        final SecurityContext securityContext = this.securityContext;
        if (securityContext == null) {
            throw CairoException.nonCritical()
                    .put("DELETE security context is empty [table=")
                    .put(getTableToken().getTableName())
                    .put(']');
        }
        securityContext.authorizeTableDelete(getTableToken());
        securityContext.authorizeSelect(getTableToken(), predicatePlan.getPredicateColumnNames());
    }

    @Override
    public void close() {
        predicatePlan = Misc.free(predicatePlan);
    }

    @Override
    public AsyncWriterCommand deserialize(TableWriterTask task) {
        return task.getAsyncWriterCommand();
    }

    public DeletePredicatePlan getPredicatePlan() {
        return predicatePlan;
    }

    public boolean isQueryRegistered() {
        return queryRegistered;
    }

    @Override
    public boolean isStructural() {
        return false;
    }

    @Override
    public void serialize(TableWriterTask task) {
        super.serialize(task);
        task.setAsyncWriterCommand(this);
    }

    public void setQueryRegistered(boolean queryRegistered) {
        this.queryRegistered = queryRegistered;
    }

    @Override
    public void startAsync() {
    }

    /**
     * Raises, in this order, a stale plan, a missing permission, and a constant or a predicate size that the apply
     * would refuse. A stale plan comes first: its token and its column types may no longer be those of the table.
     */
    @Override
    public void validate() {
        verifyCurrent();
        authorize();
        try (DirectByteSink sink = new DirectByteSink(DeletePredicatePlan.MAX_ENCODED_BYTES, MemoryTag.NATIVE_DEFAULT)) {
            predicatePlan.bind(null, sqlExecutionContext, sink);
        }
    }

    private void verifyCurrent() {
        final CairoEngine engine = sqlExecutionContext.getCairoEngine();
        final TableToken opToken = getTableToken();
        final TableToken currentToken = engine.getTableTokenIfExists(opToken.getTableName());
        if (currentToken == null
                || currentToken.getTableId() != getTableId()
                || !currentToken.getDirName().equals(opToken.getDirName())) {
            throw TableReferenceOutOfDateException.of(opToken);
        }
        final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTrackerIfExists(currentToken);
        final long currentStructureVersion;
        if (tracker != null && tracker.getStructureVersion() >= 0) {
            currentStructureVersion = tracker.getStructureVersion();
        } else {
            try (TableRecordMetadata meta = sqlExecutionContext.getMetadataForWrite(currentToken)) {
                currentStructureVersion = meta.getMetadataVersion();
            }
        }
        if (getTableVersion() != currentStructureVersion) {
            throw TableReferenceOutOfDateException.of(currentToken);
        }
    }
}

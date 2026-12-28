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

import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.std.ObjHashSet;
import org.jetbrains.annotations.Nullable;

/**
 * Central fail-fast write and DDL gate backed by {@link TableNameRegistry#getTableModeState(TableToken)}.
 */
public final class TableModeGate {

    private TableModeGate() {
    }

    public static void checkNoSwitchPendingForCheckpoint(CairoEngine engine) {
        if (engine.getTableNameRegistry().hasPendingDeltaTableSwitch()) {
            final ObjHashSet<TableToken> tableTokens = new ObjHashSet<>();
            engine.getTableTokens(tableTokens, false);
            for (int i = 0, n = tableTokens.size(); i < n; i++) {
                final TableToken tableToken = tableTokens.get(i);
                if (engine.getTableModeState(tableToken).isSwitchPending()) {
                    throw CairoException.tableModeTransition()
                            .put("cannot create checkpoint while a Delta table switch is pending [table=")
                            .put(tableToken).put(']');
                }
            }
        }
    }

    public static void checkNotDeltaOrSwitchPending(
            CairoEngine engine,
            @Nullable TableToken tableToken,
            CharSequence message
    ) {
        if (tableToken == null) {
            return;
        }
        switch (engine.getTableModeState(tableToken)) {
            case TableModeState.WalSegments ignored -> {
            }
            case TableModeState.SwitchPending ignored -> throw CairoException.tableModeTransition()
                    .put(message)
                    .put(" [table=").put(tableToken).put(']');
            case TableModeState.DeltaRuns ignored -> throw CairoException.nonCritical()
                    .put(message)
                    .put(" [table=").put(tableToken).put(']');
        }
    }

    public static void checkNotSwitchPending(
            CairoEngine engine,
            @Nullable TableToken tableToken,
            CharSequence operation
    ) {
        if (tableToken == null) {
            return;
        }
        switch (engine.getTableModeState(tableToken)) {
            case TableModeState.WalSegments ignored -> {
            }
            case TableModeState.DeltaRuns ignored -> {
            }
            case TableModeState.SwitchPending ignored -> throw CairoException.tableModeTransition()
                    .put("cannot ").put(operation)
                    .put(" while Delta table switch is pending [table=").put(tableToken).put(']');
        }
    }

    public static void checkWalWriteAllowed(
            CairoEngine engine,
            TableToken tableToken,
            CharSequence deltaMessage
    ) {
        switch (engine.getTableModeState(tableToken)) {
            case TableModeState.WalSegments ignored -> {
            }
            case TableModeState.SwitchPending ignored -> throw switchPendingException(engine, tableToken);
            case TableModeState.DeltaRuns ignored -> throw CairoException.tableModeTransition()
                    .put(deltaMessage)
                    .put(" [table=").put(tableToken).put(']');
        }
    }

    public static void checkWalWriterMode(CairoEngine engine, @Nullable TableWriterAPI writer) {
        if (isStaleWalWriter(engine, writer)) {
            throw staleWalWriterException(engine, writer.getTableToken());
        }
    }

    public static boolean isStaleWalWriter(CairoEngine engine, @Nullable TableWriterAPI writer) {
        if (writer == null || writer.getWriteMode() != TableWriteMode.WAL_SEGMENTS) {
            return false;
        }
        final TableToken token = writer.getTableToken();
        return token != null && token.isWal() && engine.getTableModeState(token).isDeltaOrSwitchPending();
    }

    public static boolean isSwitchApplySuspended(CairoEngine engine, TableToken tableToken) {
        if (!engine.getTableModeState(tableToken).isSwitchPending()) {
            return false;
        }
        final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTrackerIfExists(tableToken);
        return (tracker != null && tracker.isSuspended()) || engine.isWalApplySuspended(tableToken, tracker);
    }

    public static CairoException staleWalWriterException(CairoEngine engine, TableToken tableToken) {
        if (isSwitchApplySuspended(engine, tableToken)) {
            return CairoException.tableSuspendedModeTransition(tableToken);
        }
        return CairoException.tableModeTransition()
                .put("Delta table switch is pending or complete [table=").put(tableToken).put(']');
    }

    public static CairoException switchPendingException(CairoEngine engine, TableToken tableToken) {
        if (isSwitchApplySuspended(engine, tableToken)) {
            return CairoException.tableSuspendedModeTransition(tableToken);
        }
        return CairoException.tableModeTransition()
                .put("Delta table switch is pending [table=").put(tableToken).put(']');
    }
}

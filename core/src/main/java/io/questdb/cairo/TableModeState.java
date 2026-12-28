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

/**
 * Sole live in-memory write-mode and switch-phase state for a table, owned per directory name
 * by {@link TableNameRegistry}. Replaces mutable {@link TableToken} mode flags and shadow caches.
 */
public sealed interface TableModeState
        permits TableModeState.WalSegments, TableModeState.SwitchPending, TableModeState.DeltaRuns {

    default boolean isDelta() {
        return false;
    }

    default boolean isDeltaOrSwitchPending() {
        return isDelta() || isSwitchPending();
    }

    default boolean isSwitchPending() {
        return false;
    }

    default long switchTxn() {
        return -1;
    }

    final class DeltaRuns implements TableModeState {
        public static final DeltaRuns INSTANCE = new DeltaRuns();

        private DeltaRuns() {
        }

        @Override
        public boolean isDelta() {
            return true;
        }

        @Override
        public String toString() {
            return "DeltaRuns";
        }
    }

    record SwitchPending(long switchTxn) implements TableModeState {
        public SwitchPending {
            if (switchTxn < 1) {
                throw new IllegalArgumentException("switchTxn must be >= 1 [switchTxn=" + switchTxn + ']');
            }
        }

        @Override
        public boolean isSwitchPending() {
            return true;
        }
    }

    final class WalSegments implements TableModeState {
        public static final WalSegments INSTANCE = new WalSegments();

        private WalSegments() {
        }

        @Override
        public String toString() {
            return "WalSegments";
        }
    }
}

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

import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.std.ObjList;

/**
 * Shared rows that nothing stores: each driver that computes a batch hands it to one consumer after another, see
 * {@link HandOut}, each a {@link HandedOutInput} whose stages the driver runs. So every consumer has to collect its rows,
 * and none may wait for another one, which {@link PipelineGraph} checks as the plan is built. The input ends once no
 * consumer needs more of it.
 */
public final class HandedOutRows extends SharedRows {
    private final ObjList<HandedOutInput> readers = new ObjList<>();
    // whose drivers compute the rows
    private DriverSegment segment;

    /**
     * Adds {@code reader}, once its segment is built.
     */
    void addReader(HandedOutInput reader) {
        readers.add(reader);
    }

    /**
     * Whether the readers may all have enough rows before the last one.
     */
    boolean canEndInput() {
        for (int i = 0, n = readers.size(); i < n; i++) {
            if (!readers.getQuick(i).canEndInput()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Ends the input of the drivers before morsel {@code ordinal}, unless a reader needs rows of it.
     */
    void endUnread(int ordinal) {
        if (!needsMorsel(ordinal)) {
            segment.endInput(ordinal);
        }
    }

    @Override
    DriverSegment getProducer() {
        return segment;
    }

    HandedOutInput getReader(int index) {
        return readers.getQuick(index);
    }

    int getReaderCount() {
        return readers.size();
    }

    /**
     * Whether a stage of a reader joins the rows to those of another input.
     */
    boolean hasSecondInputs() {
        for (int i = 0, n = readers.size(); i < n; i++) {
            if (readers.getQuick(i).hasSecondInput()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a reader needs rows of morsel {@code ordinal}.
     */
    boolean needsMorsel(int ordinal) {
        for (int i = 0, n = readers.size(); i < n; i++) {
            if (readers.getQuick(i).needsMorsel(ordinal)) {
                return true;
            }
        }
        return false;
    }

    @Override
    void produce() {
        final BatchView batch = segment.next();
        assert batch == null : "drivers put out rows that they hand out";
    }

    /**
     * Takes {@code segment}, whose drivers compute the rows and hand them out as their last stage.
     */
    public void setSegment(DriverSegment segment) {
        this.segment = segment;
    }
}

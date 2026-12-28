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


package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.PhysicalSource;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.griffin.codegen.ScanFactoryGenerator;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.Misc;

/**
 * The description of the read of a table that the plan proves empty, see {@link EmptyScan}: each execution builds the
 * frames of the table, whose reads its source authorizes at every opening, from the scan and the description of the
 * table that planning read, and adds them to the execution's empty reads, which an empty input that replaces one
 * holding this read authorizes in its place, see {@link ExecutionScope#addEmptyRead}. The stubs of the scans of a
 * sequenced UPDATE add none: they take no reader, and legacy's empty input checks no read of them.
 */
public final class PhysicalEmptyScan extends PhysicalSource<BatchSource> {
    private final ScanPlan scan;
    private final TableDescriptor table;

    public PhysicalEmptyScan(ScanPlan scan, TableDescriptor table) {
        this.scan = scan;
        this.table = table;
    }

    @Override
    protected EmptyScan build(ExecutionScope scope, int driver) {
        final PartitionFrameCursorFactory frames = ScanFactoryGenerator.newFrames(scan, null, table, PartitionFrameCursorFactory.ORDER_ASC);
        try {
            final EmptyScan empty = new EmptyScan(frames);
            if (scan.getAccessPath() != ScanPlan.AccessPath.UPDATE_STUB) {
                scope.addEmptyRead(frames);
            }
            return empty;
        } catch (Throwable th) {
            Misc.free(frames, th);
            throw th;
        }
    }
}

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

package io.questdb.griffin.codegen;

import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.ObjList;

public final class ProjectionScope {
    public final GenericRecordMetadata metadata = new GenericRecordMetadata();
    public final OutputSchema schema = new OutputSchema();
    private final ObjList<TableColumnMetadata> slots = new ObjList<>();

    public void clear() {
        schema.clear();
        metadata.clear();
    }

    public void of(ProjectPlan project, RecordMetadata base) {
        clear();
        final OutputSchema output = project.getOutput();
        final OutputSchema input = project.getChild().getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int type = output.getColumnType(i);
            schema.add(output.getColumnId(i), output.getColumnName(i), type, true);
            TableColumnMetadata slot = slots.getQuiet(i);
            if (slot == null || slot.getColumnType() != type) {
                final String name = slot != null ? slot.getColumnName() : "$projection" + i;
                slot = new TableColumnMetadata(name, type, IndexType.NONE, 0, false, null);
                slots.extendAndSet(i, slot);
            }
            metadata.add(slot);
        }
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            schema.add(input.getColumnId(i), input.getColumnName(i), input.getColumnType(i), input.getMetadata(i), true);
            metadata.add(base.getColumnMetadata(i));
        }
    }
}

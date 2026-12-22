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

package io.questdb.cairo.view;

import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import org.jetbrains.annotations.Nullable;

/**
 * A scan's read of its table through a view: the view the statement names and the position of that name, the
 * definition the parser expanded the view from, whether a value reaches an OVERRIDABLE variable of the view or of a
 * view it reads, see {@code SqlExecutionContext.TableFunctionView.isReadOverridden()}, and the views below it whose
 * columns such a read takes when the principal may read them, see {@code TableReadAuthorizer}. The binder builds it
 * once for a scan, and the copies of the scan and the frames of its cursor share it.
 */
public final class ViewRead {
    private static final ObjList<String> NO_LENDERS = new ObjList<>(0);
    private final @Nullable ViewDefinition definition;
    private final boolean isReadOverridden;
    private final ObjList<String> lenders;
    private final String name;
    private final int position;

    /**
     * @param definition the definition the parser expanded the view from, or null for a read the legacy planner plans
     * @param lenders    the views below the view, see {@link #getLenders()}, which the read keeps; null for none
     */
    public ViewRead(
            String name,
            int position,
            @Nullable ViewDefinition definition,
            boolean isReadOverridden,
            @Nullable ObjList<String> lenders
    ) {
        this.name = name;
        this.position = position;
        this.definition = definition;
        this.isReadOverridden = isReadOverridden;
        this.lenders = lenders != null ? lenders : NO_LENDERS;
    }

    /**
     * The definition of the view as the parser expanded it, or null for a read the legacy planner plans.
     */
    public @Nullable ViewDefinition getDefinition() {
        return definition;
    }

    /**
     * The views between the view and the table, outermost first, whose columns a read that sets an OVERRIDABLE
     * variable takes besides those of the view: each lends such a read the columns it lends every read when the
     * principal may read that view, unless the read sets a variable that the body of a view around it reads, whose
     * value can read any column of it. Empty for a read that sets none.
     */
    public ReadOnlyObjList<String> getLenders() {
        return lenders;
    }

    public String getName() {
        return name;
    }

    public int getPosition() {
        return position;
    }

    /**
     * Whether a value reaches an OVERRIDABLE variable of the view or of a view it reads, which leaves the read only
     * the columns the view lends to every read, see {@link ViewGraph#collectLentColumns}.
     */
    public boolean isReadOverridden() {
        return isReadOverridden;
    }
}

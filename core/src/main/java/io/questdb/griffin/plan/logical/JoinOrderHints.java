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

package io.questdb.griffin.plan.logical;

import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The join_order hints of a statement, see {@link io.questdb.griffin.SqlHints#JOIN_ORDER_HINT}, and why the statement
 * ignores each hint it does not follow, which EXPLAIN shows. Binding declares each hint of a SELECT and matches it with
 * the joins whose inputs it names; join ordering says which of those joins cannot follow it. The optimiser reads no
 * decision from here, see {@link JoinGraph#getOrderHint}.
 */
public final class JoinOrderHints implements Mutable {
    public static final String FORBIDDEN = "the joins do not allow this order";
    public static final String OVERRIDDEN = "a SELECT around it has a join_order hint";
    public static final String TEMPORAL_STEP = "an ASOF, LT, SPLICE or UNNEST join keeps the first input first";
    public static final String TIMESTAMP_READ = "the query needs the designated timestamp of the first input";
    public static final String UNMATCHED = "no join has a different input for each name";
    public static final String VOLATILE_INPUT = "an input or a condition may give other values when the join reads it again";
    /**
     * Per entry, the join the hint matches, null while it matches none.
     */
    private final ObjList<JoinGraph> graphs = new ObjList<>();
    private final ObjList<CharSequence> names = new ObjList<>();
    /**
     * Per entry, why the hint is ignored, null when its join follows it.
     */
    private final ObjList<String> reasons = new ObjList<>();

    /**
     * Renders a line for each ignored hint into {@code sink}.
     */
    public void addNotes(ObjList<String> sink) {
        for (int i = 0, n = names.size(); i < n; i++) {
            final String reason = reasons.getQuick(i);
            if (reason != null) {
                final String note = "join_order(" + names.getQuick(i) + ") ignored: " + reason;
                // each reference to a CTE binds the CTE's SELECT
                if (sink.indexOf(note) < 0) {
                    sink.add(note);
                }
            }
        }
    }

    @Override
    public void clear() {
        graphs.clear();
        names.clear();
        reasons.clear();
    }

    /**
     * Declares the hint of a SELECT, which its joins and those of the SELECTs in it may follow. {@code hint} holds the
     * names, null for a hint without names; {@code override} is the hint of a SELECT around it that replaces it, null
     * for none. Declaring the same hint again changes nothing.
     */
    public void declare(@Nullable CharSequence hint, @Nullable CharSequence override) {
        final CharSequence declared = hint == null ? "" : hint;
        if (indexOf(declared) < 0) {
            add(declared, null, override == null || override == hint ? UNMATCHED : OVERRIDDEN);
        }
    }

    /**
     * Records why the join of {@code graph} ignores the hint that names its inputs.
     */
    public void ignore(JoinGraph graph, String reason) {
        for (int i = 0, n = graphs.size(); i < n; i++) {
            if (graphs.getQuick(i) == graph) {
                reasons.setQuick(i, reason);
            }
        }
    }

    /**
     * Matches the declared hint with the join of {@code graph}, whose inputs it names.
     */
    public void match(CharSequence hint, JoinGraph graph) {
        final int index = indexOf(hint);
        assert index >= 0 : "join_order hint was not declared";
        if (graphs.getQuick(index) == null) {
            graphs.setQuick(index, graph);
            reasons.setQuick(index, null);
        } else {
            add(hint, graph, null);
        }
    }

    private void add(CharSequence hint, @Nullable JoinGraph graph, @Nullable String reason) {
        names.add(hint);
        graphs.add(graph);
        reasons.add(reason);
    }

    /**
     * The first entry of the hint, which the SELECTs that inherit it share as one object; -1 for none.
     */
    private int indexOf(CharSequence hint) {
        for (int i = 0, n = names.size(); i < n; i++) {
            if (names.getQuick(i) == hint) {
                return i;
            }
        }
        return -1;
    }
}

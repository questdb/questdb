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

package io.questdb.griffin;

import io.questdb.cairo.sql.Function;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.JoinDependency;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.IntSortedList;
import io.questdb.std.IntStack;
import io.questdb.std.LongList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.RetainedRoom;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.TestOnly;

/**
 * The scratch collections the components of one compiler share. A component picks the members it uses in its
 * constructor; a user fills a member and consumes it before another user of the same member runs. A component whose
 * list must hold its values across the work of another component takes a list of its own, see {@link #newIntList()}
 * and {@link #newLongList()}, which {@link #clear()} trims as it trims the shared ones.
 */
public final class CompilerTemporaries implements Mutable {
    public final ObjList<BoundExpression> arguments = new ObjList<>(2);
    public final ObjList<BoundExpression> expressions = new ObjList<>();
    public final IntList functionPositions = new IntList();
    public final ObjList<Function> functions = new ObjList<>();
    public final IntIntHashMap idMap = new IntIntHashMap();
    public final IntHashSet ids = new IntHashSet();
    public final IntList indexes = new IntList();
    public final ObjList<IntHashSet> joinChildren = new ObjList<>();
    public final ObjectPool<IntHashSet> joinChildrenPool;
    public final ObjList<JoinDependency> joinDependencies = new ObjList<>();
    public final ObjList<JoinKind> joinTypes = new ObjList<>();
    public final LongList longs = new LongList();
    public final IntList masterKeys = new IntList();
    public final ObjList<CharSequence> names = new ObjList<>();
    public final ObjList<ExpressionNode> nodes = new ObjList<>();
    public final IntList positions = new IntList(2);
    public final IntSortedList readyInputs = new IntSortedList();
    public final OutputSchema scope = new OutputSchema();
    public final StringSink sink = new StringSink();
    public final IntList slaveKeys = new IntList();
    public final IntStack stack = new IntStack();
    public final CharSequenceHashSet tokens = new CharSequenceHashSet();
    public final UniqueColumnNames uniqueNames = new UniqueColumnNames();
    public final IntList values = new IntList();
    private final RetainedRoom argumentsRoom = new RetainedRoom(arguments.capacity());
    private final RetainedRoom expressionsRoom = new RetainedRoom(expressions.capacity());
    private final RetainedRoom functionsRoom = new RetainedRoom(functions.capacity());
    private final RetainedRoom idMapRoom = new RetainedRoom(idMap.capacity());
    private final RetainedRoom idsRoom = new RetainedRoom(ids.capacity());
    private final ObjList<RetainedRoom> intListRooms = new ObjList<>();
    private final ObjList<IntList> intLists = new ObjList<>();
    private final ObjList<RetainedRoom> longListRooms = new ObjList<>();
    private final ObjList<LongList> longLists = new ObjList<>();
    private final RetainedRoom namesRoom = new RetainedRoom(names.capacity());
    private final RetainedRoom nodesRoom = new RetainedRoom(nodes.capacity());
    private final RetainedRoom sinkRoom = new RetainedRoom(sink.capacity());
    private final RetainedRoom tokensRoom = new RetainedRoom(tokens.capacity());

    public CompilerTemporaries(int minRetainedJoinNodes) {
        this.joinChildrenPool = new ObjectPool<>(IntHashSet::new, 4, minRetainedJoinNodes);
        retain(functionPositions);
        retain(indexes);
        retain(masterKeys);
        retain(positions);
        retain(slaveKeys);
        retain(values);
        retain(longs);
    }

    /**
     * Empties the shared scratch collections that the compiler releases between statements, and trims the int and long
     * lists, the shared ones and those of {@link #newIntList()} and {@link #newLongList()}, and the shared object lists,
     * hash sets and maps and the sink, so they keep the room their recent statements needed, see
     * {@link RetainedRoom}.
     */
    @Override
    public void clear() {
        arguments.clearAndTrim(argumentsRoom.endUse(arguments.capacity(), arguments.size()));
        argumentsRoom.startUse(arguments.capacity());
        expressions.clearAndTrim(expressionsRoom.endUse(expressions.capacity(), expressions.size()));
        expressionsRoom.startUse(expressions.capacity());
        functions.clearAndTrim(functionsRoom.endUse(functions.capacity(), functions.size()));
        functionsRoom.startUse(functions.capacity());
        final int retainedIdMapCapacity = idMapRoom.endUse(idMap.capacity(), idMap.size());
        if (idMap.size() > 0 || idMap.capacity() > retainedIdMapCapacity) {
            idMap.clearAndTrim(retainedIdMapCapacity);
        }
        idMapRoom.startUse(idMap.capacity());
        final int retainedIdsCapacity = idsRoom.endUse(ids.capacity(), ids.size());
        if (ids.size() > 0 || ids.capacity() > retainedIdsCapacity) {
            ids.clearAndTrim(retainedIdsCapacity);
        }
        idsRoom.startUse(ids.capacity());
        joinChildren.clear();
        joinChildrenPool.clear();
        joinDependencies.clear();
        joinTypes.clear();
        names.clearAndTrim(namesRoom.endUse(names.capacity(), names.size()));
        namesRoom.startUse(names.capacity());
        nodes.clearAndTrim(nodesRoom.endUse(nodes.capacity(), nodes.size()));
        nodesRoom.startUse(nodes.capacity());
        readyInputs.clear();
        scope.clearAndTrim();
        sink.clearAndTrim(sinkRoom.endUse(sink.capacity(), sink.length()));
        sinkRoom.startUse(sink.capacity());
        stack.clear();
        final int retainedTokensCapacity = tokensRoom.endUse(tokens.capacity(), tokens.size());
        if (tokens.size() > 0 || tokens.capacity() > retainedTokensCapacity) {
            tokens.clearAndTrim(retainedTokensCapacity);
        }
        tokensRoom.startUse(tokens.capacity());
        uniqueNames.clear();
        for (int i = 0, n = intLists.size(); i < n; i++) {
            final IntList list = intLists.getQuick(i);
            final RetainedRoom room = intListRooms.getQuick(i);
            list.clearAndTrim(room.endUse(list.capacity(), list.size()));
            room.startUse(list.capacity());
        }
        for (int i = 0, n = longLists.size(); i < n; i++) {
            final LongList list = longLists.getQuick(i);
            final RetainedRoom room = longListRooms.getQuick(i);
            list.clearAndTrim(room.endUse(list.capacity(), list.size()));
            room.startUse(list.capacity());
        }
    }

    /**
     * A new int list that the caller owns and no other component uses; {@link #clear()} trims it. The temporaries
     * keep every list they hand out for their own lifetime, so only a constructor of a component that lives as long
     * as they do takes one.
     */
    public IntList newIntList() {
        final IntList list = new IntList();
        retain(list);
        return list;
    }

    /**
     * A new long list that the caller owns and no other component uses; {@link #clear()} trims it. Only a constructor
     * of a component that lives as long as the temporaries takes one, see {@link #newIntList()}.
     */
    public LongList newLongList() {
        final LongList list = new LongList();
        retain(list);
        return list;
    }

    /**
     * Returns the largest room, in values, that a shared object list, hash set, hash map or the sink keeps.
     */
    @TestOnly
    int getCollectionCapacity() {
        int capacity = Math.max(arguments.capacity(), expressions.capacity());
        capacity = Math.max(capacity, functions.capacity());
        capacity = Math.max(capacity, idMap.capacity());
        capacity = Math.max(capacity, ids.capacity());
        capacity = Math.max(capacity, names.capacity());
        capacity = Math.max(capacity, nodes.capacity());
        capacity = Math.max(capacity, sink.capacity());
        return Math.max(capacity, tokens.capacity());
    }

    /**
     * Returns the largest room, in values, that an int or long list keeps.
     */
    @TestOnly
    int getListCapacity() {
        int capacity = 0;
        for (int i = 0, n = intLists.size(); i < n; i++) {
            capacity = Math.max(capacity, intLists.getQuick(i).capacity());
        }
        for (int i = 0, n = longLists.size(); i < n; i++) {
            capacity = Math.max(capacity, longLists.getQuick(i).capacity());
        }
        return capacity;
    }

    private void retain(IntList list) {
        intLists.add(list);
        intListRooms.add(new RetainedRoom(list.capacity()));
    }

    private void retain(LongList list) {
        longLists.add(list);
        longListRooms.add(new RetainedRoom(list.capacity()));
    }
}

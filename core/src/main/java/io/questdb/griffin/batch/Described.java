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

import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What a plan describes of an object that each execution builds, such as an operator, a source or a table scan: plan
 * facts only, from which the descriptor builds the object of each driver of each execution in the
 * {@link ExecutionScope} of that execution, see {@link #instantiate}.
 * <p>
 * The first build of a descriptor, part of the plan's first execution, learns what the plan reads of it, see
 * {@link #learn} and {@link #isDescribed()}, and records the overloads its expressions select in its
 * {@link ExpressionPlanData}, which every build compiles under and the plan freezes when its generation publishes it.
 * A planner that needs what a build learns builds the object as it describes the plan, see {@link #describe}: the scope keeps the object, and the
 * first execution's instantiation of the descriptor takes it, as every instantiation builds its object, with the same
 * checks.
 */
abstract class Described<T extends QuietCloseable> implements QuietCloseable {
    private final ExpressionPlanData planData = new ExpressionPlanData();
    private boolean isDescribed;

    /**
     * Frees what the descriptor owns, nothing unless a descriptor says otherwise.
     */
    @Override
    public void close() {
    }

    /**
     * Builds the object of driver {@code driver} of the plan's first execution as the plan is described, which the
     * scope keeps for the instantiation of that driver, with the reads of tables the build added.
     */
    final void describe(ExecutionScope scope, int driver) throws SqlException {
        scope.beginDescription();
        final T object;
        try {
            object = newInstance(scope, driver);
        } catch (Throwable th) {
            scope.endDescription();
            throw th;
        }
        try {
            scope.keep(this, driver, object);
        } catch (Throwable th) {
            Misc.free(object, th);
            throw th;
        }
    }

    final void describe(ExecutionScope scope) throws SqlException {
        describe(scope, 0);
    }

    /**
     * The object of driver {@code driver} of the execution of {@code scope}, which the caller owns: the object the
     * scope keeps for the descriptor, or a new one, completed with what the execution has only once it instantiates,
     * see {@link #adopt}.
     */
    final T instantiate(ExecutionScope scope, int driver) throws SqlException {
        final T kept = scope.take(this, driver);
        final T object = adopt(scope, kept != null ? kept : newInstance(scope, driver));
        assert describes(object) : getClass().getSimpleName() + " built an object other than it describes";
        return object;
    }

    final T instantiate(ExecutionScope scope) throws SqlException {
        return instantiate(scope, 0);
    }

    /**
     * Whether the first build of the descriptor completed. A build that runs while it is false describes the plan:
     * it lays out what later builds read.
     */
    final boolean isDescribed() {
        return isDescribed;
    }

    /**
     * A new object of driver {@code driver} of the execution of {@code scope}, which the caller owns, built under the
     * descriptor's plan data; the first one learns what the plan reads of the descriptor. A descriptor that another
     * one owns, and whose object that one's object owns, is built so, see {@link AggregateDescriptor}.
     */
    final T newInstance(ExecutionScope scope, int driver) throws SqlException {
        final T object;
        try (QuietCloseable ignored = scope.enter(planData, scalarCopies(scope, driver))) {
            object = build(scope, driver);
        }
        if (!isDescribed) {
            try {
                learn(object);
            } catch (Throwable th) {
                Misc.free(object, th);
                throw th;
            }
            isDescribed = true;
        }
        return object;
    }

    /**
     * Completes {@code object}, an object the descriptor built for the execution of {@code scope}, with what the
     * execution has only once it instantiates the descriptor, such as the driver segment the object reads; returns it,
     * and frees it on failure.
     */
    T adopt(ExecutionScope scope, T object) throws SqlException {
        return object;
    }

    /**
     * Builds the object of driver {@code driver} of the execution of {@code scope}, which the caller owns. Building
     * evaluates nothing, allocates no native memory and registers no wait: the object's open does.
     */
    abstract T build(ExecutionScope scope, int driver) throws SqlException;

    /**
     * Whether {@code object} declares what the descriptor describes of it, which an assertion checks at each
     * instantiation.
     */
    boolean describes(T object) {
        return true;
    }

    /**
     * Records what the plan reads of the descriptor from {@code first}, its first object.
     */
    void learn(T first) {
    }

    /**
     * The results of the scalar sub-queries that the build of driver {@code driver} of the execution of {@code scope}
     * shares with the builds of the other drivers, or null, as {@link FilterDescriptor} shares them.
     */
    ExpressionPlanData.@Nullable ScalarCopies scalarCopies(ExecutionScope scope, int driver) throws SqlException {
        return null;
    }
}

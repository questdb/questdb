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

package io.questdb.griffin.engine.functions;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.table.WaitWalFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * Wraps a runtime-constant subtree of a fixed-width scalar type, evaluates it once per cursor in
 * {@link #init(SymbolTableSource, SqlExecutionContext)} and serves the cached primitive per row.
 * Without it, a subtree like {@code dateadd('d', -30, to_timezone(now(), 'Asia/Kolkata'))} -
 * runtime constant, yet not compile-time constant - re-runs the timezone lookup and date
 * arithmetic for every row.
 * <p>
 * One concrete subclass per foldable type (see {@link #newInstance(Function)}); each extends the
 * matching typed function base class (e.g. {@link LongFunction}) and overrides only that type's
 * native getter to return the cached value. The cross-type getters (e.g. reading a long-typed
 * subtree as a double, as numeric promotion does) are inherited from the base class and route
 * through the native getter, so every conversion - including NULL handling - matches what a real
 * function of that type would return. A flat hand-rolled getter table would have to reproduce all
 * of that by hand, which is exactly where a wrong-field read can sneak in.
 * <p>
 * {@link #wrapTemporalText(Function, int, int)} reuses the TIMESTAMP and DATE wrappers for runtime-constant text that a
 * TIMESTAMP or DATE parameter receives and no comparison reads, so the text parses once per cursor;
 * {@link TemporalTextFunctionFactory} builds them.
 * <p>
 * Every subclass is read-only after init(), so it inherits the argument's thread-safety
 * ({@link UnaryFunction#isThreadSafe()}) and a single instance serves every parallel worker.
 * The CHAR subclass is the exception: {@link CharFunction} converts a read as STRING or
 * VARCHAR through per-instance sinks and reports itself not thread-safe, so the engine
 * clones it per worker.
 * When a parallel operator clones a non-thread-safe subtree (for example, one containing
 * {@code json_extract()}), {@link #offerStateTo(Function)} donates the owner's cached primitive
 * and error flag to each worker clone so clones skip re-evaluating the subtree in {@code init()}.
 * After caching the value, the owner calls {@code arg.cursorClosed()} immediately to release
 * transient native buffers before cursor iteration starts.
 * When evaluating the argument in {@code init()} throws a deferrable runtime error (see
 * {@link #isDeferrableRuntimeError(RuntimeException)}), the wrapper records {@code hasInitError}
 * and keeps {@code arg} open until cursor close; if a row actually reaches the getter, the getter
 * delegates to {@code arg.getXxx(null)} so each reaching thread raises a fresh exception and
 * unreached guarded branches (e.g. {@code CASE}, {@code COALESCE}, short-circuit
 * {@code AND}/{@code OR}, or empty inputs) never fail prematurely.
 * <p>
 * Transparent in plans ({@link #toPlan(PlanSink)} delegates to the argument).
 */
public interface RuntimeConstFunction extends UnaryFunction {

    /**
     * Folds maximal runtime-constant operands at a non-runtime-constant boundary so each
     * evaluates once per cursor instead of per row. When every operand is constant or runtime
     * constant (with at least one runtime constant), the enclosing operator is itself runtime
     * constant and wrapping is deferred to the outer boundary.
     */
    static void foldBoundaryArgs(ObjList<Function> args, int argCount) {
        boolean allConstOrRuntimeConst = true;
        boolean anyRuntimeConst = false;
        for (int i = 0; i < argCount; i++) {
            final Function arg = args.getQuick(i);
            final boolean argRuntimeConst = arg != null && arg.isRuntimeConstant();
            if (arg == null || (!argRuntimeConst && !arg.isConstant())) {
                allConstOrRuntimeConst = false;
            } else if (argRuntimeConst) {
                // a function is never both constant and runtime constant (see Function.isRuntimeConstant)
                anyRuntimeConst = true;
            }
        }
        if (anyRuntimeConst && !allConstOrRuntimeConst) {
            for (int i = 0; i < argCount; i++) {
                final Function arg = args.getQuick(i);
                if (isFoldable(arg)) {
                    args.setQuick(i, newInstance(arg));
                }
            }
        }
    }

    /**
     * Returns true when a runtime failure thrown by evaluating a folded subtree in {@code init()}
     * represents a data/value error that short-circuiting or an empty input could have avoided.
     * Fatal, resource, security, cancellation, and programming errors propagate immediately from
     * {@code init()}.
     */
    static boolean isDeferrableRuntimeError(RuntimeException e) {
        if (e instanceof ImplicitCastException || e instanceof UnsupportedOperationException) {
            return true;
        }
        if (e instanceof CairoException ce) {
            // Data-sync failures always carry a critical OS errno (never NON_CRITICAL), so the
            // errno check excludes them without reading the flush-failure flag outside CairoEngine.
            return ce.getErrno() == CairoException.NON_CRITICAL
                    && !ce.isOutOfMemory()
                    && !ce.isInterruption()
                    && !ce.isCancellation()
                    && !ce.isAuthorizationError()
                    && !ce.isHousekeeping()
                    && !ce.isPreferencesOutOfDateError();
        }
        return false;
    }

    /**
     * True if the function computes its value from the argument functions it holds, as a unary, binary, ternary,
     * quaternary or multi-argument function.
     */
    static boolean isComposite(Function function) {
        return function instanceof UnaryFunction
                || function instanceof BinaryFunction
                || function instanceof TernaryFunction
                || function instanceof QuaternaryFunction
                || function instanceof MultiArgFunction;
    }

    /**
     * True if the function is worth folding: runtime constant (but not compile-time constant), of a
     * fixed-width type, and composite (performs per-row work). Trivial runtime-constant leaves
     * (bind variables, {@code now()}) already cache their value, so wrapping them only adds overhead.
     */
    static boolean isFoldable(Function function) {
        // O(1) gates first; the recursive predicates (isConstant, isRuntimeConstant and isStableWithinExecution walk
        // the whole arg subtree) run last, so a non-composite or non-foldable-type arg never pays for them.
        return isFoldableShape(function) && !function.isConstant() && function.isRuntimeConstant() && function.isStableWithinExecution();
    }

    /**
     * True if the function is worth folding as {@link #isFoldable(Function)} decides, reading its constness from
     * {@code functionFlags}, the {@link BoundExpression} flags it was built from.
     */
    static boolean isFoldable(Function function, int functionFlags) {
        return (functionFlags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT | BoundExpression.STABLE_WITHIN_EXECUTION))
                == (BoundExpression.RUNTIME_CONSTANT | BoundExpression.STABLE_WITHIN_EXECUTION)
                && isFoldableShape(function);
    }

    static boolean isFoldableType(int type) {
        switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN:
            case ColumnType.BYTE:
            case ColumnType.SHORT:
            case ColumnType.CHAR:
            case ColumnType.INT:
            case ColumnType.LONG:
            case ColumnType.FLOAT:
            case ColumnType.DOUBLE:
            case ColumnType.DATE:
            case ColumnType.TIMESTAMP:
            case ColumnType.IPv4:
            case ColumnType.GEOBYTE:
            case ColumnType.GEOSHORT:
            case ColumnType.GEOINT:
            case ColumnType.GEOLONG:
            case ColumnType.UUID:
                return true;
            default:
                return false;
        }
    }

    /**
     * Builds the wrapper for {@code arg}'s type. The caller must have checked {@link #isFoldable}
     * first, so the type is always one of the cases below.
     */
    static RuntimeConstFunction newInstance(Function arg) {
        switch (ColumnType.tagOf(arg.getType())) {
            case ColumnType.BOOLEAN:
                return new BooleanRuntimeConstFunction(arg);
            case ColumnType.BYTE:
                return new ByteRuntimeConstFunction(arg);
            case ColumnType.SHORT:
                return new ShortRuntimeConstFunction(arg);
            case ColumnType.CHAR:
                return new CharRuntimeConstFunction(arg);
            case ColumnType.INT:
                return new IntRuntimeConstFunction(arg);
            case ColumnType.LONG:
                return new LongRuntimeConstFunction(arg);
            case ColumnType.FLOAT:
                return new FloatRuntimeConstFunction(arg);
            case ColumnType.DOUBLE:
                return new DoubleRuntimeConstFunction(arg);
            case ColumnType.DATE:
                return new DateRuntimeConstFunction(arg, 0);
            case ColumnType.TIMESTAMP:
                return new TimestampRuntimeConstFunction(arg, arg.getType(), 0);
            case ColumnType.IPv4:
                return new IPv4RuntimeConstFunction(arg);
            case ColumnType.GEOBYTE:
                return new GeoByteRuntimeConstFunction(arg);
            case ColumnType.GEOSHORT:
                return new GeoShortRuntimeConstFunction(arg);
            case ColumnType.GEOINT:
                return new GeoIntRuntimeConstFunction(arg);
            case ColumnType.GEOLONG:
                return new GeoLongRuntimeConstFunction(arg);
            case ColumnType.UUID:
                return new UuidRuntimeConstFunction(arg);
            default:
                throw new UnsupportedOperationException("not a foldable type: " + ColumnType.nameOf(arg.getType()));
        }
    }

    /**
     * Wraps {@code arg}, runtime-constant text that a parameter reads as {@code temporalType}, TIMESTAMP or DATE, so
     * the text parses once per cursor rather than on every row, and text that spells no value fails at
     * {@code position} as the cursor opens, as constant text fails while the query compiles. Unlike
     * {@link #isFoldable(Function)}, this wraps a leaf too: a text bind variable caches its text, not the value it
     * parses to.
     */
    static Function wrapTemporalText(Function arg, int temporalType, int position) {
        assert ColumnType.isVarcharOrString(arg.getType()) && arg.isRuntimeConstant() : "runtime-constant text expected";
        return temporalType == ColumnType.DATE ? new DateRuntimeConstFunction(arg, position) : new TimestampRuntimeConstFunction(arg, temporalType, position);
    }

    // Correctness hinges on this gate: only a composite foldable-type function is ever wrapped, and the
    // wrapper trusts that function's isRuntimeConstant() report - it freezes the value at init() and
    // serves it per row. A composite function that read per-row data while reporting runtime constant
    // would be silently mis-folded, so this relies on the contract that QuestDB's per-row composite
    // functions (e.g. arithmetic over a column) correctly report isRuntimeConstant()==false. Trivial
    // runtime-constant leaves (bind variables, now()) are deliberately excluded by the composite check:
    // they already cache their value, so wrapping them would only add an indirection.
    private static boolean isFoldableShape(Function function) {
        // WaitWalFunction.WithSeqTxn implements UnaryFunction only so AST walkers reach seqTxnArg;
        // init() already resolves seqTxn once and getBool() blocks on WAL apply, so folding it
        // eagerly in init() saves no per-row work and stalls unreached branches or empty scans.
        return function != null
                && function.extendedOps() == null
                && !(function instanceof RuntimeConstFunction)
                && isComposite(function)
                && isFoldableType(function.getType())
                && !(function instanceof WaitWalFunction);
    }

    private static void closeArgOnFailure(Function arg, Throwable primary) {
        try {
            arg.cursorClosed();
        } catch (Throwable cleanupTh) {
            Misc.foldCleanupFailure(primary, cleanupTh);
        }
    }

    private static boolean isDeferrable(Throwable th) {
        return th instanceof RuntimeException re && isDeferrableRuntimeError(re);
    }

    @Override
    default int getComplexity() {
        // Evaluated once per cursor in init() and served from a cached primitive field per row.
        return COMPLEXITY_NONE;
    }

    @Override
    default int getOwnComplexity() {
        return COMPLEXITY_NONE;
    }

    @Override
    default boolean isConstant() {
        return false;
    }

    @Override
    default boolean isRuntimeConstant() {
        return true;
    }

    @Override
    default boolean shouldMemoize() {
        // already cached per cursor; per-row memoization would be pointless
        return false;
    }

    @Override
    default void toPlan(PlanSink sink) {
        getArg().toPlan(sink); // stay transparent in plans
    }

    final class BooleanRuntimeConstFunction extends BooleanFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private boolean value;

        BooleanRuntimeConstFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public boolean getBool(Record rec) {
            if (hasInitError) {
                return arg.getBool(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getBool(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof BooleanRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class ByteRuntimeConstFunction extends ByteFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private byte value;

        ByteRuntimeConstFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public byte getByte(Record rec) {
            if (hasInitError) {
                return arg.getByte(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getByte(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof ByteRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class CharRuntimeConstFunction extends CharFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private char value;

        CharRuntimeConstFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public char getChar(Record rec) {
            if (hasInitError) {
                return arg.getChar(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getChar(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof CharRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class DateRuntimeConstFunction extends DateFunction implements RuntimeConstFunction {
        private final Function arg;
        private final boolean isText;
        private final int position;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private long value;

        DateRuntimeConstFunction(Function arg, int position) {
            this.arg = arg;
            this.isText = ColumnType.isVarcharOrString(arg.getType());
            this.position = position;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getDate(Record rec) {
            if (hasInitError) {
                return arg.getDate(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getDate(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (!isText && RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                if (th instanceof ImplicitCastException e) {
                    e.position(position);
                }
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof DateRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class DoubleRuntimeConstFunction extends DoubleFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private double value;

        DoubleRuntimeConstFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public double getDouble(Record rec) {
            if (hasInitError) {
                return arg.getDouble(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getDouble(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof DoubleRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class FloatRuntimeConstFunction extends FloatFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private float value;

        FloatRuntimeConstFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public float getFloat(Record rec) {
            if (hasInitError) {
                return arg.getFloat(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getFloat(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof FloatRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class GeoByteRuntimeConstFunction extends GeoByteFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private byte value;

        GeoByteRuntimeConstFunction(Function arg) {
            super(arg.getType());
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public byte getGeoByte(Record rec) {
            if (hasInitError) {
                return arg.getGeoByte(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getGeoByte(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof GeoByteRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class GeoIntRuntimeConstFunction extends GeoIntFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private int value;

        GeoIntRuntimeConstFunction(Function arg) {
            super(arg.getType());
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public int getGeoInt(Record rec) {
            if (hasInitError) {
                return arg.getGeoInt(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getGeoInt(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof GeoIntRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class GeoLongRuntimeConstFunction extends GeoLongFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private long value;

        GeoLongRuntimeConstFunction(Function arg) {
            super(arg.getType());
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getGeoLong(Record rec) {
            if (hasInitError) {
                return arg.getGeoLong(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getGeoLong(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof GeoLongRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class GeoShortRuntimeConstFunction extends GeoShortFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private short value;

        GeoShortRuntimeConstFunction(Function arg) {
            super(arg.getType());
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public short getGeoShort(Record rec) {
            if (hasInitError) {
                return arg.getGeoShort(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getGeoShort(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof GeoShortRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class IPv4RuntimeConstFunction extends IPv4Function implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private int value;

        IPv4RuntimeConstFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public int getIPv4(Record rec) {
            if (hasInitError) {
                return arg.getIPv4(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getIPv4(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof IPv4RuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class IntRuntimeConstFunction extends IntFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private int value;

        IntRuntimeConstFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public int getInt(Record rec) {
            if (hasInitError) {
                return arg.getInt(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            // The cached int determines every other width: this class inherits
            // IntFunction.getLong(), which is Numbers.intToLong(getInt()), so one evaluation of the
            // runtime-constant subtree suffices. This method writes the fields only here, preserving
            // the thread safety the interface javadoc relies on. NULL flows through unchanged, since
            // Numbers.intToLong maps INT_NULL to LONG_NULL.
            try {
                value = arg.getInt(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof IntRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class LongRuntimeConstFunction extends LongFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private long value;

        LongRuntimeConstFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getLong(Record rec) {
            if (hasInitError) {
                return arg.getLong(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getLong(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof LongRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class ShortRuntimeConstFunction extends ShortFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private short value;

        ShortRuntimeConstFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public short getShort(Record rec) {
            if (hasInitError) {
                return arg.getShort(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getShort(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof ShortRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class TimestampRuntimeConstFunction extends TimestampFunction implements RuntimeConstFunction {
        private final Function arg;
        private final boolean isText;
        private final int position;
        private boolean hasInitError;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private long value;

        TimestampRuntimeConstFunction(Function arg, int timestampType, int position) {
            super(timestampType);
            this.arg = arg;
            this.isText = ColumnType.isVarcharOrString(arg.getType());
            this.position = position;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getTimestamp(Record rec) {
            if (hasInitError) {
                return arg.getTimestamp(null);
            }
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                value = arg.getTimestamp(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (!isText && RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                if (th instanceof ImplicitCastException e) {
                    e.position(position);
                }
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof TimestampRuntimeConstFunction thatF) {
                thatF.value = value;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }

    final class UuidRuntimeConstFunction extends UuidFunction implements RuntimeConstFunction {
        private final Function arg;
        private boolean hasInitError;
        private long hi;
        private boolean isArgOpen;
        private boolean isStateInherited;
        private long lo;

        UuidRuntimeConstFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public void close() {
            isArgOpen = false;
            isStateInherited = false;
            RuntimeConstFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            isStateInherited = false;
            if (isArgOpen) {
                isArgOpen = false;
                arg.cursorClosed();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getLong128Hi(Record rec) {
            if (hasInitError) {
                return arg.getLong128Hi(null);
            }
            return hi;
        }

        @Override
        public long getLong128Lo(Record rec) {
            if (hasInitError) {
                return arg.getLong128Lo(null);
            }
            return lo;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isStateInherited) {
                isStateInherited = false;
                if (!hasInitError) {
                    cursorClosed();
                    return;
                }
                isArgOpen = true;
                arg.init(symbolTableSource, executionContext);
                return;
            }
            hasInitError = false;
            isArgOpen = true;
            arg.init(symbolTableSource, executionContext);
            try {
                lo = arg.getLong128Lo(null);
                hi = arg.getLong128Hi(null);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                if (RuntimeConstFunction.isDeferrable(th)) {
                    hasInitError = true;
                    return;
                }
                isArgOpen = false;
                RuntimeConstFunction.closeArgOnFailure(arg, th);
                throw th;
            }
            isArgOpen = false;
            arg.cursorClosed();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof UuidRuntimeConstFunction thatF) {
                thatF.lo = lo;
                thatF.hi = hi;
                thatF.hasInitError = hasInitError;
                thatF.isStateInherited = true;
                arg.offerStateTo(thatF.arg);
            }
        }
    }
}

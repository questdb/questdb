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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitOverflowException;
import io.questdb.griffin.engine.functions.bind.CompiledFilterSymbolBindVariable;
import io.questdb.griffin.engine.functions.bind.CompiledFilterTickBoundBindVariable;
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.engine.functions.bind.NamedParameterLinkFunction;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.jit.CompiledFilter;
import io.questdb.jit.CompiledFilterIRSerializer;
import io.questdb.jit.JitUtil;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

final class BatchCompiledFilter implements QuietCloseable {
    private final MemoryCARWImpl bindMemory;
    private final ObjList<Function> bindings = new ObjList<>();
    private final int[] bindingTypes;
    private final int columnCount;
    private final ObjList<BatchJitColumn> columns;
    private final int jitMode;
    private final MemoryCARWImpl scratch = new MemoryCARWImpl(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_JIT_LONG_LIST);
    // the key of each symbol slot's value in the dictionary of the batch, which select writes into the slot
    private final ObjList<DictionaryKeys> symbolKeys;
    private final IntList symbolSlots;
    private boolean active;
    private SharedCode filter;
    private int startedBindings;
    private MemoryTracker tracker;

    private BatchCompiledFilter(CairoConfiguration configuration, Template template) {
        this.columnCount = template.columnCount;
        this.columns = template.columns;
        this.jitMode = template.jitMode;
        this.bindingTypes = template.bindingTypes;
        this.symbolSlots = template.symbolSlots;
        bindMemory = new MemoryCARWImpl(configuration.getSqlJitBindVarsMemoryPageSize(), configuration.getSqlJitBindVarsMemoryMaxPages(), MemoryTag.NATIVE_JIT);
        symbolKeys = new ObjList<>(symbolSlots.size());
        for (int i = 0, n = symbolSlots.size(); i < n; i++) {
            final int slot = symbolSlots.getQuick(i);
            symbolKeys.add(new DictionaryKeys(dictionary -> bindMemory.putLong((long) slot * CompiledFilterIRSerializer.BIND_VAR_SLOT_SIZE,
                    dictionary.keyOf(((CompiledFilterSymbolBindVariable) bindings.getQuick(slot)).getSymbol(null)))));
        }
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, scratch);
        failure = Misc.freeBestEffort(failure, bindMemory);
        failure = Misc.freeObjListBestEffort(failure, bindings);
        final SharedCode owned = filter;
        filter = null;
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, owned));
    }

    /**
     * The compiled filter of {@code predicate}, which the caller owns, or null when the predicate does not compile: its
     * IR serialized once and its native code compiled once, or found in {@code artifacts}.
     */
    static @Nullable Template compile(
            CompiledFilterIRSerializer serializer,
            CairoConfiguration configuration,
            BoundExpression predicate,
            OutputSchema input,
            RecordMetadata metadata,
            SqlExecutionContext context,
            @Nullable BatchArtifactCache artifacts
    ) throws SqlException {
        final int mode = context.getJitMode();
        if (mode == SqlJitMode.JIT_MODE_DISABLED || !JitUtil.isJitSupported()) {
            return null;
        }
        final ObjList<Function> bindings = new ObjList<>();
        try (MemoryCARWImpl ir = new MemoryCARWImpl(configuration.getSqlJitIRMemoryPageSize(), configuration.getSqlJitIRMemoryMaxPages(), MemoryTag.NATIVE_JIT)) {
            serializer.of(ir, context, metadata, input, bindings);
            final int options = serializer.serialize(predicate, mode == SqlJitMode.JIT_MODE_FORCE_SCALAR, configuration.isSqlJitDebugEnabled(), true);
            final BatchTestHooks.CompileObserver observer = context.getCairoEngine().getBatchTestHooks().getCompileObserver();
            if (observer != null) {
                observer.onJitSerialize();
            }
            final ObjList<BatchJitColumn> columns = readColumns(ir, metadata);
            if (columns == null) {
                return null;
            }
            final ObjList<Binding> templates = new ObjList<>(bindings.size());
            final int[] bindingTypes = new int[bindings.size()];
            final IntList symbolSlots = new IntList(0);
            for (int i = 0, n = bindings.size(); i < n; i++) {
                final Function binding = bindings.getQuick(i);
                if (binding instanceof CompiledFilterTickBoundBindVariable) {
                    return null;
                }
                templates.add(Binding.of(binding));
                bindingTypes[i] = binding.getType();
                if (binding instanceof CompiledFilterSymbolBindVariable) {
                    symbolSlots.add(i);
                }
            }
            SharedCode code = artifacts != null ? artifacts.retainFilter(ir, options, mode) : null;
            if (code == null) {
                code = new SharedCode();
                try {
                    if (observer != null) {
                        observer.onJitCompile();
                    }
                    code.compile(ir, options);
                    if (artifacts != null) {
                        artifacts.putFilter(ir, options, mode, code);
                    }
                } catch (Throwable th) {
                    Misc.free(code, th);
                    throw th;
                }
            }
            return new Template(metadata.getColumnCount(), columns, mode, bindingTypes, symbolSlots, templates, code);
        } catch (SqlException | LimitOverflowException decline) {
            return null;
        } finally {
            Misc.freeObjList(bindings);
            serializer.clear();
        }
    }

    void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        active = context.getJitMode() == jitMode;
        for (int i = 0; active && i < symbolSlots.size(); i++) {
            final CompiledFilterSymbolBindVariable binding = (CompiledFilterSymbolBindVariable) bindings.getQuick(symbolSlots.getQuick(i));
            active = input.getSymbolTable(binding.getColumnIndex()) instanceof StaticSymbolTable;
        }
        if (active) {
            if (tracker != context.getMemoryTracker()) {
                scratch.close();
                tracker = context.getMemoryTracker();
            }
            scratch.setMemoryTracker(tracker);
            bindMemory.setMemoryTracker(context.getMemoryTracker());
            while (startedBindings < bindings.size()) {
                bindings.getQuick(startedBindings++).init(input, context);
            }
            for (int i = 0; i < bindings.size(); i++) {
                if (bindingTypes[i] != bindings.getQuick(i).getType()) {
                    active = false;
                    return;
                }
            }
            if (bindings.size() > 0) {
                bindMemory.truncate();
                for (int i = 0, n = bindings.size(); i < n; i++) {
                    CompiledFilter.appendBindVariable(bindMemory, bindings.getQuick(i));
                }
                for (int i = 0, n = symbolKeys.size(); i < n; i++) {
                    symbolKeys.getQuick(i).forget();
                }
            }
        }
    }

    void release(boolean retainScratch) {
        active = false;
        Throwable failure = Function.cursorClosed(null, bindings, startedBindings);
        startedBindings = 0;
        if (!retainScratch) {
            failure = Misc.freeBestEffort(failure, scratch);
        }
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, bindMemory));
    }

    void select(BatchView input, DirectIntList selection) {
        final int count = input.getRowCount();
        if (count == 0) {
            return;
        }
        final long auxOffset = (long) columnCount * Long.BYTES;
        final long rowsOffset = 2 * auxOffset;
        long bytes = rowsOffset + (long) count * Long.BYTES;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final BatchJitColumn column = columns.getQuick(i);
            bytes += column.scratchSize(input.getColumn(column.index()), count);
        }
        for (int i = 0; i < symbolSlots.size(); i++) {
            final CompiledFilterSymbolBindVariable binding = (CompiledFilterSymbolBindVariable) bindings.getQuick(symbolSlots.getQuick(i));
            symbolKeys.getQuick(i).bind((StaticSymbolTable) input.getColumn(binding.getColumnIndex()).getSymbolTable());
        }
        final long addresses = scratch.appendAddressFor(0, bytes);
        final long rows = addresses + rowsOffset;
        long next = rows + (long) count * Long.BYTES;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final BatchJitColumn column = columns.getQuick(i);
            final long slot = addresses + (long) column.index() * Long.BYTES;
            next = column.bind(input.getColumn(column.index()), count, slot, slot + auxOffset, next);
        }
        final long matched = filter.call(addresses, columnCount, addresses + auxOffset, bindMemory.getPageAddress(0), bindings.size(), rows, count);
        copySelection(rows, matched, count, selection);
    }

    boolean supports(BatchView input) {
        // a filter reads only batches whose columns hold their values, see BatchExpression#bind
        assert input.deferredProjection == null;
        if (!active) {
            return false;
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            final BatchJitColumn column = columns.getQuick(i);
            if (!column.supports(input.getColumn(column.index()))) {
                return false;
            }
        }
        for (int i = 0; i < symbolSlots.size(); i++) {
            final CompiledFilterSymbolBindVariable binding = (CompiledFilterSymbolBindVariable) bindings.getQuick(symbolSlots.getQuick(i));
            if (!(input.getColumn(binding.getColumnIndex()).getSymbolTable() instanceof StaticSymbolTable)) {
                return false;
            }
        }
        return true;
    }

    static void copySelection(long rows, long matched, int count, DirectIntList selection) {
        if (matched < 0 || matched > count) {
            throw CairoException.critical(0).put("invalid JIT filter row count: ").put(matched);
        }
        for (int i = 0; i < matched; i++) {
            final long row = Unsafe.getLong(rows + (long) i * Long.BYTES);
            if (row < 0 || row >= count) {
                throw CairoException.critical(0).put("invalid JIT filter row index: ").put(row);
            }
            selection.add((int) row);
        }
    }

    /**
     * The columns of {@code metadata} that the filter IR {@code ir} reads, whose addresses the compiled code loads, or
     * null when it reads one whose layout the filter cannot bind. The IR reads the operands of the constants the binder
     * folded, which the predicate itself no longer references.
     */
    private static @Nullable ObjList<BatchJitColumn> readColumns(MemoryCARWImpl ir, RecordMetadata metadata) {
        final IntList indexes = new IntList();
        CompiledFilterIRSerializer.collectColumnIndexes(ir, indexes);
        final ObjList<BatchJitColumn> columns = new ObjList<>(indexes.size());
        for (int i = 0, n = indexes.size(); i < n; i++) {
            final int index = indexes.getQuick(i);
            final BatchJitColumn column = BatchJitColumn.of(index, metadata.getColumnType(index));
            if (column == null) {
                return null;
            }
            columns.add(column);
        }
        return columns;
    }

    /**
     * A binding of the compiled filter as its IR names it, from which each filter builds a function of its own: a bind
     * variable by index or name, or the symbol key of a bind variable or a constant over a SYMBOL column.
     */
    private record Binding(int variableIndex, @Nullable String variableName, int type, int position, boolean isSymbol,
                           boolean isSymbolConstant, @Nullable String symbol, int symbolColumn) {

        static Binding of(Function binding) {
            if (binding instanceof CompiledFilterSymbolBindVariable keyed) {
                final Function value = keyed.getSymbolFunction();
                if (value instanceof SymbolConstant constant) {
                    return new Binding(-1, null, binding.getType(), 0, true, true, Chars.toString(constant.getSymbol(null)), keyed.getColumnIndex());
                }
                final Binding variable = of(value);
                return new Binding(variable.variableIndex, variable.variableName, variable.type, variable.position, true, false, null, keyed.getColumnIndex());
            }
            if (binding instanceof IndexedParameterLinkFunction indexed) {
                return new Binding(indexed.getVariableIndex(), null, binding.getType(), indexed.getPosition(), false, false, null, -1);
            }
            if (binding instanceof NamedParameterLinkFunction named) {
                return new Binding(-1, named.getVariableName(), binding.getType(), 0, false, false, null, -1);
            }
            throw new IllegalStateException("unexpected JIT filter binding: " + binding.getClass().getName());
        }

        Function newFunction() {
            final Function value = isSymbolConstant ? SymbolConstant.fromValue(symbol)
                    : variableName != null ? new NamedParameterLinkFunction(variableName, type) : new IndexedParameterLinkFunction(variableIndex, type, position);
            return isSymbol ? new CompiledFilterSymbolBindVariable(value, symbolColumn) : value;
        }
    }

    /**
     * The compiled filter of a predicate as a plan describes it: its native code, of which the template holds one
     * reference, the columns the code reads and the bindings it reads, from which each filter that runs the code builds
     * bindings of its own, see {@link #newFilter}.
     */
    static final class Template implements QuietCloseable {
        private final int[] bindingTypes;
        private final ObjList<Binding> bindings;
        private final int columnCount;
        private final ObjList<BatchJitColumn> columns;
        private final int jitMode;
        private final IntList symbolSlots;
        private SharedCode code;

        private Template(int columnCount, ObjList<BatchJitColumn> columns, int jitMode, int[] bindingTypes, IntList symbolSlots,
                         ObjList<Binding> bindings, SharedCode code) {
            this.columnCount = columnCount;
            this.columns = columns;
            this.jitMode = jitMode;
            this.bindingTypes = bindingTypes;
            this.symbolSlots = symbolSlots;
            this.bindings = bindings;
            this.code = code;
        }

        @Override
        public void close() {
            code = Misc.free(code);
        }

        /**
         * A filter that runs the template's code, with bindings of its own; the caller owns it.
         */
        BatchCompiledFilter newFilter(CairoConfiguration configuration) {
            final BatchCompiledFilter filter = new BatchCompiledFilter(configuration, this);
            filter.filter = code.retain();
            try {
                for (int i = 0, n = bindings.size(); i < n; i++) {
                    filter.bindings.add(bindings.getQuick(i).newFunction());
                }
                return filter;
            } catch (Throwable th) {
                Misc.free(filter, th);
                throw th;
            }
        }

        /**
         * Another template of the same code, which holds a reference of its own.
         */
        Template share() {
            return new Template(columnCount, columns, jitMode, bindingTypes, symbolSlots, bindings, code.retain());
        }
    }

    /**
     * Native code shared by the filters of the drivers and of the executions that run it, and held by the plan's
     * artifact cache; each holder releases its reference on its own thread.
     */
    static final class SharedCode extends CompiledFilter {
        private final AtomicInteger references = new AtomicInteger(1);

        @Override
        public void close() {
            if (references.decrementAndGet() == 0) {
                super.close();
            }
        }

        SharedCode retain() {
            references.incrementAndGet();
            return this;
        }
    }
}

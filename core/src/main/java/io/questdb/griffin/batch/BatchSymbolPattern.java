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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.regex.MatchSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.regex.SymbolKeySetProvider;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * A SYMBOL column matched against a pattern by the keys of the values that match it, which the pattern's function
 * finds in a dictionary. The filter that owns the keys finds them when it opens, in the dictionary of its input, and
 * the copies of the filter in the other drivers of a scan read them, see {@link #shareKeysFrom}. The first batch of an
 * execution brings that dictionary, or a driver's view of it, with the value count and generation the owner matched. A
 * later batch that brings another dictionary, see {@link DictionaryKeys}, has its own function find the keys again in
 * that dictionary; the copies read one scan, whose dictionary stays the one the owner matched, so the owner's keys
 * change only where no copy reads them.
 */
final class BatchSymbolPattern implements BatchKernel.Preparable, BatchKernel.State, BatchKernel.Bound, FixedWidthKernel {
    private final Batch batch = new Batch();
    private final int column;
    private final DictionaryKeys dictionaryKeys = new DictionaryKeys(this::translate);
    private final TextOperands.SymbolColumn symbol;
    // the call of the pattern, until the pattern prepares its function
    private FunctionExpression call;
    private SqlExecutionContext context;
    // the function matched a dictionary this execution, and releases what it holds when the execution ends
    private boolean isMatching;
    // the keys are the matched keys of the input's dictionary at open, which the first batch's dictionary may be a view of
    private boolean isOpenSnapshot;
    private IntList keys;
    private Function match;
    private long openGeneration;
    private int openSymbolCount;
    private BatchSymbolPattern owner;

    BatchSymbolPattern(FunctionExpression call, TextOperands.SymbolColumn symbol, int column) {
        this.call = call;
        this.symbol = symbol;
        this.column = column;
    }

    @Override
    public void bind(BatchView input) {
        final StaticSymbolTable dictionary = symbol.dictionary();
        if (isOpenSnapshot && dictionary != null) {
            isOpenSnapshot = false;
            final long generation = dictionary.getSymbolTableGeneration();
            if (generation != StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION && generation == openGeneration && dictionary.getSymbolCount() == openSymbolCount) {
                dictionaryKeys.of(dictionary);
            }
        }
        dictionaryKeys.bind(dictionary);
    }

    @Override
    public void close() {
        match = Misc.free(match);
    }

    @Override
    public void cursorClosed() {
        keys = null;
        context = null;
        isOpenSnapshot = false;
        dictionaryKeys.forget();
        if (isMatching) {
            isMatching = false;
            match.cursorClosed();
        }
    }

    @Override
    public long get(int row) {
        return keys.binarySearchUniqueList(symbol.key(row)) >= 0 ? 1 : 0;
    }

    @Override
    public void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        this.context = context;
        final SymbolTableSource symbols = input instanceof ScanSymbols scan ? scan.getScanSymbols() : input;
        if (owner == null) {
            observeMatch();
            isMatching = true;
            match.init(symbols, context);
            keys = ((SymbolKeySetProvider) match).getMatchedSymbolKeys();
        } else {
            keys = owner.keys;
        }
        // the input of a copy is the owner's scan, whose dictionary the owner matched
        if (symbols.getSymbolTable(column) instanceof StaticSymbolTable dictionary) {
            isOpenSnapshot = true;
            openGeneration = dictionary.getSymbolTableGeneration();
            openSymbolCount = dictionary.getSymbolCount();
        }
        dictionaryKeys.forget();
    }

    /** Creates the function of the pattern, which the compile of a plan, that keeps no kernel, creates none of. */
    @Override
    public void prepare(BatchExpressionCompiler compiler) throws SqlException {
        final FunctionExpression pattern = call;
        call = null;
        match = prepare(pattern, compiler.getInput(), null, compiler.getInstantiator(), compiler.getConfiguration(), compiler.getExecutionContext());
    }

    static Function prepare(FunctionExpression pattern, OutputSchema input, RecordMetadata metadata, FunctionInstantiator instantiator,
                            CairoConfiguration configuration, SqlExecutionContext context) throws SqlException {
        final FunctionExpression positive = pattern.getArgumentCount() == 1 ? (FunctionExpression) pattern.argumentAt(0) : pattern;
        final ObjList<Function> arguments = new ObjList<>(2);
        final IntList positions = new IntList(2);
        try {
            for (int i = 0; i < 2; i++) {
                arguments.add(BatchExpression.recordFunction(positive.argumentAt(i), input, metadata, instantiator, context, null));
                positions.add(positive.getArgumentPosition(i));
            }
            return MatchSymbolFunctionFactory.positivePatternFactory(pattern).newInstance(positive.getPosition(), arguments, positions,
                    configuration, context);
        } catch (Throwable th) {
            Misc.freeObjList(arguments, th);
            throw th;
        }
    }

    void shareKeysFrom(BatchSymbolPattern owner) {
        this.owner = owner;
    }

    private void observeMatch() {
        final BatchTestHooks.CompileObserver observer = context.getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onSymbolKeyMatch();
        }
    }

    private void translate(StaticSymbolTable dictionary) {
        observeMatch();
        batch.dictionary = dictionary;
        isMatching = true;
        try {
            match.init(batch, context);
        } catch (SqlException e) {
            // the function initialized with the same pattern when the filter opened, for another dictionary
            throw new AssertionError(e);
        }
        keys = ((SymbolKeySetProvider) match).getMatchedSymbolKeys();
    }

    /** The dictionary of a batch, as the pattern's function reads its column's. */
    private static final class Batch implements SymbolTableSource {
        private StaticSymbolTable dictionary;

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return dictionary;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return dictionary;
        }
    }
}

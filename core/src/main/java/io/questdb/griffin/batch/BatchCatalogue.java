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

import io.questdb.MessageBus;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.activity.CancelQueryFunctionFactory;
import io.questdb.griffin.engine.functions.catalogue.DumpMemoryUsageFunctionFactory;
import io.questdb.griffin.engine.functions.catalogue.DumpThreadStacksFunctionFactory;
import io.questdb.griffin.engine.functions.catalogue.FlushQueryCacheFunctionFactory;
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;

final class BatchCatalogue {
    static FixedWidthKernel cancel(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final FixedWidthKernel queryId = owner.argument(call.argumentAt(0), ColumnType.LONG, input);
        final Cancel cancel = new Cancel(owner.getExecutionContext().getCairoEngine().getQueryRegistry(), call.getPosition(), queryId);
        owner.register(cancel);
        return cancel;
    }

    static FixedWidthKernel operation(FunctionExpression call, BatchExpressionCompiler owner) {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        if (operation == ScalarLowering.Operation.TXID_CURRENT) {
            return row -> TxIDCurrentFunctionFactory.nextTxID();
        }
        owner.onOpen((symbols, context) -> context.getSecurityContext().authorizeSystemAdmin());
        return switch (operation) {
            case DUMP_MEMORY_USAGE -> row -> DumpMemoryUsageFunctionFactory.dump() ? 1 : 0;
            case DUMP_THREAD_STACKS -> row -> {
                DumpThreadStacksFunctionFactory.dumpThreadStacks();
                return 1;
            };
            case FLUSH_QUERY_CACHE -> {
                final MessageBus bus = owner.getExecutionContext().getMessageBus();
                yield row -> FlushQueryCacheFunctionFactory.flush(bus) ? 1 : 0;
            }
            case RELOAD_CONFIG -> {
                final CairoEngine engine = owner.getExecutionContext().getCairoEngine();
                yield row -> engine.getConfigReloader().reload() ? 1 : 0;
            }
            default -> throw new AssertionError(operation);
        };
    }

    static TextKernel user(FunctionExpression call, BatchExpressionCompiler owner) {
        final Principal principal = new Principal(call.getOverload().getScalarLowering() == ScalarLowering.Operation.SESSION_USER);
        owner.register(principal);
        return principal;
    }

    private static final class Cancel implements FixedWidthKernel, BatchKernel.State {
        private final int position;
        private final FixedWidthKernel queryId;
        private final QueryRegistry registry;
        private SqlExecutionContext context;

        Cancel(QueryRegistry registry, int position, FixedWidthKernel queryId) {
            this.registry = registry;
            this.position = position;
            this.queryId = queryId;
        }

        @Override
        public void cursorClosed() {
            context = null;
        }

        @Override
        public long get(int row) {
            return CancelQueryFunctionFactory.cancel(registry, context, queryId.get(row), position) ? 1 : 0;
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext context) {
            this.context = context;
        }
    }

    private static final class Principal extends Utf16Result implements BatchKernel.State {
        private final boolean session;
        private CharSequence principal;

        Principal(boolean session) {
            this.session = session;
        }

        @Override
        public void cursorClosed() {
            principal = null;
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext context) {
            principal = session ? context.getSecurityContext().getSessionPrincipal() : context.getSecurityContext().getPrincipal();
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            return principal;
        }
    }
}

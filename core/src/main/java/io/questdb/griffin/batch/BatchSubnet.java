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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;

final class BatchSubnet implements FixedWidthKernel {
    private final FixedWidthKernel address;
    private final boolean inclusive;
    private boolean active;
    private int mask;
    private int network;

    private BatchSubnet(FixedWidthKernel address, boolean inclusive) {
        this.address = address;
        this.inclusive = inclusive;
    }

    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        final int networkIndex = operation == ScalarLowering.Operation.IPV4_CONTAINED_BY || operation == ScalarLowering.Operation.IPV4_CONTAINED_BY_OR_EQUAL ? 1 : 0;
        final BoundExpression network = call.argumentAt(networkIndex);
        final FixedWidthKernel address = owner.argument(call.argumentAt(1 - networkIndex), ColumnType.IPv4, input);
        final BatchSubnet subnet = new BatchSubnet(address, operation == ScalarLowering.Operation.IPV4_CONTAINED_BY_OR_EQUAL
                || operation == ScalarLowering.Operation.IPV4_CONTAINS_OR_EQUAL);
        if ((network.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0 && owner.isRowIndependent(network)) {
            owner.prepare(call, networkIndex, networkIndex + 1,
                    (values, positions) -> subnet.prepare(values.getQuick(networkIndex).getStrA(null), positions.getQuick(networkIndex)));
            return subnet;
        }
        final TextKernel text = owner.text(network, input);
        return row -> {
            final CharSequence value = text.ascii(row);
            if (value == null) {
                return 0;
            }
            try {
                subnet.parse(value);
                return subnet.get(row);
            } catch (NumericException ignored) {
                return 0;
            }
        };
    }

    @Override
    public long get(int row) {
        return active && (((int) address.get(row) & mask) == network) ? 1 : 0;
    }

    private void parse(CharSequence text) throws NumericException {
        final long subnet = Numbers.getIPv4Subnet(text);
        mask = (int) subnet;
        network = (int) (subnet >> 32) & mask;
        active = inclusive || mask != -1 && mask != 32;
    }

    private void prepare(CharSequence text, int position) throws SqlException {
        active = false;
        if (text != null) {
            try {
                parse(text);
            } catch (NumericException ignored) {
                throw SqlException.$(position, "invalid argument: ").put(text);
            }
        }
    }
}

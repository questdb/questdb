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

package io.questdb.griffin.batch.window;

import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;

/**
 * The exponential moving average of the partition's rows up to the current one, as legacy's function computes it:
 * a row whose value is not finite, or of a volume-weighted average whose price or volume is not finite or whose
 * volume is not positive, leaves the average, which is NULL before the first row that sets it; with a decaying
 * alpha, every row moves the previous timestamp on, as legacy moves it (design Appendix A, W6).
 */
final class WindowEmaKernel implements WindowKernel {
    // the average, or the numerator and the denominator of a volume-weighted one, whether a row set them, and the
    // previous row's timestamp
    private static final int VALUE = 0;
    private static final int DENOMINATOR = VALUE + Double.BYTES;
    private static final int HAS_VALUE = DENOMINATOR + Double.BYTES;
    private static final int TIMESTAMP = HAS_VALUE + Long.BYTES;
    private static final int STATE_SIZE = TIMESTAMP + Long.BYTES;
    private final double alpha;
    private final boolean isVolumeWeighted;
    // the time constant of a decaying alpha in the designated timestamp's units, 0 for a fixed alpha
    private final long tau;

    WindowEmaKernel(boolean isVolumeWeighted, double alpha, long tau) {
        assert tau >= 0 && (tau > 0 || alpha > 0.0 && alpha <= 2.0) : "invalid EMA/VWEMA kernel parameters";
        this.isVolumeWeighted = isVolumeWeighted;
        this.alpha = alpha;
        this.tau = tau;
    }

    @Override
    public void initialize(long state) {
        Unsafe.putDouble(state + VALUE, Double.NaN);
        Unsafe.putDouble(state + DENOMINATOR, Double.NaN);
        Unsafe.putLong(state + HAS_VALUE, 0);
        Unsafe.putLong(state + TIMESTAMP, 0);
    }

    @Override
    public boolean readsTimestamps() {
        return tau != 0;
    }

    @Override
    public int stateSize() {
        return STATE_SIZE;
    }

    @Override
    public int stream(Batch batch, long output) {
        for (int i = 0; i < batch.count; i++) {
            final long state = Unsafe.getLong(batch.states + ((long) i << 3));
            final double value = Unsafe.getDouble(batch.values + ((long) i << 3));
            final double volume = isVolumeWeighted ? Unsafe.getDouble(batch.secondValues + ((long) i << 3)) : 0;
            final long timestamp = tau != 0 ? Unsafe.getLong(batch.timestamps + ((long) i << 3)) : 0;
            final boolean isSet = Unsafe.getLong(state + HAS_VALUE) != 0;
            if (isVolumeWeighted ? Numbers.isFinite(value) && Numbers.isFinite(volume) && volume > 0 : Numbers.isFinite(value)) {
                final double previous = Unsafe.getDouble(state + VALUE);
                // a volume-weighted state stays finite once set; an average that overflowed starts again
                if (isSet && (isVolumeWeighted || Numbers.isFinite(previous))) {
                    final double alpha = alphaOf(state, timestamp);
                    if (isVolumeWeighted) {
                        Unsafe.putDouble(state + VALUE, alpha * value * volume + (1 - alpha) * previous);
                        Unsafe.putDouble(state + DENOMINATOR, alpha * volume + (1 - alpha) * Unsafe.getDouble(state + DENOMINATOR));
                    } else {
                        Unsafe.putDouble(state + VALUE, alpha * value + (1 - alpha) * previous);
                    }
                } else {
                    Unsafe.putDouble(state + VALUE, isVolumeWeighted ? value * volume : value);
                    Unsafe.putDouble(state + DENOMINATOR, volume);
                    Unsafe.putLong(state + HAS_VALUE, 1);
                }
            }
            Unsafe.putLong(state + TIMESTAMP, timestamp);
            final long target = output + ((long) i << 3);
            if (!isVolumeWeighted) {
                // NULL until a row sets the average, whatever an anchor reset of a live view left in it
                Unsafe.putDouble(target, Unsafe.getLong(state + HAS_VALUE) != 0 ? Unsafe.getDouble(state + VALUE) : Double.NaN);
            } else {
                Unsafe.putDouble(target, Unsafe.getLong(state + HAS_VALUE) != 0
                        ? Unsafe.getDouble(state + VALUE) / Unsafe.getDouble(state + DENOMINATOR) : Double.NaN);
            }
        }
        return batch.count;
    }

    /**
     * The fixed alpha, or the alpha of the distance from the previous row's timestamp: 1 for a distance that is
     * not positive, {@code 1 - exp(-distance / tau)} otherwise.
     */
    private double alphaOf(long state, long timestamp) {
        if (tau == 0) {
            return alpha;
        }
        final long prev = Unsafe.getLong(state + TIMESTAMP);
        if (timestamp <= prev) {
            return 1.0;
        }
        final long udt = timestamp - prev;
        final double dt = udt >= 0 ? (double) udt : (double) (udt >>> 1) * 2.0 + (udt & 1L);
        return 1.0 - StrictMath.exp(-dt / tau);
    }
}

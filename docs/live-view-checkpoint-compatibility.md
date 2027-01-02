# Restoring live views across query engines

LEGACY and BATCH can resume a live view from the same checkpoint. Switching engines preserves the view's stored rows and resumes refresh from its recorded boundary.

## Bounded RANGE MAX over DOUBLE

Older writers could lose the head of the maximum queue when a negative zero expired while a positive zero was still in the frame. For example, the frame could still contain `+0, -1, -2` while the queue held only `-1, -2`.

On BATCH restore, the window rebuilds the maximum queue from the active rows. A compact checkpoint also contains a saved queue. A historical queue with missing nonpositive heads is accepted only when every retained value matches the corresponding suffix of the rebuilt queue, including its signed-zero bits. Refresh uses the recovered maximum for subsequent rows. Rows already emitted by the old writer keep their stored values.

## Anchored FIRST_VALUE IGNORE NULLS

An older writer of an anchored RANGE window with `EXCLUDE CURRENT ROW` could persist the wrong value after capturing the first non-null row. Current writers persist the captured value. An old checkpoint can encode a valid-looking zero that is indistinguishable from a genuine first value of zero. An ordinary restart uses the value on disk.

To correct a historical result, create a replacement live view under another name using the original query, refresh settings and resolved start boundary. For a view originally created with `START FROM BEGINNING`, use the same clause. For a view that started at a specific time or used `START FROM NOW`, use its original resolved timestamp. The source must contain the complete history required by that view, including the rows that could have established the first value. A history restored from backup can also supply those rows. If that history is unavailable, recovery of the original value requires another authoritative copy.

Allow the replacement to catch up and compare the affected keys and timestamps with the source before switching consumers. The same procedure can correct already materialized RANGE MAX rows. Use BATCH when rebuilding an affected signed-zero MAX.

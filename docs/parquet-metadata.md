# Parquet partition metadata file

## Goals

- Per-partition metadata file stored alongside `data.parquet` in the partition directory.
- Give optional access to statistics about each row group so that they can be pruned by the query planner.
- Give access (mandatory) to the parquet partition file's byte ranges, encodings, and compression for each column chunk
  of each row group to be able to decode data pulled from cold storage without the parquet footer.
- Store the QuestDB-specific metadata currently written as JSON in the parquet footer, avoiding the need to parse the
  parquet footer for this information.
- Usable with external parquet files.

## Background: current QuestDB parquet metadata

Currently stored under the `"questdb"` key in the parquet file's key-value metadata as JSON. This will be replaced by
the binary format below.

```json
{
  "version": 1,
  "schema": [
    {
      "column_type": 12,
      "column_top": 0,
      "format": 1
    },
    {
      "column_type": 5,
      "column_top": 256
    },
    {
      "column_type": 26,
      "column_top": 0,
      "ascii": true
    }
  ],
  "unused_bytes": 4096
}
```

## File format

Binary file encoded in little-endian. One file per partition, stored in the partition directory alongside`data.parquet`.

The file has a header with column descriptors, row group blocks in the middle, and a footer at the end. The committed
`_pm` file size is stored in the header's first 8 bytes (`PARQUET_META_FILE_SIZE`) and is patched last by the writer — readers
treat it as the MVCC commit signal. The footer ends with a 4-byte trailer that stores the footer length, so the latest
footer is at `PARQUET_META_FILE_SIZE - 4 - footer_length`. The parquet file size (separate concept) is stored in `_txn` field 3
for each partition. Row group blocks are referenced by offset from the footer. On update, only new/changed row group
blocks are appended; the footer reuses offsets to unchanged blocks. The file is small (typically tens of KB),
memory-mapped and cached in `TableReader`. Bloom filter bitsets are stored in the out-of-line region of each row group
block (inlined mode) or referenced from the parquet file (external mode), with offsets in the footer feature section.

**Callers never use the filesystem's reported file size to bound an `_pm` read or mapping.** The on-disk length may
include bytes from an in-progress, unpublished append and is not a valid commit boundary; only `PARQUET_META_FILE_SIZE` in the
header is. A reader mmaps the 32-byte header prefix, reads `PARQUET_META_FILE_SIZE`, then remaps to that size.

### Overview

```
                  _pm metadata file                                 data.parquet
                 +================================+                  +==========================+
                 | HEADER                         |                  |                          |
                 |  parquet_meta_file_size -------+--> end of file   |  ...column chunks...     |
                 |  feature_flags                 |                  |                          |
                 |  designated_timestamp          |         +------->|  dict page  | data pages |
                 |  sorting_column_count          |         |        |                          |
                 |  column_count                  |         |        +==========================+
                 |                                |         |
                 | COLUMN DESCRIPTORS             |         |
                 |  col 0: name, type, ..         |         |
                 |  col 1: name, type, ..         |         |
                 |  ...                           |         |
                 |                                |         |
                 | SORTING COLUMNS                |         |
                 |  col indices                   |         |
                 |                                |         |
                 | NAME STRINGS                   |         |
                 |                                |         |
                 | HEADER FEATURE SECTIONS        |         |
                 |  (if any flags set)            |         |
                 +--------------------------------+         |
                 | ROW GROUP BLOCK 0              |         |
                 |  num_rows                      |         |
                 |  chunk col 0:                  |         |
                 |    codec, encodings            |         |
                 |    byte_range_start  ----------+---------+
                 |    total_compressed            |
                 |    null_count                  |
                 |    flags                       |
                 |    min_stat, max_stat          |
                 |  chunk col 1: ...              |
                 |  ...                           |
                 | (out-of-line stats)            |
                 | (bloom filter bitsets)         |
                 | (dedup boundary keys)          |
                 +--------------------------------+
                 | ROW GROUP BLOCK 1              |
                 |  ...                           |
                 +--------------------------------+
                 |  ...                           |
                 +--------------------------------+
                 | FOOTER                         |
                 |  parquet_footer_offset         |
                 |  parquet_footer_length         |
                 |  row_group_count               |
                 |  unused_bytes                  |
                 |  prev_parquet_meta_file_size   |  (0 if first version; trailer at prev - 4)
                 |  footer_feature_flags          |  (per-footer flags)
                 |  entry 0: offset --------------+--> ROW GROUP BLOCK 0
                 |  entry 1: offset --------------+--> ROW GROUP BLOCK 1
                 |  ...                           |
                 | HEADER-FLAG FEATURE SECTIONS   |
                 |  bloom filter offsets          |
                 |  (if BLOOM_FILTERS set)        |
                 | FOOTER-FLAG FEATURE SECTIONS   |
                 |  payload per set optional bit, |
                 |  ascending bit order; fixed-   |
                 |  size sections advance by a    |
                 |  hardcoded width, variable-    |
                 |  size sections by an on-disk   |
                 |  size header                   |
                 |  CRC32                         |
                 |  FOOTER_LENGTH (4B)            |  <-- trailer at parquet_meta_file_size - 4
  _txn field 3:  +================================+
  parquet file size

```

The latest footer is located by `footer_offset = parquet_meta_file_size - 4 - FOOTER_LENGTH`, where
`FOOTER_LENGTH` is read from the 4-byte trailer at `parquet_meta_file_size - 4`.

**Update mode** - only changed blocks are appended; unchanged blocks are reused:

```
                 +================================+
                 | HEADER                         |
                 |  parquet_meta_file_size -------+--> end of new file (patched last)
                 +--------------------------------+
                 | ROW GROUP BLOCK 0              |  <-- unchanged, kept in place
                 +--------------------------------+
                 | ROW GROUP BLOCK 1              |  <-- was merged, old data now dead
                 +--------------------------------+
                 | (old footer)                   |  <-- prev version, still readable via chain
                 | (old trailer)                  |  <-- still valid for older parquet_meta_file_size
                 +--------------------------------+
                 | ROW GROUP BLOCK 1'             |  <-- new version of block 1
                 +--------------------------------+
                 | ROW GROUP BLOCK 2              |  <-- newly appended
                 +--------------------------------+
                 | FOOTER (new)                   |
                 |  prev_parquet_meta_file_size --+-->|old trailer| (trailer at prev - 4 gives old footer)
                 |  entry 0: offset --------------+--> BLOCK 0  (old, reused)
                 |  entry 1: offset --------------+--> BLOCK 1' (new)
                 |  entry 2: offset --------------+--> BLOCK 2  (new)
                 |  CRC32                         |
                 |  FOOTER_LENGTH (4B)            |  <-- new trailer at end
  _txn field 3:  +================================+
  parquet file size (new)

```

Readers pinned to the previous snapshot's `parquet_meta_file_size` still see the old trailer at their
snapshot's end-of-file and walk the `prev_parquet_meta_file_size` chain to the footer matching their
`_txn` parquet-size token.

### Feature flags

`_pm` has two independent `u64` feature-flag fields:

- `FEATURE_FLAGS` in the header applies file-wide. It covers every footer in
  the MVCC chain and is the right place for capabilities that are the same for
  every snapshot of the file.
- `FOOTER_FEATURE_FLAGS` in each footer applies only to that footer. Two
  footers reachable via `PREV_PARQUET_META_FILE_SIZE` can carry different sets of
  footer flags, enabling per-snapshot feature sections.

Both fields share the same bit policy:

- **Bits 0-31**: optional - unknown bits may be ignored.
- **Bits 32-63**: required - unknown bits must cause the reader to reject the file (or, for footer flags, the specific footer the reader is about to use).

Header-flag sections live at the end of the header (after name strings),
in bit order.

Inside the footer, sections appear in two groups: header-flag-gated
sections first (currently just the bloom filter section, sized from
header info), then footer-flag-gated sections in ascending bit order.
The walker starts at `entries_end + bloom_section_size` and steps
forward over each set known bit. Fixed-size sections (e.g. `SEQ_TXN`)
advance by a hardcoded byte width determined by the bit; variable-size
sections (e.g. `SCRATCHPAD`) parse a length header on disk to advance.

An older reader that doesn't recognize a footer-flag bit ignores it
entirely. Bloom is at its unchanged offset (right after row group
entries), so old readers find it correctly regardless of which
footer-flag bits are set. New footer-flag bits live in the optional
range (0-31), so old readers tolerate the bits and skip the trailing
bytes (still CRC-covered).

`FOOTER_LENGTH` from the trailer bounds the whole region.

#### Defined feature flags

**Header flag bits:**

| bit | name                   | dependency | header section                                                                                                           | footer section                                                                                                                                 |
| --- | ---------------------- | ---------- | ------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| 0   | BLOOM_FILTERS          | none       | `4 + bloom_col_count * 4` bytes: `[u32 bloom_col_count][u32; bloom_col_count]` column indices (sorted ascending, unique) | `row_group_count * bloom_col_count * 4` bytes: inlined offsets (`>>3`) into `_pm`; `0` = absent                                                |
| 1   | BLOOM_FILTERS_EXTERNAL | bit 0      | none (shares bit 0 header section)                                                                                       | entry width grows from 4 to 16 bytes: `[(u64 offset, u64 length); row_group_count * bloom_col_count]` into the parquet file; `(0, 0)` = absent |
| 2   | SORTING_IS_DTS_ASC     | none       | none                                                                                                                     | none                                                                                                                                           |
| 3   | SQUASH_TRACKER         | none       | 8 bytes: `i64` squash tracker value (set when ≠ -1)                                                                      | none                                                                                                                                           |

Bit 0 is only set when at least one column has a bloom filter. Bit 1 cannot be set without bit 0; the reader rejects the
file otherwise. Feature sections are ordered by bit position.

**Footer flag bits:**

| bit | name               | footer section                                                                                                                                   |
| --- | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| 0   | SEQ_TXN            | 8 bytes: `i64` per-snapshot apply-time `seqTxn`. Set when ≠ -1.                                                                                  |
| 1   | SCRATCHPAD         | Variable size: `[u32 entry_count][(u32 code, u32 length, u8[length] content)*]`. Opaque TLV. Capped at `MAX_SCRATCHPAD_SIZE` (1 MiB) per footer. Also carries the reserved `DEDP` (`0x44454450`) dedup sort entry when present. |
| 2   | HEADER_ASCII_VALID | None. Readers trust the `IS_ASCII` column flags of the header for every row group of this snapshot. See "ASCII flags" below.                     |
| 32  | INDEX_ROW_MAP      | Required. `8 + 8 * ROW_GROUP_COUNT` bytes: `[u64 index_row_count][u64 index_row_lo; ROW_GROUP_COUNT]`. See "Index row map" below.               |

Header bit 2 (SORTING_IS_DTS_ASC) indicates that the partition's sorting order is implicitly the designated timestamp column in ascending order. The
on-disk `SORTING_COLUMN_COUNT` is 0 and the SORTING_COLUMNS section is absent, but readers treat the partition as sorted
by `[DESIGNATED_TIMESTAMP]` ascending. The designated timestamp column's DESCENDING flag must not be set. This flag is
only valid when `DESIGNATED_TIMESTAMP >= 0`; writers must not set it when `DESIGNATED_TIMESTAMP` is -1.

QuestDB-managed parquet snapshots represented by `_pm` always normalize `column_top` to `0`. Null prefixes are
materialized directly into parquet chunks/pages, and `_pm` pruning relies on per-chunk `NULL_COUNT` rather than
file-level `column_top` metadata.

### Dedup sort version

Entry `i` claims that the rows of row group `i` are in dedup key order within each designated timestamp.

- Layout: stored as the last TLV entry of the `SCRATCHPAD` section (bit 1) with reserved code `0x44454450` (`"DEDP"`):
  `[u64 bound_parquet_footer_offset][u32 bound_parquet_footer_length][u32 key_offset_shifted; ROW_GROUP_COUNT][i64 dedup_sort_version; ROW_GROUP_COUNT]` (`12 + 12 * ROW_GROUP_COUNT` bytes).
  - Binding the entry to `(parquet_footer_offset, parquet_footer_length)` ensures that if an older release copies the
    scratchpad across an in-place O3 update, the moved footer offset invalidates the entry on re-upgrade. Keeping it
    inside `SCRATCHPAD` leaves `INDEX_ROW_MAP` (bit 32) immediately before the CRC so older Rust and Java readers both
    locate `INDEX_ROW_MAP` accurately.
  - Each `key_offset_shifted` stores the absolute `_pm` byte offset right-shifted by 3 (`actual = value << 3`) of the
    row group's out-of-line boundary keys entry, or `0` when the row group stores no keys. In-place updates reuse the
    prior offset for kept row groups without copying their key bytes.
  - Each out-of-line entry sits at an 8-byte-aligned offset immediately after the row group block's out-of-line region
    (stats and inlined bloom filters): `[u32 first_len][u32 last_len][u8 first[first_len]][u8 last[last_len]]`. Both
    lengths must be non-zero, and the entry must fall within `[32, footer_offset)`.
  - `first` and `last` hold the dedup keys of the first and the last row of the row group, encoded by `dedup_key.rs` so
    that the bytes compare like the keys. Writers omit both keys (writing offset `0`) when the row group's dedup sort
    version is `-1`, when either key is empty, or when either encoded key exceeds `MAX_DEDUP_SORT_KEY_BYTES` (4096 bytes /
    4 KiB).
  - The versions follow the offset table at `section_start + 4 * ROW_GROUP_COUNT`, so a reader that needs only them
    reads them directly without reading any out-of-line keys.
- Value: the table's dedup version (`_meta` offset 64) the rows were sorted under; `-1` makes no claim. A footer
  without the section makes no claim for any row group.
- Order: the non-timestamp keys in column id order, compared as WAL apply compares them: fixed-width values as
  signed integers of their width, variable-width values by length and then bytes. A 32-byte value compares as two
  signed 16-byte integers, bytes 16 to 31 first.
- The claim is per row group: a timestamp that crosses a row group boundary is two sorted runs, not one.
- A reader uses the order only when the entry equals the table's current dedup version.
- Writers:
  - An O3 commit that creates the parquet file of a new partition writes the commit's dedup version for every
    row group: the file holds only O3 rows, which the commit sorted.
  - An O3 commit that updates or rewrites an existing parquet file keeps the entry of every row group it reuses.
    It writes its dedup version for a row group it writes with the rows in key order, and `-1` for any other row
    group it writes.
  - A commit writes `-1` for every row group it writes when it does not deduplicate, and when its keys are not in
    column id order: WAL apply compares the keys in the order of the table's columns, and a change of a key's type
    moves the key to the end of them while it keeps its column id.
  - In any other commit, a row group of O3 rows only is in key order, and an unsorted dedup merge sorts its merge
    index and claims the commit's version. A stored-order merge writes the version when the designated timestamp is
    the only key, when its merged row groups already claim it with ordered boundaries, or (on a tail-append merge)
    when a scan finds no unordered timestamps.
  - A rewrite that copies a row group's bytes keeps its entry. A copy that changes the schema (a column added,
    dropped or with a new type) or re-encodes the row group writes `-1`: a column it drops or reads as NULL may be
    a key of that version.
  - A conversion of a native partition writes the table's dedup version for every row group when the partition is
    plain and has the dedup sorted bit in `_txn`. Otherwise it checks the rows of each row group, and writes the
    version for a row group in key order and `-1` for any other.
  - Delta base compaction writes every row group under the dedup version it captured (whenever dedup is enabled).
- Key types: the claim is for the rows as a reader decodes them. OSS writers write `-1` for every row group when a
  key has a type whose values parquet does not give back with the bytes the commit sorted them by: `BINARY`,
  `LONG128` and `ARRAY` keys make no claim (Delta base compaction does not filter these out). `FLOAT` and `DOUBLE`
  keys do: parquet stores every NaN as a NULL, which decodes as one NaN, and WAL apply compares every NaN as that
  one NaN.

### Index row map

The symbol indexes of a parquet partition live next to `data.parquet` and store, for each key, the rows that
hold it. They store **index rows** rather than partition rows. Row group `i` occupies index rows
`[index_row_lo[i], index_row_lo[i] + NUM_ROWS[i])`; `index_row_count` is the number of index rows the indexes
cover, rows of replaced row groups included.

Without the `INDEX_ROW_MAP` section, the footer uses the identity map: row group `i` starts at the sum of the
preceding row groups' `NUM_ROWS`, and `index_row_count` is the partition row count. Writers that build a new
`data.parquet` (conversion, rewrite, compaction) always produce the identity map and index the file afresh.

An in-place O3 update changes the row layout of the live file. It keeps the index rows of the row groups it
kept (wherever they sit in the new footer: the parquet writer reports each row group's origin, and the update
checks it against the byte offset of the first column chunk) and gives the row groups it wrote fresh index rows
from `index_row_count` upwards, in row group order. A dropped or replaced row group's index rows stay
unreferenced. The update rebuilds the symbol indexes at these index rows under a new column name txn, next to
the committed index files that readers of the committed snapshot keep using, and `_cv` moves to the new name in
the same `_txn`. A reader asks the index for the index rows of each row group it reads, in footer order, and
maps a result back to its row group position by subtracting `index_row_lo`.

The writer omits the section when the resolved map is the identity map, for example after an update that only
appended row groups after the last one. The bit is in the required range: a reader that ignored the map would
resolve index rows at the wrong row group, so an older reader rejects such a footer instead.

The section is the last footer-flag section, immediately before the CRC.

### File header

| offset | size | field                   | type | description                                                                                                         |
| ------ | ---- | ----------------------- | ---- | ------------------------------------------------------------------------------------------------------------------- |
| 0      | 8    | PARQUET_META_FILE_SIZE  | u64  | total committed `_pm` file size; patched last by the writer and acts as the MVCC commit signal (not covered by CRC) |
| 8      | 8    | FEATURE_FLAGS           | u64  | bitmask of header feature flags (see "Defined feature flags" above)                                                 |
| 16     | 4    | DESIGNATED_TIMESTAMP    | i32  | index of the designated timestamp in descriptors (or -1)                                                            |
| 20     | 4    | SORTING_COLUMN_COUNT    | u32  |                                                                                                                     |
| 24     | 4    | COLUMN_COUNT            | u32  |                                                                                                                     |
| 28     | 4    | RESERVED                | u32  | must be 0 (alignment padding)                                                                                       |
| 32     | ..   | COLUMN_DESCRIPTORS      |      | COLUMN_COUNT * Column descriptor (32B each)                                                                         |
| ..     | ..   | SORTING_COLUMNS         |      | SORTING_COLUMN_COUNT * Sorting column (4B each)                                                                     |
| ..     | ..   | NAME_STRINGS            |      | Column names, each `[utf8 bytes]`; length from descriptor's NAME_LENGTH                                             |
| ..     | ..   | HEADER FEATURE SECTIONS |      | Feature-flag-gated sections, in bit order. See "Bloom filters" below.                                               |

The latest footer lives at `PARQUET_META_FILE_SIZE - 4 - FOOTER_LENGTH`, where `FOOTER_LENGTH` is read from the 4-byte trailer at
`PARQUET_META_FILE_SIZE - 4`. Readers do not consult `ff.length()` / `stat()` — the filesystem size is not a commit boundary.

For a column to be the designated timestamp it must comply to these rules:

- It must be the first column in sorting columns, sorted in `ascending` order
- The column type must be `timestamp`
- The column repetition must be `required` (no nulls allowed)

### Column descriptor (32 bytes)

Per-column metadata. Written once in the header, applies across all row groups.

| offset | size | field          | type | description                                                                                                   |
| ------ | ---- | -------------- | ---- | ------------------------------------------------------------------------------------------------------------- |
| 0      | 8    | NAME_OFFSET    | u64  | offset from the file start to column name (utf-8 encoded, not null-terminated)                                |
| 8      | 4    | ID             | i32  | index of the column related to QuestDB schema (or -1)                                                         |
| 12     | 4    | TYPE           | i32  | QuestDB column type code                                                                                      |
| 16     | 4    | FLAGS          | i32  | Column flags                                                                                                  |
| 20     | 4    | FIXED_BYTE_LEN | i32  | For FIXED_LEN_BYTE_ARRAY physical type: the fixed length in bytes (matches parquet type_length). 0 otherwise. |
| 24     | 4    | NAME_LENGTH    | u32  | length of the column name in bytes                                                                            |
| 28     | 1    | PHYSICAL_TYPE  | u8   | Parquet physical type: 0=BOOLEAN, 1=INT32, 2=INT64, 3=INT96, 4=FLOAT, 5=DOUBLE, 6=BYTE_ARRAY, 7=FIXED_LEN_BA  |
| 29     | 1    | MAX_REP_LEVEL  | u8   | Maximum repetition level (0 for non-nested columns)                                                           |
| 30     | 1    | MAX_DEF_LEVEL  | u8   | Maximum definition level (0 for required, 1 for optional)                                                     |
| 31     | 1    | RESERVED       | u8   | Reserved, must be 0                                                                                           |

#### Column flags

| bit offset | bit size | field               | type | description                              |
| ---------- | -------- | ------------------- | ---- | ---------------------------------------- |
| 0          | 1        | LOCAL_KEY_IS_GLOBAL | i1   | Symbol                                   |
| 1          | 1        | IS_ASCII            | i1   | Varchar, see "ASCII flags"               |
| 2          | 2        | FIELD_REPETITION    | u2   | 0 = Required, 1 = Optional, 2 = Repeated |
| 4          | 1        | DESCENDING          | i1   | For sorted column, 1 = Descending        |
| 5          | 27       | RESERVED            |      | Reserved, must be 0                      |

#### ASCII flags

A reader that knows every value of a VARCHAR chunk is ASCII skips UTF-8 handling. It may assume that
only when the metadata says so, and a flag that says so wrongly gives wrong query results.

The ASCII flag lives on each column chunk (the `IS_ASCII` bit of the chunk's FLAGS, see "Column
chunk"): every value of that chunk is ASCII. A row group block never changes, so the flag holds in
every snapshot that refers to the block. Only a writer that checked the values of the chunk sets it:
every writer flags the chunks it writes by the bytes of their values, whatever the rest of the column
holds, and a writer that copies a row group into a new file copies the flags of its chunks from the
`_pm` of the old file. The per-value ASCII bit of QuestDB's native VARCHAR storage does not count: a
SQL copy keeps the bit of the value it copies, which a scan of an older version could have set over
non-ASCII bytes. A flag that describes a whole column, the header's `IS_ASCII` or the `ascii` of the
QuestDB metadata in the parquet footer, never flags a chunk: no writer checked it chunk by chunk, and
QuestDB 9.3.4 and 9.3.5 left the footer's true over non-ASCII values. A `_pm` built from the parquet
file alone, without the `_pm` of the file it describes, flags no chunk.

The header's `IS_ASCII` column flag comes from QuestDB 10.2.0 and older, which set it when they
created the file and trusted it alone; later versions do not set it. The header is written once and
every snapshot of the file shares it, so no later update can clear the flag. Readers and writers
trust it for the first snapshot of the chain without a check, and it can be wrong there: QuestDB
9.4.0 to 10.2.0 built some first snapshots from a parquet footer whose `ascii` 9.3.4 or 9.3.5 left
true over non-ASCII values ([#8570](https://github.com/questdb/questdb/issues/8570)).

The `HEADER_ASCII_VALID` footer flag says that every column the header flags is still ASCII in all
row groups of the snapshot, as far as the writer of the footer knows. An update that adds or
replaces row groups sets it only when every chunk it writes of a flagged column is flagged ASCII,
and the previous snapshot carries the answer for the row groups it keeps: it is the first of the
chain or carries `HEADER_ASCII_VALID`, or the update decoded the flagged columns of those row groups
and found their values ASCII. The parquet footer's `ascii` cannot answer, for the reason above. A
footer that keeps the row groups of the previous one inherits its answer. So the flag does not prove
that the values were checked: an in-place update that writes ASCII values into a file whose first
snapshot is wrong sets `HEADER_ASCII_VALID` over the wrong flag.

A reader takes a chunk for ASCII when the chunk flag is set, or when the header flags the column
and the snapshot is the first of the chain (`PREV_PARQUET_META_FILE_SIZE` is 0) or carries
`HEADER_ASCII_VALID`.

A `_pm` that 10.2.0 or older updated in place has a later footer without `HEADER_ASCII_VALID`, so
its header flags are unproven and its values read as not ASCII, until an update decodes the flagged
columns of the row groups it keeps and sets the flag again. The update decodes only when the bit can
follow, and clears the footer's `ascii` of a column it finds non-ASCII, so a partition pays the decode
once.

### Sorting column (4 bytes)

Alignment: 4 bytes.

| offset | size | field | type | description                                          |
| ------ | ---- | ----- | ---- | ---------------------------------------------------- |
| 0      | 4    | INDEX | u32  | Ordinal position of the column in column descriptors |

### Row group blocks

Written sequentially after the header. Each block holds the column chunk metadata for one row group. Column chunks are
fixed-size (64 bytes), so block size = 8 + COLUMN_COUNT * 64. On update, new/changed blocks are appended after the old
footer; unchanged blocks are left in place and referenced by the new footer.

Blocks must be aligned to 8 bytes so that the offset in the footer can be stored as a u32 (actual offset = value << 3).

For types > 8 bytes (LONG128, UUID, LONG256), min/max stat values are stored out-of-line immediately after the column
chunks. When inlined bloom filters are present (feature flag bit 0 set, bit 1 clear), bloom filter bitsets follow the
out-of-line stats, each padded to 8-byte alignment. When a row group stores dedup boundary keys, an 8-byte-aligned
`[u32 first_len][u32 last_len][first][last]` entry follows after the out-of-line region. All out-of-line data is part
of the row group block and written together with it. References to the bitsets and dedup boundary keys live in the
corresponding footer feature sections, not in the column chunk struct.

#### Row group block

| offset | size | field         | type | description                            |
| ------ | ---- | ------------- | ---- | -------------------------------------- |
| 0      | 8    | NUM_ROWS      | u64  |                                        |
| 8      | ..   | COLUMN_CHUNKS |      | COLUMN_COUNT * Column chunk (64B each) |

### Column chunk (64 bytes)

Per-column-chunk metadata needed to locate and decode data from the parquet file.

| offset | size | field            | type | description                                                                                                                       |
| ------ | ---- | ---------------- | ---- | --------------------------------------------------------------------------------------------------------------------------------- |
| 0      | 1    | CODEC            | u8   | parquet CompressionCodec enum: 0=UNCOMPRESSED, 1=SNAPPY, 2=GZIP, 3=LZO, 4=BROTLI, 5=LZ4, 6=ZSTD, 7=LZ4_RAW                        |
| 1      | 1    | ENCODINGS        | u8   | bitmask: bit 0=PLAIN, 1=RLE_DICTIONARY, 2=DELTA_BINARY_PACKED, 3=DELTA_LENGTH_BYTE_ARRAY, 4=DELTA_BYTE_ARRAY, 5=BYTE_STREAM_SPLIT |
| 2      | 1    | STAT_FLAGS       | u8   |                                                                                                                                   |
| 3      | 1    | STAT_SIZES       | u8   | low nibble = MIN_STAT byte size (inline only), high nibble = MAX_STAT byte size (inline only)                                     |
| 4      | 4    | FLAGS            | u32  | bit 0 = IS_ASCII (Varchar): every value of the chunk is ASCII, see "ASCII flags". Bits 1-31 are reserved, must be 0.              |
| 8      | 8    | NUM_VALUES       | u64  | total values (may differ from row count for arrays)                                                                               |
| 16     | 8    | BYTE_RANGE_START | u64  | byte offset in parquet file to chunk start (dictionary page offset if present, else data page offset)                             |
| 24     | 8    | TOTAL_COMPRESSED | u64  | total compressed bytes of all pages                                                                                               |
| 32     | 8    | NULL_COUNT       | u64  | number of nulls; mandatory for QuestDB-managed `_pm` files                                                                        |
| 40     | 8    | DISTINCT_COUNT   | u64  | number of distinct values                                                                                                         |
| 48     | 8    | MIN_STAT         | u64  | inline min value (parquet physical-width LE bytes, low bytes of the u64) or OOL reference (see Stat encoding)                     |
| 56     | 8    | MAX_STAT         | u64  | inline max value (parquet physical-width LE bytes, low bytes of the u64) or OOL reference (see Stat encoding)                     |

#### STAT_FLAGS interpretation

| bit offset | bit size | field                  | type | description                            |
| ---------- | -------- | ---------------------- | ---- | -------------------------------------- |
| 0          | 1        | MIN_STAT_PRESENT       | i1   | Indicates if MIN_STAT is present       |
| 1          | 1        | MIN_STAT_INLINED       | i1   | Indicates if MIN_STAT is inlined       |
| 2          | 1        | MIN_STAT_VALUE_EXACT   | i1   | Indicates if MIN_STAT value is exact   |
| 3          | 1        | MAX_STAT_PRESENT       | i1   | Indicates if MAX_STAT is present       |
| 4          | 1        | MAX_STAT_INLINED       | i1   | Indicates if MAX_STAT is inlined       |
| 5          | 1        | MAX_STAT_VALUE_EXACT   | i1   | Indicates if MAX_STAT value is exact   |
| 6          | 1        | DISTINCT_COUNT_PRESENT | i1   | Indicates if DISTINCT_COUNT is present |
| 7          | 1        | NULL_COUNT_PRESENT     | i1   | Indicates if NULL_COUNT is present     |

#### Stat encoding

`MIN_STAT` and `MAX_STAT` hold parquet stat bytes verbatim — at parquet physical type width and in parquet-native units.
No QuestDB-side conversion (no narrowing, no Date days-to-millis, no Timestamp millis-to-micros, no INT96-to-nanos)
happens between the parquet file and the `_pm` slot. Readers that need a QuestDB-native interpretation must apply it
themselves at read time, using the column's physical type and logical type from the parquet schema.

Readers consume inline stats at parquet physical type width:

Inline placement is gated purely by stat byte width: stats whose `min_value`/`max_value` payloads are 1..=8 bytes
inline into the u64 slot, longer payloads spill out-of-line. The QuestDB column type does not constrain placement, so a
short variable-length stat (e.g., a 4-byte `VARCHAR` min) can occupy the slot the same way a primitive stat does.

| parquet physical type | inline width                             | placement in u64 slot                                |
| --------------------- | ---------------------------------------- | ---------------------------------------------------- |
| BOOLEAN               | 1 byte                                   | low byte holds 0 or 1; remaining 7 bytes are zero    |
| INT32 / FLOAT         | 4 bytes                                  | low 4 bytes hold the LE value; high 4 bytes are zero |
| INT64 / DOUBLE        | 8 bytes                                  | the full u64 holds the LE value                      |
| FIXED_LEN_BYTE_ARRAY  | `fixed_byte_len` bytes when `<= 8`       | low `fixed_byte_len` bytes; rest zero                |
| BYTE_ARRAY            | up to 8 bytes when the stat payload fits | low `STAT_SIZES.min/max_size` bytes; rest zero       |
| INT96                 | always out-of-line (12 bytes)            | u64 slot holds the OOL reference                     |

When stats are stored out-of-line (`MIN_STAT_INLINED` / `MAX_STAT_INLINED` clear), the u64 slot encodes a reference into
the row group block's out-of-line region as `(offset << 16) | length`. The OOL bytes are the same parquet stat bytes,
verbatim, with no width or unit conversion.

Stats with payload width 1..=8 bytes inline into the slot; stats with payload width > 8 bytes (e.g., LONG128, UUID,
LONG256, INT96, or long VARCHAR/STRING values) MUST be stored out-of-line immediately after the row group blocks that
reference them. In practice this means primitive stats for fixed-size types of <= 8 bytes (BOOLEAN, BYTE, SHORT, CHAR,
INT/FLOAT/IPv4, LONG/DOUBLE/DATE/TIMESTAMP) always inline, and short SYMBOL/VARCHAR/STRING stats can also inline when
the payload fits.

Inline stats for narrow signed types (BYTE, SHORT, GeoByte, GeoShort) backed by parquet INT32 occupy 4 bytes (the
parquet physical width), not the QuestDB-native 1- or 2-byte width: skip-pruning code reads the slot at parquet
physical width, so a sub-physical encoding would round-trip negatives incorrectly.

QuestDB-managed `_pm` files always set `NULL_COUNT_PRESENT`. Readers use `NULL_COUNT == NUM_VALUES` as the all-null fast
path when deciding whether a parquet column chunk needs to be fetched and decoded.

### Bloom filters

Bloom filter metadata is gated by feature flag bits 0 and 1 in the header.

**Header section** (bit 0, after name strings): declares which columns have bloom filters.

| offset | size                | field                | type  | description                                |
| ------ | ------------------- | -------------------- | ----- | ------------------------------------------ |
| 0      | 4                   | BLOOM_COL_COUNT      | u32   | number of columns with bloom filters (> 0) |
| 4      | BLOOM_COL_COUNT * 4 | BLOOM_FILTER_COLUMNS | u32[] | column indices, sorted ascending, unique   |

All indices must satisfy `index < COLUMN_COUNT`. The reader rejects the file otherwise.

**Footer section** (bit 0, after row group entries, before footer-flag sections): dense `ROW_GROUP_COUNT * BLOOM_COL_COUNT` matrix,
row-major. Entry `[rg_idx * BLOOM_COL_COUNT + pos]` where `pos` is the column's position in `BLOOM_FILTER_COLUMNS`.

- **Inlined (bit 1 = 0)**: each entry is a `u32` — the absolute `_pm` offset right-shifted by 3. `0` = absent for that
  `(row_group, bloom_col)` pair.
- **External (bit 1 = 1)**: each entry is `(u64 offset, u64 length)` into the parquet file. `(0, 0)` = absent.

**Bitset storage**:

- **Inlined**: bitsets live in the row group block's out-of-line region, padded to 8-byte alignment. At the offset:
  `[i32 LENGTH][bitset bytes]`.
- **External**: bitsets live in the parquet file. The footer section entry gives offset and length.

**Invariants**:

- Bit 0 is only set when at least one column has a bloom filter. If no columns have bloom filters, neither bit is set
  and no sections are written.
- Bit 1 requires bit 0; setting bit 1 alone is invalid.
- `BLOOM_FILTER_COLUMNS` is fixed at file creation time. Update mode does not rewrite the header; compaction (full
  rewrite) changes which columns have bloom filters.
- A column can be in `BLOOM_FILTER_COLUMNS` but absent in some row groups (sentinel value `0` or `(0, 0)`).

#### Bloom filter bitset (inlined)

| offset | size | field  | type | description                                           |
| ------ | ---- | ------ | ---- | ----------------------------------------------------- |
| 0      | 4    | LENGTH | i32  | length of the bloom filter bitset in bytes (not bits) |
| 4      | ..   | BITSET |      | bloom filter bitset                                   |

### Scratchpad

Opaque TLV section gated by footer flag bit 1 (`SCRATCHPAD`). Variable
size, written in footer-flag bit order after `SEQ_TXN`.

| offset                         | size | field       | type | description                                |
| ------------------------------ | ---- | ----------- | ---- | ------------------------------------------ |
| 0                              | 4    | ENTRY_COUNT | u32  | number of entries; > 0 when the bit is set |
| 4 + Σ(8 + length\[i\] for i<n) | 4    | CODE        | u32  | consumer-defined magic                     |
| .. + 4                         | 4    | LENGTH      | u32  | length of `CONTENT` in bytes               |
| .. + 4                         | ..   | CONTENT     |      | opaque bytes, no padding/alignment         |

The reader walks entries in insertion order. `scratchpad_entry(code)`
returns the first entry whose code matches; duplicate codes are not
rejected.

**Validation:**

- `ENTRY_COUNT == 0` with the bit set → `InvalidValue` (writer omits
  the bit when no entries are present).
- Any entry header or content extending past the CRC offset →
  `Truncated`.
- Total payload (4 + Σ(8 + length\[i\])) > `MAX_SCRATCHPAD_SIZE` (1
  MiB) → `InvalidValue`. The cap is a defensive guard; real entries
  are tens to hundreds of bytes. Writers also `debug_assert!` the cap.

**MVCC semantics.** Each footer carries its own scratchpad. The update
writer silently inherits the prior footer's entries when its
`set_scratchpad_entries` setter is not called (unlike `SEQ_TXN`, where
forgetting the setter triggers a `debug_assert!`). Stale-entry impact
is bounded — the worst case is a stale etag that surfaces loudly as
`412 Precondition Failed` on the next backend GET. Walking the chain
back via `PREV_PARQUET_META_FILE_SIZE` returns each footer's
scratchpad as it was at that snapshot.

### Footer

The parquet file size is stored in `_txn` field 3. The reader locates the latest footer via the trailer at
`PARQUET_META_FILE_SIZE - 4`: `footer_offset = PARQUET_META_FILE_SIZE - 4 - FOOTER_LENGTH`. For MVCC, the reader walks
the chain via `PREV_PARQUET_META_FILE_SIZE` on each footer — the same size-then-trailer indirection that the header
uses for the latest footer, so each walk-back step re-validates the previous footer's location through its own
trailer.

The CRC covers all bytes after `PARQUET_META_FILE_SIZE`: `[8, CRC_field)`. This protects feature flags, column
descriptors, row group blocks, and footer content, while excluding the mutable `PARQUET_META_FILE_SIZE` field at
offset 0. It is located via `FOOTER_LENGTH`: `CRC offset = footer_start + FOOTER_LENGTH - 4`.

| offset | size | field                        | type | description                                                                                                                                            |
| ------ | ---- | ---------------------------- | ---- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 0      | 8    | PARQUET_FOOTER_OFFSET        | u64  | byte offset in the parquet file where the parquet footer starts                                                                                        |
| 8      | 4    | PARQUET_FOOTER_LENGTH        | u32  | length of the parquet footer in bytes                                                                                                                  |
| 12     | 4    | ROW_GROUP_COUNT              | u32  |                                                                                                                                                        |
| 16     | 8    | UNUSED_BYTES                 | u64  | accumulated dead bytes in the parquet file (old footers + replaced row group data)                                                                     |
| 24     | 8    | PREV_PARQUET_META_FILE_SIZE  | u64  | committed `_pm` file size at the previous snapshot (0 if first); walk back via trailer at `prev - 4`                                                   |
| 32     | 8    | FOOTER_FEATURE_FLAGS         | u64  | per-footer feature flags; independent of the header's FEATURE_FLAGS                                                                                    |
| 40     | ..   | ROW_GROUP_ENTRIES            |      | ROW_GROUP_COUNT * Row group entry (4B each)                                                                                                            |
| ..     | ..   | HEADER_FLAG_FEATURE_SECTIONS |      | Header-flag-gated sections (currently: bloom filter offsets if `BLOOM_FILTERS` set), in bit order                                                      |
| ..     | ..   | FOOTER_FLAG_FEATURE_SECTIONS |      | Footer-flag-gated sections in ascending bit order (`SEQ_TXN`, `SCRATCHPAD`, `INDEX_ROW_MAP`). May be empty.                                            |
| ..     | 4    | CHECKSUM                     | u32  | CRC32 over bytes `[8, this field)` — all content after `PARQUET_META_FILE_SIZE`                                                                        |
| ..     | 4    | FOOTER_LENGTH                | u32  | total bytes from footer start through CHECKSUM (inclusive); NOT covered by CHECKSUM                                                                    |

The parquet file size is derived from the footer metadata:
`parquet_file_size = PARQUET_FOOTER_OFFSET + PARQUET_FOOTER_LENGTH + 8` (4B parquet footer length field + 4B PAR1
magic). This eliminates the need to store the parquet file size separately.

### Row group entry (4 bytes)

| offset | size | field        | type | description                                            |
| ------ | ---- | ------------ | ---- | ------------------------------------------------------ |
| 0      | 4    | BLOCK_OFFSET | u32  | byte offset from file start >> 3 (actual = value << 3) |

## Concurrent Writing/Reading

Atomicity is provided by the `_txn` file. The parquet file size is stored in `_txn` field 3 for each partition, serving
as the MVCC version token.

**Writer flow:**

1. Write/update `data.parquet`.
2. Write the `_pm` metadata file. On update, append new/changed row group blocks after the old trailer, then write a
   new footer (with CRC) and a new 4-byte `FOOTER_LENGTH` trailer at the end. Patch `PARQUET_META_FILE_SIZE` in the header as the
   last write — this is the MVCC commit signal. Readers see either the old committed size (with the old trailer at
   `old_parquet_meta_file_size - 4`) or the new one.
3. Commit `_txn` (A/B buffered), updating the partition name txn and parquet file size.

**Reader flow:**

1. Read `_txn` via `safeReadTxn()` (spin-lock with version check). Obtain parquet file size from field 3.
2. Memory-map the first 32 bytes of the `_pm` file. Read `PARQUET_META_FILE_SIZE` from offset 0.
3. Remap (or open-and-map) `parquet_meta_file_size` bytes of the `_pm` file. Do not consult `stat()` / `ff.length()` — the
   filesystem size may include unpublished bytes.
4. Read the 4-byte trailer at `PARQUET_META_FILE_SIZE - 4` to get `FOOTER_LENGTH`; derive `footer_offset = PARQUET_META_FILE_SIZE - 4 -
   FOOTER_LENGTH`.
5. Walk the MVCC chain: derive parquet file size from the current footer
   (`PARQUET_FOOTER_OFFSET + PARQUET_FOOTER_LENGTH + 8`). If it matches the `_txn` snapshot, stop. Otherwise, read
   `PREV_PARQUET_META_FILE_SIZE` from the current footer and repeat from step 4 with the new size. Each step
   re-validates the previous footer location via its own trailer.
6. Read the footer: PARQUET_FOOTER_OFFSET, PARQUET_FOOTER_LENGTH, ROW_GROUP_COUNT, UNUSED_BYTES, and row group entries.
7. For metadata-only operations (timestamp stats), read directly from the `_pm` file.
8. For data operations, memory-map `data.parquet` using the parquet file size from `_txn`.

**Rewrite mode** (new partition directory with new name txn): new metadata file created. No concurrent access until
`_txn` flips.

**Update mode** (same partition directory): new row group blocks appended after old trailer, new footer and trailer
written at the end. Unchanged row groups keep their old offsets. The header's `PARQUET_META_FILE_SIZE` is patched last
for atomicity. Readers pinned to an older `_txn` snapshot read the committed-at-that-time `PARQUET_META_FILE_SIZE`
(from their own earlier mapping) and walk the `PREV_PARQUET_META_FILE_SIZE` chain from the matching trailer to find
their footer.

## Access patterns

### Decoding a specific column chunk from cold storage

- Look up the column chunk from cached metadata.
- If `NULL_COUNT == NUM_VALUES`, treat the chunk as all-null and skip the parquet fetch.
- Fetch `[BYTE_RANGE_START, BYTE_RANGE_START + TOTAL_COMPRESSED)` from cold storage.
- Use CODEC to decompress; page headers carry per-page encoding.

### Finding a specific row group by timestamp

- Read each cached row group's timestamp column chunk MIN/MAX STAT.
- Binary search by timestamp range.

### Pruning row groups with bloom filter

- Check if the `BLOOM_FILTERS` feature flag (bit 0) is set in the header.
- Look up the column's position in `BLOOM_FILTER_COLUMNS` via binary search.
- Read the bloom filter offset from the footer feature section at `[rg_idx * bloom_col_count + pos]`.
- For inlined mode: read `LENGTH` (i32) at the offset in the `_pm` file, then read `LENGTH` bytes of bitset.
- For external mode: read the bitset from the parquet file at `(offset, length)`.
- Check if the value is in the bitset; skip row group if not present.

### Retrieving byte ranges for specific columns

- For each row group and column, look up the cached column chunk.
- Byte range: `[BYTE_RANGE_START, BYTE_RANGE_START + TOTAL_COMPRESSED)`.

## Migration strategy

We rely on QuestDB's existing migration system to run the migration passes.

### Initial setup

We pass over every partitions for each table and rely on the existing parquet files to generate the new metadata files
at their last version.
As cold-storage depends on this feature, no object-storage access is required for this migration.

### Evolution

Feature flags are reserved for future extensions. Required features (bits 32-63) allow the reader to reject files that
it cannot correctly interpret.

Migration from an older to a newer version mustn't require having access to the parquet file (in order to avoid
cold-storage access). This is easily feasible as we control the partitions files, thus we can safely fill in the new
metadata fields with default values that indicate the absence of the new feature (e.g. no encryption, already used
bitmap filter algorithm).

External parquet files needs to see their metadata file invalidated.

## Integration in a Multi-version Concurrency Controlled database

In QuestDB, the `_txn` file is responsible to tell the reader which partitions exists and where they are stored.
Concurrent access between the TxWriter and TxReader relies on A/B double-buffering to remove needs for locks.

When adding a new row-group to a parquet partition, instead of rewriting the whole file, the row-group is appended to
the file (after the existing footer) and a new footer is written afterwards. The header's `PARQUET_META_FILE_SIZE` is
patched last to commit the new footer. The new parquet file size is written to `_txn` field 3 so that readers can
identify which footer matches their snapshot.

Existing readers continue to see their committed data by walking the `PREV_PARQUET_META_FILE_SIZE` chain: each footer links to
the previous one, and the reader selects the footer whose derived parquet file size matches the parquet file size from
its `_txn` snapshot.

As this file's purpose is to reflect the underlying parquet file, the same behavior is used to update the file. Whenever
a new row-group is added to the original parquet file, it's also added to this file. A new footer (with CRC + trailer) is
appended, the header's `PARQUET_META_FILE_SIZE` is patched, and the parquet file size is updated in `_txn`.

## Compaction

As new row-groups and footers are written into parquet files, more and more space is wasted. When a certain threshold is
exceeded, the file is compacted in a new partition directory and the `_txn` file is updated to point to this new file.
Following this strategy, the metadata file is also written again from scratch when this compaction occurs, keeping it as
small as possible.

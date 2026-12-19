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

package io.questdb.std;

public final class Vect {
    // Down is increasing scan direction
    public static final int BIN_SEARCH_SCAN_DOWN = 1;
    // Up is decreasing scan direction
    public static final int BIN_SEARCH_SCAN_UP = -1;
    // Index format:
    // Per every timestamp there is a record:
    // 8 bytes is used for timestamp
    // 8 bytes to store segment and row id in the segment
    // (1-8) bytes of reverse index, e.g. what is the index of the row with current index in the sorted result set
    public static final byte DEDUP_INDEX_FORMAT = 1;
    // Index format is 2 parts
    // Part 1: per every timestamp there is a record:
    // 8 bytes is used for timestamp
    // 8 bytes to store segment and row id in the segment
    // Part 2:
    // (1-8) bytes of reverse index, e.g. what is the index of the row with current index in the sorted result set
    public static final byte SHUFFLE_INDEX_FORMAT = 2;
    // Same layout as SHUFFLE_INDEX_FORMAT, except reverse index entries are 1-based and 0 marks a dropped duplicate.
    public static final byte DEDUP_SHUFFLE_INDEX_FORMAT = 3;

    // Note: high is inclusive!
    public static native long binarySearch64Bit(long pData, long value, long low, long high, int scanDirection);

    // Note: high is inclusive!
    public static native long binarySearchIndexT(long pData, long value, long low, long high, int scanDirection);

    public static long boundedBinarySearch64Bit(long pData, long value, long low, long high, int scanDirection) {
        // Note: high is inclusive!
        long index = binarySearch64Bit(pData, value, low, high, scanDirection);
        if (index < 0) {
            return (-index - 1) - (scanDirection == BIN_SEARCH_SCAN_UP ? 0 : 1);
        }
        return index;
    }

    public static long boundedBinarySearchIndexT(long pData, long value, long low, long high, int scanDirection) {
        // Negative values are not supported in timestamp index.
        if (value < 0) {
            return low - 1;
        }
        // Note: high is inclusive!
        long index = binarySearchIndexT(pData, value, low, high, scanDirection);
        if (index < 0) {
            return (-index - 1) - 1;
        }
        return index;
    }

    public static native void copyFromTimestampIndex(long pIndex, long indexLo, long indexHi, long pTs);

    public static native long countDouble(long pDouble, long count);

    public static native long countInt(long pLong, long count);

    public static native long countLong(long pLong, long count);

    /**
     * Finds the first partition row in {@code (rowLo, rowHi]} that has the timestamp of the row before it and a
     * smaller dedup key, or returns -1 when the rows of every timestamp in {@code [rowLo, rowHi]} are in key order.
     * The key columns are described by {@code dedupColBuffs}, as for
     * {@link #mergeDedupTimestampWithLongIndexIntKeys}; only their partition side is read.
     */
    public static native long dedupColumnFindKeyDisorder(
            long srcTimestampAddr,
            long rowLo,
            long rowHi,
            int dedupKeyCount,
            long dedupColBuffs
    );

    public static native long dedupMergeArrayColumnSize(long mergeIndexAddr, long mergeIndexCount, long srcDataFixAddr, long srcOooFixAddr);

    /**
     * Checks the merge index {@link #mergeDedupTimestampWithLongIndexIntKeys} built against the dedup key order:
     * returns the number of timestamps whose rows are not in key order and, when {@code isSort} is set, puts the
     * rows of each such timestamp in key order. Rows with equal keys keep the order the merge gave them.
     * {@code dedupColBuffs} must still describe the columns the merge read.
     */
    public static native long dedupMergeIndexSortKeys(
            long mergeIndexAddr,
            long mergeIndexCount,
            int dedupKeyCount,
            long dedupColBuffs,
            boolean isSort
    );

    public static native long dedupMergeStrBinColumnSize(long mergeIndexAddr, long mergeIndexCount, long srcDataFixAddr, long srcOooFixAddr);

    public static native long dedupMergeVarcharColumnSize(long mergeIndexAddr, long mergeIndexCount, long srcDataFixAddr, long srcOooFixAddr);

    /**
     * Deduplicates a timestamp-sorted index. Rows that are equal on the timestamp and all dedup key
     * columns form a group, kept in commit order.
     *
     * @param isSkipMode when false (DEDUP UPSERT), the last row of each group wins; when true
     *                   (DEDUP SKIP), the first row of each group wins and the later rows are dropped
     */
    public static native long dedupSortedTimestampIndex(
            long inIndexAddr,
            long count,
            long outIndexAddr,
            long indexAddrTemp,
            int dedupColumnCount,
            long dedupColumnData,
            boolean isSkipMode
    );

    public static long dedupSortedTimestampIndexIntKeysChecked(
            long inIndexAddr,
            long count,
            long outIndexAddr,
            long indexAddrTemp,
            int dedupColumnCount,
            long dedupColumnData,
            boolean isSkipMode
    ) {
        long dedupRowCount = dedupSortedTimestampIndex(
                inIndexAddr,
                count,
                outIndexAddr,
                indexAddrTemp,
                dedupColumnCount,
                dedupColumnData,
                isSkipMode
        );
        assert dedupRowCount != -1 : "unsorted data passed to deduplication";
        return dedupRowCount;
    }

    /**
     * Multi-segment variant of {@link #dedupSortedTimestampIndex}, see it for the meaning of
     * {@code isSkipMode}.
     */
    public static native long dedupSortedTimestampIndexManyAddresses(
            long indexFormat,
            long inIndexAddr,
            long outIndexAddr,
            int dedupColumnCount,
            long dedupColumnData,
            boolean isSkipMode
    );

    public static native void flattenIndex(long pIndex, long count);

    public static native long getPerformanceCounter(int index);

    public static native int getPerformanceCountersCount();

    public static native int getSupportedInstructionSet();

    public static String getSupportedInstructionSetName() {
        int inst = getSupportedInstructionSet();
        String base;
        if (inst >= 10) {
            base = "AVX512";
        } else if (inst >= 8) {
            base = "AVX2";
        } else if (inst >= 5) {
            base = "SSE4.1";
        } else if (inst >= 2) {
            base = "SSE2";
        } else {
            base = "Vanilla";
        }
        return " [" + base + "," + Vect.getSupportedInstructionSet() + "]";
    }

    public static native void indexReshuffle128Bit(long pSrc, long pDest, long pIndex, long count);

    public static native void indexReshuffle16Bit(long pSrc, long pDest, long pIndex, long count);

    public static native void indexReshuffle256Bit(long pSrc, long pDest, long pIndex, long count);

    public static native void indexReshuffle32Bit(long pSrc, long pDest, long pIndex, long count);

    public static native void indexReshuffle64Bit(long pSrc, long pDest, long pIndex, long count);

    public static native void indexReshuffle8Bit(long pSrc, long pDest, long pIndex, long count);

    /**
     * Check if index return code is valid and indicates successful index creation.
     *
     * @param indexFormat index format returned by index sort function
     * @return true if index is valid and successful
     */
    public static boolean isIndexSuccess(long indexFormat) {
        long f = indexFormat >>> 56;
        return f > 0 && f < 4;
    }

    public static native double maxDouble(long pDouble, long count);

    public static native int maxInt(long pInt, long count);

    public static native long maxLong(long pLong, long count);

    public static native int maxShort(long pLong, long count);

    public static void memcpy(long dst, long src, long len) {
        // the split length was determined experimentally
        // using 'MemCopyBenchmark' bench
        if (len < 4096) {
            Unsafe.copyMemory(src, dst, len);
        } else {
            memcpy0(src, dst, len);
        }
    }

    public static boolean memeq(long a, long b, long len) {
        // the split length was determined experimentally
        // using 'MemEqBenchmark' bench
        if (len < 128) {
            return memeq0(a, b, len);
        } else {
            return memcmp(a, b, len) == 0;
        }
    }

    public static native void memmove(long dst, long src, long len);

    // note: memset only uses single byte of the given int
    public static native void memset(long dst, long len, int value);

    /**
     * Merges existing partition timestamps with a sorted O3 index, deduplicating on the timestamp only.
     *
     * @param isSkipMode when false (DEDUP UPSERT), the new row replaces the existing rows with the
     *                   same timestamp; when true (DEDUP SKIP), the existing rows stay and the new row is dropped
     */
    public static native long mergeDedupTimestampWithLongIndexAsc(
            long pSrc,
            long srcLo,
            long srcHiInclusive,
            long pIndex,
            long indexLo,
            long indexHiInclusive,
            long pDestIndex,
            boolean isSkipMode
    );

    /**
     * Merges existing partition timestamps with a sorted O3 index, deduplicating on the timestamp and
     * the dedup key columns described by {@code dedupColBuffs}.
     *
     * @param isSkipMode    when false (DEDUP UPSERT), the new row replaces the matching existing row;
     *                      when true (DEDUP SKIP), the existing row stays and the new row is dropped
     * @param srcKeyOrdered when true, existing partition rows within each timestamp are already in
     *                      dedup key order, so tied groups are merged with a two-pointer scan and the
     *                      output is in key order by construction
     */
    public static native long mergeDedupTimestampWithLongIndexIntKeys(
            long srcTimestampAddr,
            long mergeDataLo,
            long mergeDataHi,
            long sortedTimestampsAddr,
            long mergeOOOLo,
            long mergeOOOHi,
            long tempIndexAddr,
            int dedupKeyCount,
            long dedupColBuffs,
            boolean isSkipMode,
            boolean srcKeyOrdered
    );

    public static void mergeLongIndexesAsc(long pIndexStructArray, int count, long mergedIndexAddr) {
        if (count < 2) {
            throw new IllegalArgumentException("Count of indexes to merge should at least be 2.");
        }

        mergeLongIndexesAscInner(pIndexStructArray, count, mergedIndexAddr);
    }

    public static native void mergeShuffle128Bit(long pSrc1, long pSrc2, long pDest, long pIndex, long count);

    /**
     * Column-top aware merge: a data-side row below {@code srcDataTop} is written as {@code pNullValue}.
     *
     * @param pNullValue address of a single element of the column's width holding its NULL pattern
     */
    public static native void mergeShuffle128BitWithTop(long pSrc1, long pSrc2, long pDest, long pIndex, long count, long srcDataTop, long pNullValue);

    public static native void mergeShuffle16Bit(long pSrc1, long pSrc2, long pDest, long pIndex, long count);

    /**
     * Column-top aware merge: a data-side row below {@code srcDataTop} is written as {@code pNullValue}.
     *
     * @param pNullValue address of a single element of the column's width holding its NULL pattern
     */
    public static native void mergeShuffle16BitWithTop(long pSrc1, long pSrc2, long pDest, long pIndex, long count, long srcDataTop, long pNullValue);

    public static native void mergeShuffle256Bit(long pSrc1, long pSrc2, long pDest, long pIndex, long count);

    /**
     * Column-top aware merge: a data-side row below {@code srcDataTop} is written as {@code pNullValue}.
     *
     * @param pNullValue address of a single element of the column's width holding its NULL pattern
     */
    public static native void mergeShuffle256BitWithTop(long pSrc1, long pSrc2, long pDest, long pIndex, long count, long srcDataTop, long pNullValue);

    public static native void mergeShuffle32Bit(long pSrc1, long pSrc2, long pDest, long pIndex, long count);

    /**
     * Column-top aware merge: a data-side row below {@code srcDataTop} is written as {@code pNullValue}.
     *
     * @param pNullValue address of a single element of the column's width holding its NULL pattern
     */
    public static native void mergeShuffle32BitWithTop(long pSrc1, long pSrc2, long pDest, long pIndex, long count, long srcDataTop, long pNullValue);

    public static native void mergeShuffle64Bit(long pSrc1, long pSrc2, long pDest, long pIndex, long count);

    /**
     * Column-top aware merge: a data-side row below {@code srcDataTop} is written as {@code pNullValue}.
     *
     * @param pNullValue address of a single element of the column's width holding its NULL pattern
     */
    public static native void mergeShuffle64BitWithTop(long pSrc1, long pSrc2, long pDest, long pIndex, long count, long srcDataTop, long pNullValue);

    public static native void mergeShuffle8Bit(long pSrc1, long pSrc2, long pDest, long pIndex, long count);

    /**
     * Column-top aware merge: a data-side row below {@code srcDataTop} is written as {@code pNullValue}.
     *
     * @param pNullValue address of a single element of the column's width holding its NULL pattern
     */
    public static native void mergeShuffle8BitWithTop(long pSrc1, long pSrc2, long pDest, long pIndex, long count, long srcDataTop, long pNullValue);

    public static native long mergeShuffleArrayColumnFromManyAddresses(long indexFormat, long primaryAddressList, long secondaryAddressList, long outPrimaryAddress, long outSecondaryAddress, long mergeIndexAddr, long destVarOffset, long destDataSize);

    public static native long mergeShuffleFixedColumnFromManyAddresses(
            int columnSizeBytes,
            long indexFormat,
            long srcAddresses,
            long dstAddress,
            long mergeIndexAddr,
            long segmentAddressAddr,
            long segmentCount
    );

    public static native long mergeShuffleStringColumnFromManyAddresses(long indexFormat, int dataLengthBytes, long primaryAddressList, long secondaryAddressList, long outPrimaryAddress, long outSecondaryAddress, long mergeIndexAddr, long destVarOffset, long destDataSize);

    public static native long mergeShuffleSymbolColumnFromManyAddresses(long indexFormat, long srcAddresses, long dstAddress, long mergeIndexAddr, long txnInfo, long txnCount, long symbolMapAddress, long symbolMapSize);

    public static native long mergeShuffleVarcharColumnFromManyAddresses(long indexFormat, long primaryAddressList, long secondaryAddressList, long outPrimaryAddress, long outSecondaryAddress, long mergeIndexAddr, long destVarOffset, long destDataSize);

    public static native long mergeTwoLongIndexesAsc(long pTs, long tsIndexLo, long tsCount, long pIndex2, long index2Count, long pIndexDest);

    public static native double minDouble(long pDouble, long count);

    public static native int minInt(long pInt, long count);

    public static native long minLong(long pLong, long count);

    public static native long minMaxCountInt(long pInt, long count, long pMinMax);

    public static native int minShort(long pLong, long count);

    public static native void oooCopyIndex(long mergeIndexAddr, long mergeIndexSize, long dstAddr);

    public static native void oooMergeCopyArrayColumn(
            long mergeIndexAddr,
            long mergeIndexSize,
            long srcDataFixAddr,
            long srcDataVarAddr,
            long srcOooFixAddr,
            long srcOooVarAddr,
            long dstFixAddr,
            long dstVarAddr,
            long dstVarOffset
    );

    /**
     * Column-top aware variant of {@link #oooMergeCopyArrayColumn}: a data-side row below {@code srcDataTop} is written
     * as this type's NULL. The source addresses are UNBIASED - the file's first stored row is logical row {@code
     * srcDataTop} - and the destination data vector must include {@code getDataVectorMinEntrySize()} bytes per null.
     */
    public static native void oooMergeCopyArrayColumnWithTop(
            long mergeIndexAddr,
            long mergeIndexSize,
            long srcDataTop,
            long srcDataFixAddr,
            long srcDataVarAddr,
            long srcOooFixAddr,
            long srcOooVarAddr,
            long dstFixAddr,
            long dstVarAddr,
            long dstVarOffset
    );

    public static native void oooMergeCopyBinColumn(
            long mergeIndexAddr,
            long mergeIndexSize,
            long srcDataFixAddr,
            long srcDataVarAddr,
            long srcOooFixAddr,
            long srcOooVarAddr,
            long dstFixAddr,
            long dstVarAddr,
            long dstVarOffset
    );

    /**
     * Column-top aware variant of {@link #oooMergeCopyBinColumn}: a data-side row below {@code srcDataTop} is written
     * as this type's NULL. The source addresses are UNBIASED - the file's first stored row is logical row {@code
     * srcDataTop} - and the destination data vector must include {@code getDataVectorMinEntrySize()} bytes per null.
     */
    public static native void oooMergeCopyBinColumnWithTop(
            long mergeIndexAddr,
            long mergeIndexSize,
            long srcDataTop,
            long srcDataFixAddr,
            long srcDataVarAddr,
            long srcOooFixAddr,
            long srcOooVarAddr,
            long dstFixAddr,
            long dstVarAddr,
            long dstVarOffset
    );

    public static native void oooMergeCopyStrColumn(
            long mergeIndexAddr,
            long mergeIndexSize,
            long srcDataFixAddr,
            long srcDataVarAddr,
            long srcOooFixAddr,
            long srcOooVarAddr,
            long dstFixAddr,
            long dstVarAddr,
            long dstVarOffset
    );

    /**
     * Column-top aware variant of {@link #oooMergeCopyStrColumn}: a data-side row below {@code srcDataTop} is written
     * as this type's NULL. The source addresses are UNBIASED - the file's first stored row is logical row {@code
     * srcDataTop} - and the destination data vector must include {@code getDataVectorMinEntrySize()} bytes per null.
     */
    public static native void oooMergeCopyStrColumnWithTop(
            long mergeIndexAddr,
            long mergeIndexSize,
            long srcDataTop,
            long srcDataFixAddr,
            long srcDataVarAddr,
            long srcOooFixAddr,
            long srcOooVarAddr,
            long dstFixAddr,
            long dstVarAddr,
            long dstVarOffset
    );

    public static native void oooMergeCopyVarcharColumn(
            long mergeIndexAddr,
            long mergeIndexSize,
            long srcDataFixAddr,
            long srcDataVarAddr,
            long srcOooFixAddr,
            long srcOooVarAddr,
            long dstFixAddr,
            long dstVarAddr,
            long dstVarOffset
    );

    /**
     * Column-top aware variant of {@link #oooMergeCopyVarcharColumn}: a data-side row below {@code srcDataTop} is
     * written as this type's NULL. The source addresses are UNBIASED - the file's first stored row is logical row
     * {@code srcDataTop} - and the destination data vector must include {@code getDataVectorMinEntrySize()} bytes per
     */
    public static native void oooMergeCopyVarcharColumnWithTop(
            long mergeIndexAddr,
            long mergeIndexSize,
            long srcDataTop,
            long srcDataFixAddr,
            long srcDataVarAddr,
            long srcOooFixAddr,
            long srcOooVarAddr,
            long dstFixAddr,
            long dstVarAddr,
            long dstVarOffset
    );

    public static native void quickSortLongIndexAscInPlace(long pLongData, long count);

    public static native long radixSortABLongIndexAsc(
            long pDataA,
            long countA,
            long pDataB,
            long countB,
            long pDataDest,
            long pDataCpy,
            long minTimestamp,
            long maxTimestamp
    );

    public static void radixSortLongIndexAscChecked(long pLongData, long count, long pCpy, long min, long max) {
        long resultCount = radixSortLongIndexAsc(pLongData, count, pCpy, min, max);
        assert resultCount == count : "radix sort error result =" + resultCount + ", expected=" + count;
    }

    // This is not In Place sort, to be renamed later
    public static native void radixSortLongIndexAscInPlace(long pLongData, long count, long pCpy);

    public static native long radixSortManySegmentsIndexAsc(
            long tsOutAddr,
            long tsOutAddrCopy,
            long segmentAddresses,
            int segmentCount,
            long txnInfo,
            long txnCount,
            long maxSegmentRowCount,
            long tsLagRowAddr,
            long tsLagRowCount,
            long minTimestamp,
            long maxTimestamp,
            long totalRows,
            byte resultFormat
    );

    public static long readIndexResultRowCount(long indexFormat) {
        return indexFormat & 0xFFFFFFFFFFFFL;
    }

    public static native long remapSymbolColumnFromManyAddresses(long srcAddresses, long dstAddress, long txnInfo, long txnCount, long symbolMapAddress);

    public static native void resetPerformanceCounters();

    public static native void setArrayColumnNullRefs(long address, long initialOffset, long count);

    public static native void setBinaryColumnNullRefs(long address, long initialOffset, long count);

    public static native void setMemoryDouble(long pData, double value, long count);

    public static native void setMemoryFloat(long pData, float value, long count);

    public static native void setMemoryInt(long pData, int value, long count);

    public static native void setMemoryLong(long pData, long value, long count);

    public static native void setMemoryLong128(long pData, long long0, long long1, long count);

    public static native void setMemoryLong256(long pData, long long0, long long1, long long2, long long3, long count);

    public static native void setMemoryShort(long pData, short value, long count);

    public static native void setStringColumnNullRefs(long address, long initialOffset, long count);

    public static native void setVarcharColumnNullRefs(long address, long initialOffset, long count);

    public static native void shiftCopyArrayColumnAux(long shift, long srcAddr, long srcLo, long srcHi, long dstAddr);

    public static native void shiftCopyFixedSizeColumnData(long shift, long srcAddr, long srcLo, long srcHi, long dstAddr);

    public static native void shiftCopyVarcharColumnAux(long shift, long srcAddr, long srcLo, long srcHi, long dstAddr);

    public static native long shiftTimestampIndex(long pSrc, long count, long pDest);

    public static native long shuffleSymbolColumnByReverseIndex(
            long indexFormat,
            long srcAddresses,
            long dstAddress,
            long mergeIndexAddr
    );

    /**
     * Sorts assuming 128-bit integers.
     * Can be used to sort pairs of longs from DirectLongList when both longs are positive
     *
     * @param pLongData memory address
     * @param count     count of 128bit integers to sort
     */
    public static native void sort128BitAscInPlace(long pLongData, long count);

    public static native void sort3LongAscInPlace(long address, long count);

    public static native long sortArrayColumn(
            long mergedTimestampsAddr,
            long valueCount,
            long srcDataAddr,
            long srcAuxAddr,
            long tgtDataAddr,
            long tgtAuxAdd
    );

    public static native void sortEncodedEntries(long addr, long count, int keyLongs, long parallelThreshold, long scratchAddr, long scratchSize);

    public static native void sortEncodedVarEntries(long addr, long count, long heapAddr, long parallelThreshold, long scratchAddr, long scratchSize);

    /**
     * Sorts count (key, index) pairs of longs by the key compared as unsigned. Arrays of fewer than 600 pairs
     * order equal keys by the index compared as unsigned, larger arrays keep equal keys in their input order.
     */
    public static native void sortLongIndexAscInPlace(long pLongData, long count);

    /**
     * Builds the same sort index as {@link #radixSortManySegmentsIndexAsc} in {@link #SHUFFLE_INDEX_FORMAT}
     * without lag rows, following the plan built by
     * {@link io.questdb.cairo.TableWriterSegmentCopyInfo#buildSortPlan()}. Copy items of the plan concatenate
     * transactions which are already sorted and do not overlap, sort items are sorted by
     * (timestamp, seqTxn, row). The result is identical to the radix sort of all the rows.
     * Returns an index format that fails {@link #isIndexSuccess(long)} when the plan does not
     * match the transactions or the copied rows turn out not to be sorted.
     */
    public static native long sortManySegmentsIndexByPlan(
            long tsOutAddr,
            long tsOutAddrCopy,
            long segmentAddresses,
            long segmentInfoAddress,
            int segmentCount,
            long txnInfo,
            long txnCount,
            long maxSegmentRowCount,
            long planItemsAddress,
            long planItemCount,
            long planTxnsAddress,
            long planTxnCount,
            long totalRows
    );

    public static native long sortStringColumn(
            long mergedTimestampsAddr,
            long valueCount,
            long srcDataAddr,
            long srcIndxAddr,
            long tgtDataAddr,
            long tgtIndxAdd
    );

    public static native void sortULongAscInPlace(long pLongData, long count);

    public static native long sortVarcharColumn(
            long mergedTimestampsAddr,
            long valueCount,
            long srcDataAddr,
            long srcAuxAddr,
            long tgtDataAddr,
            long tgtAuxAdd
    );

    public static native double sumDouble(long pDouble, long count);

    // returns sum of the elements; also stores non-null count to pCount address
    // meant to be used for average calculation
    public static native double sumDoubleAcc(long pInt, long count, long pCount);

    public static native double sumDoubleKahan(long pDouble, long count);

    public static native double sumDoubleNeumaier(long pDouble, long count, long pC);

    public static native long sumInt(long pInt, long count);

    // returns sum of the elements; also stores non-null count to pCount address
    // meant to be used for average calculation
    public static native double sumIntAcc(long pInt, long count, long pCount);

    public static native long sumLong(long pLong, long count);

    // returns sum of the elements; also stores non-null count to pCount address
    // meant to be used for average calculation
    public static native double sumLongAcc(long pInt, long count, long pCount);

    public static native long sumShort(long pLong, long count);

    private static native int memcmp(long src, long dst, long len);

    private static native void memcpy0(long src, long dst, long len);

    private static boolean memeq0(long a, long b, long len) {
        long i = 0;
        for (; i + 7 < len; i += 8) {
            if (Unsafe.getLong(a + i) != Unsafe.getLong(b + i)) {
                return false;
            }
        }
        if (i + 3 < len) {
            if (Unsafe.getInt(a + i) != Unsafe.getInt(b + i)) {
                return false;
            }
            i += 4;
        }
        for (; i < len; i++) {
            if (Unsafe.getByte(a + i) != Unsafe.getByte(b + i)) {
                return false;
            }
        }
        return true;
    }

    // accept externally allocated memory for merged index of proper size
    private static native void mergeLongIndexesAscInner(long pIndexStructArray, int count, long mergedIndexAddr);

    private static native long radixSortLongIndexAsc(long pLongData, long count, long pCpy, long min, long max);

    static {
        Os.init();
    }
}

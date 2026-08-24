/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.parquet.hadoop;

import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.format.DataPageHeader;
import org.apache.parquet.format.DataPageHeaderV2;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.CompressionConverter.TransParquetFileReader;
import org.apache.parquet.internal.column.columnindex.ColumnIndex;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

/**
 * Appender of pages from blocks into combined output.
 *
 * <p>Pages are copied verbatim: the compressed page payload is read out of the
 * source file and handed straight to the {@link ParquetFileWriter} without a
 * decode/re-encode round trip. Consecutive source blocks are accumulated until
 * they exceed the configured row-group size, at which point they are emitted as
 * a single output row group. That is what turns a run of block fragments into
 * one properly sized block.</p>
 *
 * <h3>Statistics safety</h3>
 *
 * <p>Copying pages means the output file's statistics have to be rebuilt from
 * the source pages' statistics. That is only safe when every source page
 * carries statistics we can trust. A page whose min/max is missing — because it
 * was never written, or because {@code ParquetMetadataConverter} discarded it as
 * corrupt (the pre-1.8 signed-min-max bug, PARQUET-686) — cannot be
 * distinguished from an all-null page by the column-index builder, which would
 * then mark it as all-null. A reader applying a predicate would skip it, and
 * rows that do match would silently disappear.</p>
 *
 * <p>So: statistics are only written for a column when <em>every</em> page of
 * <em>every</em> source chunk for that column yields usable statistics. If any
 * page does not, the whole output column chunk is written with no statistics and
 * no column/offset index. That loses pruning, but it can never lose rows.</p>
 */
class ParquetFilePageAppender implements Closeable {

  private final MessageType schema;
  private final long rowGroupSize;
  private final CompressionCodecName codecName;

  ParquetFilePageAppender(MessageType schema, long rowGroupSize,
                          CompressionCodecName codecName) {
    this.schema = schema;
    this.rowGroupSize = rowGroupSize;
    this.codecName = codecName;
  }

  /**
   * No-op. Pages are copied verbatim, so unlike the Parquet 1.8.1 version of
   * this class the appender never acquires a compressor from a codec factory and
   * so has nothing to release. Kept so callers can close it unconditionally.
   */
  @Override
  public void close() throws IOException {
  }

  /**
   * Appends raw pages from the given column chunks.
   *
   * @param fileWriter File writer to which to append pages
   * @param fileReaders File readers from which to read chunks for blocks
   * @param blockLists Blocks for each file whose pages to append, which must
   *                   not make use of dictionary pages
   * @throws IllegalArgumentException if any column chunk includes a dictionary
   *                                  page, is compressed with a codec other than
   *                                  the configured one, or does not carry
   *                                  exactly the columns of the target schema
   */
  void appendPages(ParquetFileWriter fileWriter,
                   Iterable<TransParquetFileReader> fileReaders,
                   Iterable<List<BlockMetaData>> blockLists)
      throws IOException {
    final Iterator<List<BlockMetaData>> blockListsIterator = blockLists.iterator();
    final List<SourceBlock> pending = new ArrayList<SourceBlock>();
    long bufferedSize = 0L;

    for (TransParquetFileReader fileReader : fileReaders) {
      if (!blockListsIterator.hasNext())
        throw new IllegalArgumentException("Fewer block lists than file readers");

      final String createdBy =
          fileReader.getFooter().getFileMetaData().getCreatedBy();

      for (BlockMetaData block : blockListsIterator.next()) {
        checkBlock(block);
        pending.add(new SourceBlock(fileReader, createdBy, block));
        bufferedSize += block.getTotalByteSize();

        if (bufferedSize > rowGroupSize) {
          writeRowGroup(fileWriter, pending);
          pending.clear();
          bufferedSize = 0L;
        }
      }
    }

    if (blockListsIterator.hasNext())
      throw new IllegalArgumentException("More block lists than file readers");

    // Note: emit on "not empty" rather than on "bufferedSize > 0", so a block
    // that reports a zero total byte size still gets written out.
    if (!pending.isEmpty())
      writeRowGroup(fileWriter, pending);
  }

  /**
   * Rejects, loudly, every source block this appender cannot copy faithfully.
   */
  private void checkBlock(BlockMetaData block) {
    final Set<String> expected = new HashSet<String>();
    for (ColumnDescriptor column : schema.getColumns())
      expected.add(ColumnPath.get(column.getPath()).toDotString());

    final Set<String> found = new HashSet<String>();
    for (ColumnChunkMetaData chunk : block.getColumns()) {
      if (chunk.hasDictionaryPage())
        throw new IllegalArgumentException("Chunks may not have dictionary pages");

      if (chunk.getCodec() != codecName)
        throw new IllegalArgumentException(String.format(
            "Column %s is compressed with %s but the output declares %s; pages "
                + "are copied verbatim so the codecs must match",
            chunk.getPath().toDotString(), chunk.getCodec(), codecName));

      found.add(chunk.getPath().toDotString());
    }

    if (!found.equals(expected))
      throw new IllegalArgumentException(String.format(
          "Block columns %s do not match the target schema columns %s",
          found, expected));
  }

  private void writeRowGroup(ParquetFileWriter fileWriter,
                             List<SourceBlock> sourceBlocks) throws IOException {
    long rowCount = 0L;
    for (SourceBlock sourceBlock : sourceBlocks)
      rowCount += sourceBlock.block.getRowCount();

    fileWriter.startBlock(rowCount);
    for (ColumnDescriptor column : schema.getColumns())
      writeColumn(fileWriter, column, sourceBlocks);
    fileWriter.endBlock();
  }

  /**
   * Writes one output column chunk, concatenating the pages of that column from
   * every source block in the row group.
   */
  private void writeColumn(ParquetFileWriter fileWriter, ColumnDescriptor column,
                           List<SourceBlock> sourceBlocks) throws IOException {
    final ColumnPath path = ColumnPath.get(column.getPath());
    final List<CopiedPage> pages = new ArrayList<CopiedPage>();
    long valueCount = 0L;
    boolean statisticsUsable = true;

    // Read first, write second: whether the statistics can be written at all is
    // a property of the whole output chunk, and startColumn() has to be told
    // the total value count up front anyway.
    for (SourceBlock sourceBlock : sourceBlocks) {
      final ColumnChunkMetaData chunk = chunkFor(sourceBlock.block, path);
      valueCount += chunk.getValueCount();
      statisticsUsable &= readPages(sourceBlock, chunk, column, pages);
    }

    fileWriter.startColumn(column, valueCount, codecName);
    for (CopiedPage page : pages)
      page.writeTo(fileWriter, statisticsUsable, column.getPrimitiveType());
    fileWriter.endColumn();
  }

  /**
   * Reads every page of one source column chunk into memory.
   *
   * @return whether the statistics of every page read are usable
   */
  private boolean readPages(SourceBlock sourceBlock, ColumnChunkMetaData chunk,
                            ColumnDescriptor column, List<CopiedPage> pages)
      throws IOException {
    final TransParquetFileReader reader = sourceBlock.reader;
    final ParquetMetadataConverter converter = new ParquetMetadataConverter();
    final PrimitiveType type = chunk.getPrimitiveType();
    final ColumnIndex columnIndex = reader.readColumnIndex(chunk);
    final OffsetIndex offsetIndex = reader.readOffsetIndex(chunk);
    final long totalValues = chunk.getValueCount();

    boolean usable = true;
    long readValues = 0L;
    int pageOrdinal = 0;

    reader.setStreamPosition(chunk.getStartingPos());
    while (readValues < totalValues) {
      final PageHeader pageHeader = reader.readPageHeader();

      switch (pageHeader.type) {
        case DICTIONARY_PAGE:
          throw new IllegalArgumentException("Chunks may not have dictionary pages");

        case DATA_PAGE: {
          final DataPageHeader header = pageHeader.data_page_header;
          final int valueCount = header.getNum_values();
          final BytesInput data =
              readBytes(reader, pageHeader.getCompressed_page_size());
          final Statistics<?> statistics = pageStatistics(
              converter, sourceBlock.createdBy, type, header.getStatistics(),
              columnIndex, pageOrdinal);
          final long rowCount = pageRowCount(
              column, offsetIndex, pageOrdinal, totalValues, valueCount);

          usable &= rowCount >= 0L && usable(statistics, valueCount);

          pages.add(new DataPageV1(
              valueCount, pageHeader.getUncompressed_page_size(), data,
              statistics, rowCount,
              converter.getEncoding(header.getRepetition_level_encoding()),
              converter.getEncoding(header.getDefinition_level_encoding()),
              converter.getEncoding(header.getEncoding())));

          readValues += valueCount;
          pageOrdinal++;
          break;
        }

        case DATA_PAGE_V2: {
          final DataPageHeaderV2 header = pageHeader.data_page_header_v2;
          if (header.isSetIs_compressed() && !header.is_compressed
              && codecName != CompressionCodecName.UNCOMPRESSED)
            throw new IllegalArgumentException(
                "Cannot copy an uncompressed V2 data page into a chunk declared as "
                    + codecName);

          final int rlLength = header.getRepetition_levels_byte_length();
          final int dlLength = header.getDefinition_levels_byte_length();
          final BytesInput rlLevels = readBytes(reader, rlLength);
          final BytesInput dlLevels = readBytes(reader, dlLength);
          final int payloadLength =
              pageHeader.getCompressed_page_size() - rlLength - dlLength;
          final int rawDataLength =
              pageHeader.getUncompressed_page_size() - rlLength - dlLength;
          final BytesInput data = readBytes(reader, payloadLength);
          final Statistics<?> statistics = pageStatistics(
              converter, sourceBlock.createdBy, type, header.getStatistics(),
              columnIndex, pageOrdinal);

          usable &= usable(statistics, header.getNum_values());

          pages.add(new DataPageV2(
              header.getNum_rows(), header.getNum_nulls(), header.getNum_values(),
              rlLevels, dlLevels, converter.getEncoding(header.getEncoding()),
              data, rawDataLength, statistics));

          readValues += header.getNum_values();
          pageOrdinal++;
          break;
        }

        default:
          // Never silently skip a page: doing so would drop its rows from the
          // output while the row count still claims them.
          throw new IllegalArgumentException(
              "Unsupported page type in column " + chunk.getPath().toDotString()
                  + ": " + pageHeader.type);
      }
    }

    return usable;
  }

  /**
   * Derives one page's statistics, preferring the column index (which is written
   * with the correct sort order) over the page header.
   *
   * @return the statistics, or {@code null} if the source carries none
   */
  private static Statistics<?> pageStatistics(
      ParquetMetadataConverter converter, String createdBy, PrimitiveType type,
      org.apache.parquet.format.Statistics headerStatistics,
      ColumnIndex columnIndex, int pageOrdinal) {

    if (columnIndex != null && columnIndex.getNullPages() != null
        && pageOrdinal < columnIndex.getNullPages().size()) {
      final Statistics.Builder builder = Statistics.getBuilderForReading(type);
      final List<Long> nullCounts = columnIndex.getNullCounts();
      if (nullCounts != null)
        builder.withNumNulls(nullCounts.get(pageOrdinal));
      if (!columnIndex.getNullPages().get(pageOrdinal)) {
        builder.withMin(columnIndex.getMinValues().get(pageOrdinal).array().clone());
        builder.withMax(columnIndex.getMaxValues().get(pageOrdinal).array().clone());
      }
      return builder.build();
    }

    if (headerStatistics == null)
      return null;

    return converter.fromParquetStatistics(createdBy, headerStatistics, type);
  }

  /**
   * A page's statistics are usable only if they carry a min/max, or positively
   * state that every value in the page is null. Anything else — absent, or
   * dropped as corrupt — looks identical to an all-null page to the column-index
   * builder, and would make readers skip pages that hold matching rows.
   */
  private static boolean usable(Statistics<?> statistics, long valueCount) {
    if (statistics == null)
      return false;
    if (statistics.hasNonNullValue())
      return true;
    return statistics.isNumNullsSet() && statistics.getNumNulls() == valueCount;
  }

  /**
   * @return the number of rows in the page, or a negative value if it cannot be
   *         determined (which disables index building for the column)
   */
  private static long pageRowCount(ColumnDescriptor column, OffsetIndex offsetIndex,
                                   int pageOrdinal, long totalValues,
                                   int valueCount) {
    if (offsetIndex != null)
      return 1L + offsetIndex.getLastRowIndex(pageOrdinal, totalValues)
          - offsetIndex.getFirstRowIndex(pageOrdinal);

    // Without repetition a value is a row, so no offset index is needed.
    if (column.getMaxRepetitionLevel() == 0)
      return valueCount;

    return -1L;
  }

  private static BytesInput readBytes(TransParquetFileReader reader, int length)
      throws IOException {
    final byte[] data = new byte[length];
    reader.blockRead(data, 0, length);
    return BytesInput.from(data);
  }

  private static ColumnChunkMetaData chunkFor(BlockMetaData block, ColumnPath path) {
    for (ColumnChunkMetaData chunk : block.getColumns())
      if (chunk.getPath().equals(path))
        return chunk;
    throw new IllegalArgumentException(
        "Missing column " + path.toDotString() + " in block " + block);
  }

  private static final class SourceBlock {
    private final TransParquetFileReader reader;
    private final String createdBy;
    private final BlockMetaData block;

    private SourceBlock(TransParquetFileReader reader, String createdBy,
                        BlockMetaData block) {
      this.reader = reader;
      this.createdBy = createdBy;
      this.block = block;
    }
  }

  private abstract static class CopiedPage {
    abstract void writeTo(ParquetFileWriter fileWriter, boolean withStatistics,
                          PrimitiveType type) throws IOException;
  }

  private static final class DataPageV1 extends CopiedPage {
    private final int valueCount;
    private final int uncompressedSize;
    private final BytesInput data;
    private final Statistics<?> statistics;
    private final long rowCount;
    private final Encoding rlEncoding;
    private final Encoding dlEncoding;
    private final Encoding valuesEncoding;

    private DataPageV1(int valueCount, int uncompressedSize, BytesInput data,
                       Statistics<?> statistics, long rowCount,
                       Encoding rlEncoding, Encoding dlEncoding,
                       Encoding valuesEncoding) {
      this.valueCount = valueCount;
      this.uncompressedSize = uncompressedSize;
      this.data = data;
      this.statistics = statistics;
      this.rowCount = rowCount;
      this.rlEncoding = rlEncoding;
      this.dlEncoding = dlEncoding;
      this.valuesEncoding = valuesEncoding;
    }

    @Override
    @SuppressWarnings("deprecation")
    void writeTo(ParquetFileWriter fileWriter, boolean withStatistics,
                 PrimitiveType type) throws IOException {
      if (withStatistics) {
        fileWriter.writeDataPage(valueCount, uncompressedSize, data, statistics,
            rowCount, rlEncoding, dlEncoding, valuesEncoding);
        return;
      }

      // Deprecated on purpose. This overload switches the column-index and
      // offset-index builders to their no-op implementations, which is exactly
      // what is wanted when the source statistics cannot be trusted: an empty
      // Statistics keeps the chunk-level min/max unset too, so nothing downstream
      // can prune on a value we did not actually verify.
      fileWriter.writeDataPage(valueCount, uncompressedSize, data,
          Statistics.getBuilderForReading(type).build(),
          rlEncoding, dlEncoding, valuesEncoding);
    }
  }

  private static final class DataPageV2 extends CopiedPage {
    private final int rowCount;
    private final int nullCount;
    private final int valueCount;
    private final BytesInput repetitionLevels;
    private final BytesInput definitionLevels;
    private final Encoding dataEncoding;
    private final BytesInput data;
    private final int uncompressedDataSize;
    private final Statistics<?> statistics;

    private DataPageV2(int rowCount, int nullCount, int valueCount,
                       BytesInput repetitionLevels, BytesInput definitionLevels,
                       Encoding dataEncoding, BytesInput data,
                       int uncompressedDataSize, Statistics<?> statistics) {
      this.rowCount = rowCount;
      this.nullCount = nullCount;
      this.valueCount = valueCount;
      this.repetitionLevels = repetitionLevels;
      this.definitionLevels = definitionLevels;
      this.dataEncoding = dataEncoding;
      this.data = data;
      this.uncompressedDataSize = uncompressedDataSize;
      this.statistics = statistics;
    }

    @Override
    void writeTo(ParquetFileWriter fileWriter, boolean withStatistics,
                 PrimitiveType type) throws IOException {
      // ParquetFileWriter offers no V2 overload that skips index building, so
      // there is no way to write a V2 page without also publishing statistics
      // for it. Refuse rather than publish statistics we cannot vouch for.
      if (!withStatistics)
        throw new IllegalArgumentException(
            "Cannot copy V2 data pages whose statistics are missing or untrusted");

      fileWriter.writeDataPageV2(rowCount, nullCount, valueCount,
          repetitionLevels, definitionLevels, dataEncoding, data,
          uncompressedDataSize, statistics);
    }
  }
}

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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.Closeables;
import org.apache.parquet.column.*;
import org.apache.parquet.column.impl.ColumnReadStoreImpl;
import org.apache.parquet.column.page.CopyPageVisitor;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageWriter;
import org.apache.parquet.hadoop.CodecFactory.BytesCompressor;
import org.apache.parquet.hadoop.ColumnChunkPageReadStore.ColumnChunkPageReader;
import org.apache.parquet.hadoop.ParquetFileReader.Chunk;
import org.apache.parquet.hadoop.ParquetFileReader.ChunkPageSet;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.api.Converter;
import org.apache.parquet.io.api.GroupConverter;
import org.apache.parquet.io.api.PrimitiveConverter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Transformer of column values from a Parquet file
 */
public class ParquetFileTransformer implements Closeable {

  private final Configuration conf;
  private final Map<ColumnDescriptor, ? extends ColumnTransformer> transformers;
  private final int pageSize;
  private final CompressionCodecName codecName;
  private final ParquetProperties parquetProperties;
  private final Map<ColumnPath, ColumnDescriptor> transformerPaths;
  private final CodecFactory codecFactory;
  private final NopGroupConverter recordConverter = new NopGroupConverter();

  public ParquetFileTransformer(Configuration conf,
                                Map<ColumnDescriptor, ? extends ColumnTransformer> transformers,
                                int pageSize, CompressionCodecName codecName,
                                int dictionaryPageSize, boolean enableDictionary,
                                ParquetProperties.WriterVersion writerVersion) {
    this.conf = conf;
    this.transformers = transformers;
    this.pageSize = pageSize;
    this.codecName = codecName;
    // 1.13: ParquetProperties is builder-constructed; the old
    // (dictionaryPageSize, writerVersion, enableDictionary) constructor is gone.
    this.parquetProperties = ParquetProperties.builder()
        .withPageSize(pageSize)
        .withDictionaryPageSize(dictionaryPageSize)
        .withDictionaryEncoding(enableDictionary)
        .withWriterVersion(writerVersion)
        .build();

    transformerPaths = new HashMap<ColumnPath, ColumnDescriptor>(transformers.size());
    for (final ColumnDescriptor column : transformers.keySet())
      transformerPaths.put(ColumnPath.get(column.getPath()), column);

    this.codecFactory = new CodecFactory(conf, pageSize);
  }

  @Override
  public void close() throws IOException {
    codecFactory.release();
  }

  /**
   * Transforms the specified file.
   *
   * @param inputFile Input file to transform
   * @param footer Footer metadata block for the file
   * @param blocks Blocks from the input file to transform
   * @param outputFile Target file for transformed output
   */
  public void transformFile(Path inputFile, ParquetMetadata footer,
                            List<BlockMetaData> blocks, Path outputFile)
      throws IOException {
    final FileMetaData metaData = footer.getFileMetaData();
    final MessageType schema = metaData.getSchema();

    final BytesCompressor compressor = codecFactory.getCompressor(codecName);

    final ParquetFileReader fileReader =
        new ParquetFileReader(conf, metaData, inputFile, blocks,
            schema.getColumns());

    try {
      final ParquetFileWriter fileWriter =
          new ParquetFileWriter(conf, schema, outputFile);
      fileWriter.start();

      BlockMetaData block;
      while ((block = fileReader.getCurrentBlock()) != null) {
        writeBlock(metaData.getCreatedBy(), schema, compressor, fileReader, fileWriter, block);
        fileReader.advanceBlock();
      }

      fileWriter.end(Collections.<String, String>emptyMap());
    } finally {
      Closeables.closeAndSwallowIOExceptions(fileReader);
    }
  }

  private void writeBlock(String createdBy, MessageType schema, BytesCompressor compressor,
                          ParquetFileReader fileReader,
                          ParquetFileWriter fileWriter,
                          BlockMetaData block) throws IOException {
    if (shouldTransform(block))
      transformBlock(createdBy, schema, compressor, fileReader, fileWriter, block);
    else
      // Nothing in this block needs transforming: hand the encoded row group straight to the
      // writer, which copies its bytes without even reading page headers.
      fileReader.appendCurrentBlock(fileWriter);
  }

  private boolean shouldTransform(BlockMetaData block) {
    for (final ColumnChunkMetaData columnChunkMetaData : block.getColumns()) {
      final ColumnDescriptor column =
          transformerPaths.get(columnChunkMetaData.getPath());

      final ColumnTransformer transformer = transformers.get(column);
      if (transformer != null
          && transformer.shouldTransform(columnChunkMetaData.getStatistics()))
        return true;
    }

    return false;
  }

  private void transformBlock(String createdBy, MessageType schema, BytesCompressor compressor,
                              ParquetFileReader fileReader,
                              ParquetFileWriter fileWriter, BlockMetaData block)
      throws IOException {
    fileWriter.startBlock(block.getRowCount());

    // 1.13: ColumnChunkPageWriteStore needs an allocator (for the column-index builders) and a
    // column-index truncate length. Both come from parquetProperties so the transformed output
    // matches what a normal ParquetWriter with the same properties would produce.
    final ColumnChunkPageWriteStore pageWriteStore =
        new ColumnChunkPageWriteStore(compressor, schema, parquetProperties.getAllocator(),
            parquetProperties.getColumnIndexTruncateLength(),
            parquetProperties.getPageWriteChecksumEnabled());

    final List<Chunk> chunks = fileReader.readChunks(block);
    for (final Chunk chunk : chunks) {
      final ColumnDescriptor column = chunk.getColumnDescriptor();
      final ColumnTransformer transformer = transformers.get(column);
      if (transformer != null
          && transformer.shouldTransform(chunk.getStatistics()))
        transformChunk(createdBy, schema, block, pageWriteStore, chunk, column,
            transformer);
      else {
        final PageWriter pageWriter = pageWriteStore.getPageWriter(column);
        copyChunk(schema, block, chunk, column, pageWriter);
      }
    }

    pageWriteStore.flushToFileWriter(fileWriter);

    fileWriter.endBlock();
  }

  private void transformChunk(String createdBy, MessageType schema, BlockMetaData block,
                              ColumnChunkPageWriteStore pageWriteStore,
                              Chunk chunk, ColumnDescriptor column,
                              ColumnTransformer transformer)
      throws IOException {
    final ColumnChunkPageReader pageReader = chunk.readAllPages();

    final ColumnChunkPageReadStore pageReadStore =
        new ColumnChunkPageReadStore(block.getRowCount());
    pageReadStore.addColumn(column, pageReader);

    // createdBy is the *input* file's writer version, not ours: it is what selects the
    // read-side workarounds for pages written by old Parquet versions (see CorruptDeltaByteArrays).
    final ColumnReadStoreImpl columnReadStore =
        new ColumnReadStoreImpl(pageReadStore, recordConverter, schema, createdBy);
    final ColumnReader columnReader = columnReadStore.getColumnReader(column);

    // 1.13: a ColumnWriteStore emits pages for the rows it has been told about via endRecord(),
    // and flush() writes nothing for a column whose row count never advanced. It also refuses to
    // write an empty page for any column in its schema, so the store is scoped to just this
    // column -- the copied columns never go through a ColumnWriteStore at all.
    final ColumnWriteStore columnWriteStore =
        parquetProperties.newColumnWriteStore(projectColumn(schema, column), pageWriteStore);
    final ColumnWriter columnWriter = columnWriteStore.getColumnWriter(column);

    for (long row = 0; row < block.getRowCount(); row++) {
      transformer.transformRecord(columnReader, columnWriter);
      columnWriteStore.endRecord();
    }

    columnWriteStore.flush();
  }

  /**
   * Builds a {@link MessageType} containing only {@code column}, preserving the repetition and
   * annotations of every ancestor group so the projected leaf's maximum repetition and definition
   * levels — and therefore its {@link ColumnDescriptor} — match those of the full schema.
   */
  private static MessageType projectColumn(MessageType schema, ColumnDescriptor column) {
    final String[] path = column.getPath();
    Type projected = schema.getType(path);
    for (int i = path.length - 2; i >= 0; i--) {
      final String[] ancestorPath = Arrays.copyOfRange(path, 0, i + 1);
      projected = schema.getType(ancestorPath).asGroupType().withNewFields(projected);
    }
    return new MessageType(schema.getName(), projected);
  }

  /**
   * Copies an untransformed column chunk page-for-page, without decoding it.
   * <p>
   * The pages carry bytes encoded with the <em>input</em> file's codec, while the output chunk's
   * metadata will record this transformer's {@code codecName}. Those must agree or the output file
   * is unreadable, so the mismatch is checked here rather than discovered at read time.
   */
  private void copyChunk(MessageType schema, BlockMetaData block, Chunk chunk,
                         ColumnDescriptor column, PageWriter pageWriter) throws IOException {
    checkCodecMatches(block, column);

    // A page's row count normally comes from the INPUT file's offset index. A file written
    // before Parquet 1.11 has none, so getRowCount() returns -1, the write store degrades to
    // no-op index builders, and the copied chunk emerges with NO column index -- for every
    // legacy->modern conversion, by construction. Since column indexes are the whole point of
    // that conversion, the copy path would silently produce files that readers trust and
    // cannot skip within.
    //
    // When nothing in the schema repeats, one row contributes exactly one value to every
    // column, so the page's value count IS its row count and the index can be built without
    // decoding anything. Optional fields are fine: a null still occupies a row.
    //
    // Guarded on the schema rather than assumed -- with any repeated field this derivation
    // would silently produce an index that lies about which rows a page holds, so it fails
    // closed to the -1 behaviour above.
    final boolean rowCountIsValueCount = !hasRepetition(schema);

    final ChunkPageSet chunkPageSet = chunk.readRawPages();

    final DictionaryPage dictionaryPage = chunkPageSet.getDictionaryPage();
    if (dictionaryPage != null)
      // Note: writeCompressedDictionaryPage, not writeDictionaryPage -- readRawPages returns the
      // dictionary still compressed, and writeDictionaryPage would compress it a second time.
      pageWriter.writeCompressedDictionaryPage(dictionaryPage);

    int pageIndex = 0;
    for (final DataPage dataPage : chunkPageSet.getDataPages()) {
      int rowCount = chunkPageSet.getRowCount(pageIndex);
      if (rowCount < 0 && rowCountIsValueCount && indexable(dataPage)) {
        rowCount = dataPage.getValueCount();
      }
      final CopyPageVisitor visitor = new CopyPageVisitor(pageWriter, rowCount);
      try {
        dataPage.accept(visitor);
      } catch (CopyPageVisitor.PageWriteException e) {
        throw (IOException) e.getCause();
      }
      pageIndex++;
    }
  }

  /**
   * True if this page's statistics can be turned into a column index that tells the truth.
   * <p>
   * 🚨 This guard is not optional. parquet-mr 1.8.1 dropped min/max on binary columns as
   * untrustworthy (PARQUET-686), leaving statistics with no non-null value. {@code
   * ColumnIndexBuilder.add()} reads exactly that shape as "this page is ALL NULL" — it cannot
   * distinguish a genuinely empty page from one whose bounds were discarded. Feed it such a page
   * and the output carries an index a reader TRUSTS, prunes on, and silently returns short results
   * from. No error is raised anywhere.
   * <p>
   * Measured on a real 74,737-row partition without this guard: {@code email IS NOT NULL} returned
   * 26,332 rows from the input and 0 from the copy; {@code remote_ip IS NOT NULL} returned 74,737
   * and 1,682. Numeric-only equivalence checks do not catch it, because the numeric columns kept
   * their statistics and behave perfectly.
   * <p>
   * Returning false here degrades the chunk to the no-op index builders, i.e. exactly today's
   * behaviour: no index, correct answers. An unindexed column is a missed optimisation; a wrongly
   * indexed one is data loss.
   */
  private static boolean indexable(DataPage page) {
    final Statistics<?> stats = page.accept(new DataPage.Visitor<Statistics<?>>() {
      @Override public Statistics<?> visit(DataPageV1 p) { return p.getStatistics(); }
      @Override public Statistics<?> visit(DataPageV2 p) { return p.getStatistics(); }
    });
    if (stats == null) return false;
    if (stats.hasNonNullValue()) return true;
    // An all-null page is legitimately indexable, but only when we can prove it is genuinely
    // all-null rather than merely stripped of its bounds.
    return stats.isNumNullsSet() && stats.getNumNulls() == page.getValueCount();
  }

  /**
   * True if any column in the schema can repeat. Only then does a page's row count differ
   * from its value count.
   */
  private static boolean hasRepetition(MessageType schema) {
    for (ColumnDescriptor cd : schema.getColumns()) {
      if (cd.getMaxRepetitionLevel() > 0) return true;
    }
    return false;
  }

  private void checkCodecMatches(BlockMetaData block, ColumnDescriptor column) throws IOException {
    final ColumnPath path = ColumnPath.get(column.getPath());
    for (ColumnChunkMetaData mc : block.getColumns()) {
      if (mc.getPath().equals(path) && mc.getCodec() != codecName) {
        throw new IOException(
            "Cannot copy encoded pages for column " + path + ": input chunk is compressed with "
                + mc.getCodec() + " but the output file is being written with " + codecName
                + ". Copying the pages verbatim would produce an unreadable file.");
      }
    }
  }

  private static class NopConverter extends PrimitiveConverter {}

  private static class NopGroupConverter extends GroupConverter {

    private final NopConverter converter = new NopConverter();

    @Override public Converter getConverter(int fieldIndex) { return converter; }
    @Override public void start() {}
    @Override public void end() {}
  }
}

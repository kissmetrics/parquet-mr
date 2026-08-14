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
import org.apache.parquet.HadoopReadOptions;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.format.DataPageHeader;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.CompressionConverter.TransParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.MessageType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Shared fixtures for the coalescer tests.
 */
final class CoalesceTestSupport {

  private CoalesceTestSupport() {
  }

  static ParquetWriter<Group> writerFor(Configuration conf, MessageType schema,
                                        Path file, CompressionCodecName codec,
                                        int blockSize, int pageSize,
                                        boolean enableDictionary,
                                        WriterVersion version)
      throws IOException {
    return ExampleParquetWriter.builder(file)
        .withType(schema)
        .withConf(conf)
        .withCompressionCodec(codec)
        .withRowGroupSize((long) blockSize)
        .withPageSize(pageSize)
        .withDictionaryPageSize(pageSize)
        .withDictionaryEncoding(enableDictionary)
        .withWriterVersion(version)
        .build();
  }

  static TransParquetFileReader openReader(Configuration conf, Path file)
      throws IOException {
    return new TransParquetFileReader(HadoopInputFile.fromPath(file, conf),
        HadoopReadOptions.builder(conf, file).build());
  }

  static ParquetMetadata footerOf(Configuration conf, Path file) throws IOException {
    TransParquetFileReader reader = openReader(conf, file);
    try {
      return reader.getFooter();
    } finally {
      reader.close();
    }
  }

  static List<BlockMetaData> blocksFor(Configuration conf, Path file) throws IOException {
    return footerOf(conf, file).getBlocks();
  }

  static long rowCountOf(Configuration conf, Path file) throws IOException {
    long rows = 0L;
    for (BlockMetaData block : blocksFor(conf, file))
      rows += block.getRowCount();
    return rows;
  }

  static ParquetReader<Group> groupReaderFor(Configuration conf, Path file)
      throws IOException {
    return ParquetReader.builder(new GroupReadSupport(), file)
        .withConf(conf)
        .build();
  }

  static ColumnChunkMetaData chunkFor(BlockMetaData block, ColumnDescriptor column) {
    ColumnPath path = ColumnPath.get(column.getPath());
    for (ColumnChunkMetaData chunk : block.getColumns())
      if (chunk.getPath().equals(path))
        return chunk;
    throw new IllegalArgumentException("No chunk for " + path);
  }

  /**
   * Rewrites {@code source} into {@code target} page for page, replacing every
   * page's statistics with an empty {@link Statistics} and suppressing the
   * column and offset indexes.
   *
   * <p>This produces the kind of input the coalescer has to survive in
   * production during the migration: a file whose per-page min/max cannot be
   * used, either because it was never written or because the reader discards it
   * as corrupt (PARQUET-686). Parquet 1.13.1's own writer will not produce such
   * a file, so the fixture builds one by hand.</p>
   *
   * <p>Assumes V1 data pages and no dictionary pages, which is what the other
   * fixtures here write.</p>
   */
  static void stripStatistics(Configuration conf, MessageType schema,
                              Path source, Path target) throws IOException {
    TransParquetFileReader reader = openReader(conf, source);
    try {
      ParquetFileWriter writer = new ParquetFileWriter(conf, schema, target);
      ParquetMetadataConverter converter = new ParquetMetadataConverter();
      writer.start();

      for (BlockMetaData block : reader.getFooter().getBlocks()) {
        writer.startBlock(block.getRowCount());

        for (ColumnDescriptor column : schema.getColumns()) {
          ColumnChunkMetaData chunk = chunkFor(block, column);
          writer.startColumn(column, chunk.getValueCount(), chunk.getCodec());
          reader.setStreamPosition(chunk.getStartingPos());

          long readValues = 0L;
          while (readValues < chunk.getValueCount()) {
            PageHeader pageHeader = reader.readPageHeader();
            byte[] data = new byte[pageHeader.getCompressed_page_size()];
            reader.blockRead(data, 0, data.length);

            DataPageHeader header = pageHeader.data_page_header;
            if (header == null)
              throw new IllegalStateException(
                  "Fixture only handles V1 data pages, found " + pageHeader.type);

            writeStatisticsFreePage(writer, converter, chunk, pageHeader, header, data);
            readValues += header.getNum_values();
          }

          writer.endColumn();
        }

        writer.endBlock();
      }

      writer.end(Collections.<String, String>emptyMap());
    } finally {
      reader.close();
    }
  }

  @SuppressWarnings("deprecation")
  private static void writeStatisticsFreePage(ParquetFileWriter writer,
                                              ParquetMetadataConverter converter,
                                              ColumnChunkMetaData chunk,
                                              PageHeader pageHeader,
                                              DataPageHeader header,
                                              byte[] data) throws IOException {
    writer.writeDataPage(header.getNum_values(),
        pageHeader.getUncompressed_page_size(),
        BytesInput.from(data),
        Statistics.getBuilderForReading(chunk.getPrimitiveType()).build(),
        converter.getEncoding(header.getRepetition_level_encoding()),
        converter.getEncoding(header.getDefinition_level_encoding()),
        converter.getEncoding(header.getEncoding()));
  }

  static List<List<BlockMetaData>> blockListsFor(Configuration conf, List<Path> files)
      throws IOException {
    List<List<BlockMetaData>> blockLists = new ArrayList<List<BlockMetaData>>();
    for (Path file : files)
      blockLists.add(blocksFor(conf, file));
    return blockLists;
  }
}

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
import org.apache.parquet.HadoopReadOptions;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.CompressionConverter.TransParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.MessageType;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Coalescer of Parquet files with optimal block boundaries.
 *
 * <p>Concatenates two Parquet files of identical schema into one, copying
 * encoded pages rather than decoding and re-encoding records. All but the last
 * block of the first file are copied as whole row groups; the last block of the
 * first file and every block of the second are merged at page level so the
 * result does not carry a block fragment in the middle.</p>
 */
public class ParquetFileCoalescer implements Closeable {

  private final Configuration conf;
  private final ParquetFilePageAppender pageAppender;

  /**
   * @param conf Hadoop configuration used to open the input files
   * @param schema Schema shared by the inputs and the output
   * @param rowGroupSize Target size in bytes of the coalesced output blocks
   * @param pageSize Retained for source compatibility with the Parquet 1.8.1
   *                 version of this class. Pages are copied verbatim and are
   *                 never re-paginated, so this value has no effect on the
   *                 output.
   * @param codecName Compression codec of the inputs, which is also declared on
   *                  the output. Pages are copied without recompression, so an
   *                  input compressed with a different codec is rejected.
   */
  public ParquetFileCoalescer(Configuration conf, MessageType schema,
                              long rowGroupSize, int pageSize,
                              CompressionCodecName codecName) {
    this.conf = conf;
    this.pageAppender =
        new ParquetFilePageAppender(schema, rowGroupSize, codecName);
  }

  @Override
  public void close() throws IOException {
    pageAppender.close();
  }

  /**
   * Coalesces two files, writing their combined data to the given file writer.
   *
   * @param fileWriter File writer for coalesced output
   * @param file1 First file whose content to write
   * @param file2 Second file whose content to write, which should be smaller
   *              than the first
   * @throws IOException if reading an input or writing the output fails
   */
  public void coalesceFiles(ParquetFileWriter fileWriter, Path file1,
                            Path file2) throws IOException {
    final TransParquetFileReader file1Reader = openReader(file1);
    try {
      final TransParquetFileReader file2Reader = openReader(file2);
      try {
        final List<BlockMetaData> file1Blocks =
            new ArrayList<BlockMetaData>(file1Reader.getFooter().getBlocks());
        final List<BlockMetaData> file2Blocks =
            new ArrayList<BlockMetaData>(file2Reader.getFooter().getBlocks());

        // Cleave the final block of the first file to read independently. This
        // is the boundary at which we drop from block- to page-level appends to
        // avoid block fragments. This strategy assumes the second file is
        // relatively small compared to the first.
        final List<BlockMetaData> file1LastBlockList = file1Blocks.isEmpty()
            ? Collections.<BlockMetaData>emptyList()
            : Collections.singletonList(
                file1Blocks.remove(file1Blocks.size() - 1));

        // Write whole blocks from the first file.
        if (!file1Blocks.isEmpty())
          fileWriter.appendRowGroups(file1Reader.getStream(), file1Blocks, false);

        // Write remaining pages from the first and second files.
        if (!file1LastBlockList.isEmpty() || !file2Blocks.isEmpty())
          pageAppender.appendPages(fileWriter,
              Arrays.asList(file1Reader, file2Reader),
              Arrays.asList(file1LastBlockList, file2Blocks));
      } finally {
        Closeables.closeAndSwallowIOExceptions(file2Reader);
      }
    } finally {
      Closeables.closeAndSwallowIOExceptions(file1Reader);
    }
  }

  private TransParquetFileReader openReader(Path file) throws IOException {
    final HadoopInputFile inputFile = HadoopInputFile.fromPath(file, conf);
    return new TransParquetFileReader(
        inputFile, HadoopReadOptions.builder(conf, file).build());
  }
}
